"""Deterministic CI failure and Bazel package attribution facts."""

from __future__ import annotations

import json
import re
from collections.abc import Collection, Sequence
from dataclasses import dataclass, replace
from pathlib import PurePosixPath
from typing import Any

from firestorm.plugins.forgejo import ANNOTATIONS

INFRA_TRANSIENT, REAL_BAZEL_TEST_FAILURE, FORGIVEN, UNKNOWN = (
    "infra_transient",
    "real_bazel_test_failure",
    "forgiven",
    "unknown",
)
_LABEL = r"(?:@@?[^\s/]*)?//(?:[^\s:()]*:[^\s:()]+|[^\s:()]+)"
_BAZEL_VERDICT = re.compile(rf"(?<!\S)({_LABEL})[^\S\n]+(FAILED|TIMEOUT)[^\S\n]+in\b")
_BAZEL_FAIL = re.compile(rf"\bFAIL:[^\S\n]+({_LABEL})")
_INVOCATION = re.compile(r"\bINFO: Invocation ID: ([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})\b")
_COMPILER_ERR = re.compile(
    r"\berror\[E\d{4}\]:|\bTS\d{4}:|\b(?:SyntaxError|IndentationError):|"
    r"\.(?:c|cc|cpp|h|go|java|kt|py|rs|ts|tsx|swift):\d+(?::\d+)?:\s*(?:fatal )?error:"
)
_BUILD_ERR = re.compile(
    r"\b(?:FAILED TO BUILD|Build did NOT complete successfully|Analysis of target .* failed|"
    r"error loading package|compilation failed|\w+Compile failed|linking .* failed)\b"
    r"|(?:^|\(\d\d:\d\d:\d\d\) )ERROR: |::error::",
    re.IGNORECASE | re.MULTILINE,
)
_TRANSIENT_TRANSPORT = (
    r"timed? out|timeout|deadline exceeded|temporarily unavailable|connection refused|"
    r"connection reset|unexpected EOF|bad gateway|(?:HTTP|status(?: code)?)[^\n]{0,20}\b(?:429|5\d\d)\b"
)
_INFRA_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "rbe_grpc",
        re.compile(
            r"(?:code\s*=\s*|Status(?:\.|Code\.)?|grpc[^\n]{0,40}|remote[^\n]{0,40})\b(?:Unavailable|UNAVAILABLE|DeadlineExceeded|DEADLINE_EXCEEDED)\b"
            r"|\bDEADLINE_EXCEEDED\b|Connection reset by peer"
        ),
    ),
    (
        "ci_credential_service",
        re.compile(
            rf"(?:credential(?:s)?[- ](?:service|broker)|1password connect|onepassword-connect|"
            rf"\[ERROR\][^\n]*error initializing client)[^\n]{{0,240}}(?:{_TRANSIENT_TRANSPORT})",
            re.IGNORECASE,
        ),
    ),
    (
        "actions_runner_transport",
        re.compile(
            rf"(?:forgejo[- ]runner|actions[- ]runner|act_runner|runner\.v1\.RunnerService)"
            rf"[^\n]{{0,240}}(?:{_TRANSIENT_TRANSPORT}|\bunavailable\b)",
            re.IGNORECASE,
        ),
    ),
    (
        "runner_eviction",
        re.compile(r"\bOOMKilled\b|lost communication with (?:the )?runner|pod (?:was )?evicted", re.IGNORECASE),
    ),
    (
        "git_transport",
        re.compile(
            r"(?:HTTP|status|error:?|returned error:?)\s*(?:502|503|504)\b|TLS handshake timeout", re.IGNORECASE
        ),
    ),
    (
        "registry_throttle",
        re.compile(r"429 Too Many Requests|(?:registry|oci|ghcr|docker)[^\n]{0,80}\b(?:429|503)\b", re.IGNORECASE),
    ),
    ("enospc", re.compile(r"No space left on device|\bENOSPC\b", re.IGNORECASE)),
)
_BUILD_NAMES = {"BUILD", "BUILD.bazel"}
_SHARED_DIRS = {".forgejo", ".github", "bazel", "third_party", "toolchains"}
_SHARED_PREFIXES = ("tools/bazel/", "tools/ci/", "tools/git/")
CiSample = tuple[str, str, str, str, str, str]  # label, configuration, outcome, impact, invocation, source digest


@dataclass(frozen=True)
class TriageResult:
    kind: str
    retryable: bool
    summary: str
    failed_targets: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()
    compiler_errors: tuple[str, ...] = ()
    infra_signatures: tuple[str, ...] = ()
    target_failures_only: bool = False
    touched_files: tuple[str, ...] | None = None
    touched_packages: tuple[str, ...] | None = None
    outside_touched_packages: tuple[str, ...] = ()
    ci_unrelated: tuple[str, ...] = ()
    failed_invocations: tuple[tuple[str, str, str], ...] = ()  # label, outcome, invocation UUID
    diff_merge_base: str | None = None
    changed_inputs: tuple[str, ...] = ()
    matching_base_failures: tuple[str, ...] = ()


def _workspace_change(path: str) -> bool:
    parts = PurePosixPath(path).parts
    name = parts[-1]
    return (
        len(parts) == 1
        or parts[0] in _SHARED_DIRS
        or path.startswith(_SHARED_PREFIXES)
        or name.endswith((".bzl", ".scl", ".bazelrc"))
        or name.startswith(("WORKSPACE", "MODULE.bazel", ".bazel"))
        or any("toolchain" in part.lower() for part in parts)
    )


def _package(label: str) -> str | None:
    # Never strip a repository qualifier: an external //foo is not the local package.
    if not label.startswith("//"):
        return None
    package = label[2:].partition(":")[0]
    if not package or any(part in {"", ".", ".."} for part in package.split("/")):
        return None
    return package


def build_file_candidates(paths: Sequence[str], labels: Sequence[str]) -> tuple[str, ...]:
    directories = {parent for path in paths for parent in PurePosixPath(path).parents}
    directories.update(PurePosixPath(pkg) for label in labels if (pkg := _package(label)))
    return tuple(sorted(str(directory / name) for directory in directories for name in _BUILD_NAMES))


def attribute_targets(
    triage: TriageResult,
    paths: tuple[str, ...],
    before: Collection[str],
    after: Collection[str],
) -> TriageResult:
    """Measure package overlap, not dependency closure. Ambiguous scope supplies no negative evidence."""
    result = replace(triage, touched_files=paths)
    if not paths or any(_workspace_change(path) for path in paths):
        return result
    old_packages = {str(PurePosixPath(path).parent) for path in before}
    new_packages = {str(PurePosixPath(path).parent) for path in after}
    owners = set()
    for path in paths:
        # A package can be added/deleted by this diff; keep owners from both trees.
        found = {
            next((str(p) for p in PurePosixPath(path).parents if str(p) in packages), None)
            for packages in (old_packages, new_packages)
        }
        if not found - {None} or "." in found:
            return result
        owners.update(found - {None})
    outside = tuple(
        label
        for label in triage.failed_targets
        if (pkg := _package(label)) in new_packages
        and not any(pkg == owner or pkg.startswith(owner + "/") or owner.startswith(pkg + "/") for owner in owners)
    )
    return replace(result, touched_packages=tuple(sorted(owners)), outside_touched_packages=outside)


def compare_ci_samples(triage: TriageResult, base: set[CiSample], head: set[CiSample]) -> TriageResult:
    """Same fingerprint alone is not proof of absence of a dependency.

    Require a fresh base failure under the same configuration and outcome, with both
    matching impact and invocation-scoped repository source digests. Old samples lack
    source evidence: the BEP impact fingerprint alone can omit data/source leaves.
    """
    changed, matched = [], []
    prior_results = {(*sample[:4], sample[5]) for sample in base if sample[5]}
    for label in triage.outside_touched_packages:
        needed = {(outcome, invocation) for target, outcome, invocation in triage.failed_invocations if target == label}
        attempts = {s for s in head if s[0] == label and s[4] and (s[2], s[4]) in needed}
        prior = {}
        for target, config, _outcome, impact, _run, source in base:
            if target == label:
                prior.setdefault(config, set()).add((impact, source))
        if any(
            config in prior
            and all(
                impact != old_impact or bool(source and old_source and source != old_source)
                for old_impact, old_source in prior[config]
            )
            for _target, config, _outcome, impact, _run, source in attempts
        ):
            changed.append(label)
        elif (
            needed
            and {(s[2], s[4]) for s in attempts} == needed
            and all((*sample[:4], sample[5]) in prior_results for sample in attempts)
        ):
            matched.append(label)
    return replace(triage, changed_inputs=tuple(changed), matching_base_failures=tuple(matched))


def _failed_invocations(parts: Sequence[str]) -> tuple[tuple[str, str, str], ...]:
    failures = {}
    for part in parts:
        # Logs may include several Bazel commands and post steps. Associate each verdict
        # with its preceding invocation within this job; never borrow one from another job.
        markers = iter(_INVOCATION.finditer(part))
        marker = next(markers, None)
        invocation = ""
        for verdict in _BAZEL_VERDICT.finditer(part):
            while marker and marker.start() < verdict.start():
                invocation = marker[1]
                marker = next(markers, None)
            failures[(verdict[1], verdict[2].lower(), invocation)] = None
    return tuple(failures)


def _snippet(text: str, match: re.Match[str]) -> str:
    start, end = text.rfind("\n", 0, match.start()) + 1, text.find("\n", match.end())
    return text[start : len(text) if end < 0 else end].strip()[:180]


def classify_ci_failure(
    contexts: Sequence[dict[str, str]],
    job_logs: str | Sequence[str] | None,
    runner_diag: Any = None,
) -> TriageResult:
    checks = [ctx for ctx in contexts if ctx.get("context") not in ANNOTATIONS]
    if checks:
        statuses = {ctx.get("status", "") for ctx in checks}
        if not statuses & {"failure", "error", "pending"} and "warning" in statuses:
            return TriageResult(FORGIVEN, False, "all non-green CI contexts are forgiven/warning")
    parts = [job_logs] if isinstance(job_logs, str) else list(job_logs or ())
    if runner_diag is not None:
        parts.append(runner_diag if isinstance(runner_diag, str) else json.dumps(runner_diag, sort_keys=True))
    text = "\n".join(parts)
    invocations = _failed_invocations(parts)
    verdicts = {target for target, _, _ in invocations}
    targets = tuple(dict.fromkeys([*(target for target, _, _ in invocations), *_BAZEL_FAIL.findall(text)]))
    compiler = tuple(dict.fromkeys(_snippet(text, m) for m in _COMPILER_ERR.finditer(text)))[:6]
    hits = [(label, _snippet(text, m)) for label, pat in _INFRA_PATTERNS if (m := pat.search(text))]
    build_error = bool(_BUILD_ERR.search(text))
    if targets or compiler:
        evidence = tuple(dict.fromkeys([*(_snippet(text, m) for m in _BAZEL_VERDICT.finditer(text)), *compiler]))[:6]
        extra = f" (+{len(targets) - 4} more)" if len(targets) > 4 else ""
        summary = (
            f"Bazel test failure: {', '.join(targets[:4])}{extra}"
            if targets
            else f"compiler failure: {compiler[0][:120]}"
        )
        return TriageResult(
            REAL_BAZEL_TEST_FAILURE,
            False,
            summary,
            failed_targets=targets,
            evidence=evidence,
            compiler_errors=compiler,
            infra_signatures=tuple(k for k, _ in hits),
            failed_invocations=invocations,
            # A FAIL line without a final verdict may be only one failure in an incomplete log.
            target_failures_only=bool(
                not compiler
                and not build_error
                and not hits
                and runner_diag is None
                and parts
                and all(_BAZEL_VERDICT.search(part) for part in parts)
                and verdicts == set(targets)
            ),
        )
    if hits:
        return TriageResult(
            INFRA_TRANSIENT,
            True,
            f"transient CI infra failure ({', '.join(k for k, _ in hits)})",
            evidence=tuple(s for _, s in hits[:6]),
            infra_signatures=tuple(k for k, _ in hits),
        )
    return TriageResult(UNKNOWN, False, "unclassified CI failure")
