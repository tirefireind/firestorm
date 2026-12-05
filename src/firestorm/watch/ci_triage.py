"""Deterministic, zero-LLM CI failure classifier."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from firestorm.watch.forgejo import ANNOTATIONS

INFRA_TRANSIENT, REAL_BAZEL_TEST_FAILURE, FORGIVEN, UNKNOWN = (
    "infra_transient",
    "real_bazel_test_failure",
    "forgiven",
    "unknown",
)
_BAZEL_VERDICT = re.compile(r"(//[^\s:]+(?::[^\s]+)?)\s+(?:FAILED|TIMEOUT)\s+in\b")
_BAZEL_FAIL = re.compile(r"^\s*FAIL:\s+(//[^\s(]+)", re.MULTILINE)
_COMPILER_ERR = re.compile(r"(?:^|\s)(error\[E\d{4}\]:[^\n]*|\bTS2\d{3}:[^\n]*|SyntaxError:[^\n]*)", re.MULTILINE)
_INFRA_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "rbe_grpc",
        re.compile(
            r"(?:code\s*=\s*|Status(?:\.|Code\.)?|grpc[^\n]{0,40}|remote[^\n]{0,40})\b(?:Unavailable|UNAVAILABLE|DeadlineExceeded|DEADLINE_EXCEEDED)\b"
            r"|\bDEADLINE_EXCEEDED\b|Connection reset by peer"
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


@dataclass(frozen=True)
class TriageResult:
    kind: str
    retryable: bool
    summary: str
    failed_targets: tuple[str, ...] = ()
    evidence: tuple[str, ...] = ()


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
    parts = [job_logs] if isinstance(job_logs, str) else [str(c) for c in (job_logs or ())]
    if runner_diag is not None:
        parts.append(runner_diag if isinstance(runner_diag, str) else json.dumps(runner_diag, sort_keys=True))
    text = "\n".join(p for p in parts if p)
    targets = list(dict.fromkeys([*_BAZEL_VERDICT.findall(text), *_BAZEL_FAIL.findall(text)]))
    compiler = [_snippet(text, m) for m in _COMPILER_ERR.finditer(text)]
    if targets or compiler:
        evidence = tuple(dict.fromkeys([*(_snippet(text, m) for m in _BAZEL_VERDICT.finditer(text)), *compiler]))[:6]
        extra = f" (+{len(targets) - 4} more)" if len(targets) > 4 else ""
        summary = (
            f"Bazel test failure: {', '.join(targets[:4])}{extra}"
            if targets
            else f"compiler failure: {compiler[0][:120]}"
        )
        return TriageResult(REAL_BAZEL_TEST_FAILURE, False, summary, failed_targets=tuple(targets), evidence=evidence)
    hits = [(label, _snippet(text, m)) for label, pat in _INFRA_PATTERNS if (m := pat.search(text))]
    if hits:
        return TriageResult(
            INFRA_TRANSIENT,
            True,
            f"transient CI infra failure ({', '.join(k for k, _ in hits)})",
            evidence=tuple(s for _, s in hits[:6]),
        )
    return TriageResult(UNKNOWN, False, "unclassified CI failure")
