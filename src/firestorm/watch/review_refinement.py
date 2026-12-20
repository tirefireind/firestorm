"""Collect deterministic review coverage, then ask the pinned Starlark policy what to do."""

from __future__ import annotations

import json
import posixpath
import re
import subprocess
from collections.abc import Iterable
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from firestorm._queries import Queries
from firestorm._watch_queries import Queries as DispatchQueries

from firestorm.bundles.manifest import bundle_loader, read
from firestorm.bundles.prompt_fragments import fragment
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.connections import read_only
from firestorm.pr_events import exact_sha

_BLOCKER = re.compile(r"^- \*\*P[01]\*\*(?:[ \t]+(.*))?$")
_CITATION = re.compile(r"`([^`]+):[1-9][0-9]*`")
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")
_TEST_DIRS = {"test", "tests", "__tests__", "testdata"}
_TEST_NAME = re.compile(r"^test[_.]|_test\.|\.(?:test|spec)\.|(?:Test|Tests)\.(?:java|kt|swift)$")
_MODES = {"uncovered_components", "unexamined_paths", "unread_coverage"}


@dataclass(frozen=True)
class Refinement:
    mode: str
    files: list[str]
    instruction: str

    def response(self, pass_index: int) -> dict[str, Any]:
        return {"pass_index": pass_index, "mode": self.mode, "files": self.files, "instruction": self.instruction}


def _repo_path(path: str, checkout: Path | None = None) -> str | None:
    path = posixpath.normpath(path)
    if checkout and path.startswith("/"):
        prefix = f"{checkout}/"
        path = path.removeprefix(prefix)
    if path in {".", ".."} or path.startswith(("/", "../")):
        return None
    return path


def blocking_coverage(body: str) -> tuple[int, list[str]]:
    """Count the protocol's P0/P1 bullets and read their leading path:line citations."""
    count, cited, fence = 0, set(), ""
    for line in body.splitlines():
        if marker := _FENCE.match(line):
            if not fence:
                fence = marker[1]
            elif marker[1].startswith(fence) and not marker[2].strip():
                fence = ""
            continue
        if fence:
            continue
        # Separate the priority from the rest of the headline: the citation must lead it.
        bullet = _BLOCKER.match(line)
        if bullet:
            count += 1
            citation = _CITATION.match(bullet[1] or "")
            if citation and (path := _repo_path(citation[1])):
                cited.add(path)
    return count, sorted(cited)


def _is_test(path: str) -> bool:
    *dirs, name = PurePosixPath(path).parts
    return bool(_TEST_DIRS.intersection(dirs) or _TEST_NAME.search(name))


def changed_files(checkout: Path, merge_base: str, head_sha: str) -> list[dict[str, Any]]:
    if not exact_sha(merge_base) or not exact_sha(head_sha):
        raise ValueError("coverage needs two pinned commit IDs")
    diff = subprocess.run(
        [
            "git",
            "--no-pager",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--find-renames",
            "--numstat",
            "-z",
            merge_base,
            head_sha,
            "--",
        ],
        cwd=checkout,
        check=True,
        capture_output=True,
        timeout=3,
    ).stdout
    # In -z format, a rename has an empty pathname field followed by old and new paths.
    # Attribute its line counts to the destination, the path the reviewer can examine at head.
    entries = iter(diff.decode().split("\0")[:-1])
    files = []
    for entry in entries:
        additions, deletions, path = entry.split("\t", 2)
        if not path:
            next(entries)
            path = next(entries)
        files.append(
            {
                "path": path,
                "additions": 0 if additions == "-" else int(additions),
                "deletions": 0 if deletions == "-" else int(deletions),
                "is_test": _is_test(path),
            }
        )
    return sorted(files, key=lambda file: file["path"])


def coverage_facts(
    checkout: Path,
    merge_base: str,
    head_sha: str,
    reads: Iterable[Any],
    verdict: str,
    body: str,
    prior_passes: int,
    *,
    git_dir: Path,
) -> dict[str, Any]:
    count, cited = blocking_coverage(body)
    return {
        "changed_files": changed_files(git_dir, merge_base, head_sha),
        "read_files": sorted(
            {
                path
                for read_path in reads
                if isinstance(read_path, str) and (path := _repo_path(read_path.removeprefix("@"), checkout))
            }
        ),
        "cited_files": cited,
        "draft_verdict": verdict,
        "draft_blocking_count": count,
        "prior_passes": prior_passes,
    }


def refinement_pin(target: dict[str, Any], checkout: Path, git_dir: Path) -> dict[str, Any]:
    """Add the effective recipe to the immutable packet only for rules that declare it."""
    if not (policy := target.get("decisions", {}).get("on_review_draft")):
        return {}
    return {
        "refinement_pin": {
            "policy": policy,
            "max_passes": target.get("attr", {}).get("refinement_max_passes", 1),
            "checkout": str(checkout.resolve()),
            # Run Git in the daemon's mirror, not where the agent can change Git state.
            "git_dir": str(git_dir.resolve()),
        }
    }


def decide_refinement(
    driver_path: Path | None,
    state_path: Path,
    activation_id: str,
    pr: int,
    head_sha: str,
    verdict: str,
    body: str,
    prior_passes: int,
) -> Refinement | None:
    """Use the activation packet, never the watch's current bundle or mutable git refs."""
    if driver_path is None or not driver_path.is_file():
        return None
    with closing(read_only(driver_path, database="dispatch")) as db:
        queries = DispatchQueries(db)
        packet = queries.packet(activation_id=activation_id)
        if not packet:
            return None
        actor = json.loads(packet.actor)
        if not (pin := actor.get("refinement_pin")):
            return None
        case = queries.watch_case(activation_id=activation_id)
        if not case or (case.state, case.pr, case.head_sha) != ("running", pr, head_sha):
            return None
    max_passes = pin["max_passes"]
    if type(max_passes) is not int or not 0 <= max_passes <= 2:
        raise ValueError("invalid pinned review refinement pass limit")
    if prior_passes >= max_passes:
        return None
    manifest_id = actor["manifest_id"]
    bundle = read(driver_path.parent / "bundles" / manifest_id.removeprefix("sha256:"))
    if bundle.manifest_id != manifest_id:
        raise ValueError("pinned review refinement bundle does not match the dispatch packet")
    with closing(read_only(state_path, database="web")) as db:
        reads = [row.path for row in Queries(db).review_read_paths(session_id=activation_id).fetchall()]
    facts = coverage_facts(
        Path(pin["checkout"]),
        case.patch_base_sha,
        head_sha,
        reads,
        verdict,
        body,
        prior_passes,
        git_dir=Path(pin["git_dir"]),
    )
    graph = RuleGraph(pin["policy"], bundle_loader(bundle))
    decision, _ = graph.evaluate([facts, max_passes], [])
    if decision is None:
        return None
    mode, files = decision["mode"], decision["files"]
    prod = {file["path"] for file in facts["changed_files"] if not file["is_test"]}
    if (
        mode not in _MODES
        or not isinstance(files, list)
        or len(files) > 8
        or any(not isinstance(path, str) or path not in prod for path in files)
    ):
        raise ValueError("invalid pinned review refinement decision")
    instruction = fragment("review_refinement", bundle, mode=mode, files=files).strip()
    if not instruction:
        raise ValueError("empty pinned review refinement instruction")
    return Refinement(mode, files, instruction)
