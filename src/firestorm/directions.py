"""Verified, project-scoped advisory directions and their capture provenance."""

from __future__ import annotations

import ast
import hashlib
import json
import os
import re
import subprocess
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

from firestorm._queries import Direction, Queries

from firestorm.projects import forge_of

_SHA = re.compile(rb"[0-9a-f]{40}(?:[0-9a-f]{24})?")
_MAX_SYMBOL_BYTES = 1024 * 1024
_MAX_RECALL_CANDIDATES = 50  # Per result category, before checking Git.
_DECLARATIONS = (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)


@dataclass(frozen=True)
class DirectionProject:
    forge: str
    project: str

    def bindings(self) -> dict[str, str]:
        forge = self.forge.rstrip("/")
        if not forge.strip() or not self.project.strip():
            raise ValueError("directions require an explicit forge and project")
        return {"forge": forge, "project": self.project}


@dataclass(frozen=True)
class DirectionSource:
    """Explicit, host-selected repository and full trusted branch ref (never actor input).

    The caller refreshes the ref and, for a managed mirror, publishes the ready tip after a
    successful fetch. Validity uses local Git objects only; it never fetches or reads the worktree.
    """

    project: DirectionProject
    repo: Path
    ref: str
    ready: Path | None = None


@dataclass(frozen=True)
class DirectionCapture:
    request_id: str
    source_kind: Literal["consultation", "correction", "recurring_note"]
    source_ref: str
    role: str
    topic: str
    body: str
    path: str
    symbol: str | None = None
    source_revision: int | None = None
    rejected_because: str | None = None
    reconsider_if: str | None = None

    def __post_init__(self) -> None:
        for key, size in {
            "request_id": 128,
            "source_ref": 256,
            "role": 80,
            "topic": 120,
            "body": 2000,
            "path": 1024,
            "symbol": 256,
            "rejected_because": 1000,
            "reconsider_if": 1000,
        }.items():
            value = getattr(self, key)
            if value is None and key in {"symbol", "rejected_because", "reconsider_if"}:
                continue
            if not isinstance(value, str) or not value.strip() or len(value) > size or "\0" in value:
                raise ValueError(f"{key} must be nonblank and at most {size} characters, without NUL")
        if self.source_kind == "consultation":
            if type(self.source_revision) is not int or self.source_revision < 1:
                raise ValueError("a consultation capture needs its resolved question revision")
        elif self.source_kind not in ("correction", "recurring_note") or self.source_revision is not None:
            raise ValueError(
                "expected a consultation, correction, or recurring note; only consultations have revisions"
            )
        if self.source_kind == "correction" and (
            not re.fullmatch(r"[1-9][0-9]{0,18}", self.source_ref) or int(self.source_ref) > 2**63 - 1
        ):
            raise ValueError("a correction needs the director message's transcript sequence number")
        if self.reconsider_if is not None and self.rejected_because is None:
            raise ValueError("a reconsideration condition needs a rejection reason")

    def fingerprint(self) -> str:
        return hashlib.sha256(json.dumps(asdict(self), sort_keys=True).encode()).hexdigest()


class _Unverifiable(Exception):
    """No proof either way; withhold the direction without a terminal transition."""


class _Snapshot:
    def __init__(self, source: DirectionSource) -> None:
        if not source.repo.is_absolute():
            raise _Unverifiable
        self.ref = source.ref
        self.ready = source.ready
        self.git_dir = source.repo / ".git" if (source.repo / ".git").exists() else source.repo
        # Never discover a parent repo or let inherited Git variables redirect object/ref reads.
        self.env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
        self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        try:
            origin = self._read("config", "--local", "--get-all", "remote.origin.url").decode().splitlines()
            bindings = source.project.bindings()
            if len(origin) != 1 or forge_of(origin[0]) != (bindings["forge"], bindings["project"]):
                raise _Unverifiable
        except ValueError as exc:
            raise _Unverifiable from exc
        if not self.ref.startswith(("refs/heads/", "refs/remotes/")):
            raise _Unverifiable
        self._read("check-ref-format", self.ref)
        self.commit = self.tip()

    def _run(self, *args: str, hydrate: bool = False) -> subprocess.CompletedProcess[bytes]:
        try:
            return subprocess.run(
                [
                    "git",
                    f"--git-dir={self.git_dir}",
                    "--no-replace-objects",
                    *([] if hydrate else ["--no-lazy-fetch"]),
                    "--literal-pathspecs",
                    *args,
                ],
                env=self.env,
                capture_output=True,
                check=False,
                timeout=5,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise _Unverifiable from exc

    def _read(self, *args: str, hydrate: bool = False) -> bytes:
        done = self._run(*args, hydrate=hydrate)
        if done.returncode:
            raise _Unverifiable
        return done.stdout

    def tip(self) -> str:
        sha = self._read("rev-parse", "--verify", "--end-of-options", f"{self.ref}^{{commit}}").strip()
        if not _SHA.fullmatch(sha):
            raise _Unverifiable
        commit = sha.decode("ascii")
        if self.ready is not None:
            try:
                if self.ready.read_bytes() != f"{self.ref}\n{commit}\n".encode():
                    raise _Unverifiable
            except OSError as exc:
                raise _Unverifiable from exc
        return commit

    def blob(self, commit: str, path: str) -> str | None:
        """Find an exact regular file in a commit. A successful lookup can prove absence."""
        entry = self._read("ls-tree", "-z", "--full-tree", commit, "--", path)
        if not entry:
            return None
        metadata, separator, name = entry.partition(b"\t")
        if not separator or name != path.encode() + b"\0":
            raise _Unverifiable
        mode, kind, oid = metadata.split()
        if mode not in (b"100644", b"100755") or kind != b"blob":
            return None
        if not _SHA.fullmatch(oid):
            raise _Unverifiable
        # Comparing regular tree entries needs no blob download. Only symbol verification reads content.
        return oid.decode("ascii")

    def symbol(self, oid: str, path: str, symbol: str | None, *, hydrate: bool = False) -> bool:
        """Resolve a unique chain of direct Python class/function declarations, without execution."""
        if symbol is None:
            return True
        if (
            Path(path).suffix not in (".py", ".pyi")
            or int(self._read("cat-file", "-s", oid, hydrate=hydrate)) > _MAX_SYMBOL_BYTES
        ):
            return False
        try:
            scope = ast.parse(self._read("cat-file", "blob", oid)).body
            for part in symbol.split("."):
                matches = [node for node in scope if isinstance(node, _DECLARATIONS) and node.name == part]
                if len(matches) != 1:
                    return False
                scope = matches[0].body
            return True
        except (SyntaxError, ValueError, RecursionError):
            return False

    def unchanged(self, row: Direction) -> bool:
        # A lagging or divergent ref cannot permanently expire evidence from another snapshot.
        if not _SHA.fullmatch(row.verified_at.encode()) or (
            row.verified_at != self.commit
            and self._run("merge-base", "--is-ancestor", row.verified_at, self.commit).returncode
        ):
            raise _Unverifiable
        if not _anchor_path(row.anchor_path):
            raise _Unverifiable
        was = self.blob(row.verified_at, row.anchor_path)
        if was is None or not self.symbol(was, row.anchor_path, row.anchor_symbol):
            raise _Unverifiable
        return row.verified_at == self.commit or was == self.blob(self.commit, row.anchor_path)


def _anchor_path(path: str) -> bool:
    return "\0" not in path and all(part not in ("", ".", "..") for part in path.split("/"))


def _scope(project: DirectionProject, role: str, topic: str) -> dict[str, str]:
    if not role.strip() or not topic.strip():
        raise ValueError("directions require an explicit role and topic")
    return {**project.bindings(), "role": role, "topic": topic}


def _verify(source: DirectionSource, path: str, symbol: str | None, *, hydrate: bool = False) -> str:
    if not _anchor_path(path):
        raise ValueError("directions require a normalized repository-relative anchor path")
    try:
        snapshot = _Snapshot(source)
        oid = snapshot.blob(snapshot.commit, path)
        if oid is None or not snapshot.symbol(oid, path, symbol, hydrate=hydrate) or snapshot.tip() != snapshot.commit:
            raise _Unverifiable
    except (_Unverifiable, UnicodeError) as exc:
        raise ValueError("cannot verify direction anchor at the project's trusted ref") from exc
    return snapshot.commit


class DirectionStore:
    def __init__(self, queries: Queries) -> None:
        self._q = queries

    def record(
        self, source: DirectionSource, *, role: str, topic: str, body: str, path: str, symbol: str | None = None
    ) -> int:
        """Record advice verified at the trusted ref's current commit. Re-verification creates a new record."""
        scope = _scope(source.project, role, topic)
        if not body.strip():
            raise ValueError("directions require a body")
        commit = _verify(source, path, symbol)
        with self._q.transaction(mode="IMMEDIATE") as tx:
            return tx.insert_direction(**scope, body=body, verified_at=commit, anchor_path=path, anchor_symbol=symbol)

    def captured(self, project: DirectionProject, entry: DirectionCapture) -> int | None:
        prior = self._q.direction_capture_by_request(**project.bindings(), request_id=entry.request_id)
        if prior and prior.fingerprint != entry.fingerprint():
            raise ValueError("request ID was reused with a different direction capture")
        return prior.direction_id if prior else None

    def capture(self, source: DirectionSource, entry: DirectionCapture) -> int:
        """Index an explicit director submission once, retaining a link to its durable evidence."""
        if (prior := self.captured(source.project, entry)) is not None:
            return prior
        project = source.project.bindings()
        scope = _scope(source.project, entry.role, entry.topic)
        # This is an owner-authorized write; it may hydrate a symbol in a partial mirror.
        # Recall and sweeps never use lazy fetch.
        commit = _verify(source, entry.path, entry.symbol, hydrate=True)
        with self._q.transaction(mode="IMMEDIATE") as tx:
            if (prior := self.captured(source.project, entry)) is not None:
                return prior
            if entry.source_kind == "consultation" and not tx.resolved_direction_consultation(
                **project, source_ref=entry.source_ref, source_revision=entry.source_revision
            ):
                raise ValueError("not an owner-resolved consultation revision in this project")
            if entry.source_kind == "correction" and not tx.delivered_direction_correction(
                **project, event_seq=int(entry.source_ref)
            ):
                raise ValueError("not a delivered director message in this project")
            row_id = tx.insert_direction(
                **scope, body=entry.body, verified_at=commit, anchor_path=entry.path, anchor_symbol=entry.symbol
            )
            if entry.rejected_because is not None:
                tx.reject_direction(
                    **project, id=row_id, rejected_because=entry.rejected_because, reconsider_if=entry.reconsider_if
                )
            tx.insert_direction_capture(
                **project,
                request_id=entry.request_id,
                source_kind=entry.source_kind,
                source_ref=entry.source_ref,
                source_revision=entry.source_revision,
                fingerprint=entry.fingerprint(),
                direction_id=row_id,
            )
            return row_id

    def has_recallable(self, project: DirectionProject) -> bool:
        return self._q.project_has_recallable_directions(**project.bindings()) is not None

    def inspect(self, project: DirectionProject, id: int) -> Direction | None:
        """Read a historical record by ID, not a freshness check. Use search for current advice."""
        return self._q.direction_by_id(**project.bindings(), id=id)

    def reject(
        self, project: DirectionProject, id: int, *, rejected_because: str, reconsider_if: str | None = None
    ) -> bool:
        if not rejected_because.strip() or (reconsider_if is not None and not reconsider_if.strip()):
            raise ValueError("rejection requires a reason and any supplied reconsideration condition must be nonempty")
        with self._q.transaction(mode="IMMEDIATE") as tx:
            return bool(
                tx.reject_direction(
                    **project.bindings(), id=id, rejected_because=rejected_because, reconsider_if=reconsider_if
                )
            )

    def graveyard(self, project: DirectionProject, *, role: str, topic: str) -> list[Direction]:
        return self._q.direction_graveyard(**_scope(project, role, topic)).fetchall()

    def search(
        self, source: DirectionSource, *, role: str, topic: str, text: str = "", limit: int = 20
    ) -> list[Direction]:
        """Find active, verified advice in one exact scope. Search text is a literal token phrase."""
        candidates = self._candidates(source.project, role, topic, text, limit, failed=False)
        valid, _ = self._validate(source, candidates)
        return valid[:limit]

    def recall(
        self, source: DirectionSource, *, role: str, topic: str, text: str = "", limit: int = 5
    ) -> dict[str, list[Direction]]:
        """Return current advice and applicable failures, checked against the same trusted tip."""
        active = self._candidates(source.project, role, topic, text, limit, failed=False, scan=_MAX_RECALL_CANDIDATES)
        failed = self._candidates(source.project, role, topic, text, limit, failed=True, scan=_MAX_RECALL_CANDIDATES)
        valid, _ = self._validate(source, active + failed)
        return {
            "directions": [row for row in valid if row.state == "active"][:limit],
            "failed_approaches": [row for row in valid if row.state == "rejected"][:limit],
        }

    def _candidates(
        self,
        project: DirectionProject,
        role: str,
        topic: str,
        text: str,
        limit: int,
        *,
        failed: bool,
        scan: int | None = None,
    ) -> list[Direction]:
        scope = _scope(project, role, topic)
        if limit < 1:
            raise ValueError("direction search limit must be positive")
        if "\0" in text:
            raise ValueError("direction search text cannot contain NUL")
        if text.strip():
            phrase = '"' + text.replace('"', '""') + '"'
            state = "rejected" if failed else "active"
            rows = self._q.match_directions(**scope, phrase=phrase, state=state)
        else:
            query = self._q.direction_graveyard if failed else self._q.active_directions
            rows = query(**scope)
        return (rows.limit(scan) if scan is not None else rows).fetchall()

    def expire_stale(self, source: DirectionSource) -> int:
        """Sweep a project's active directions across roles/topics without a search."""
        candidates = self._q.active_project_directions(**source.project.bindings()).fetchall()
        _, expired = self._validate(source, candidates)
        return expired

    def _validate(self, source: DirectionSource, candidates: list[Direction]) -> tuple[list[Direction], int]:
        if not candidates:
            return [], 0
        try:
            snapshot = _Snapshot(source)
        except _Unverifiable:
            return [], 0
        valid, stale = [], []
        anchors: dict[tuple[str, str, str | None], bool | None] = {}
        for row in candidates:
            key = (row.verified_at, row.anchor_path, row.anchor_symbol)
            if key not in anchors:
                try:
                    anchors[key] = snapshot.unchanged(row)
                except (_Unverifiable, UnicodeError):
                    anchors[key] = None
            if anchors[key] is True:
                valid.append(row)
            elif anchors[key] is False and row.state == "active":
                # A stale failure is inapplicable advice, but remains available as audit evidence.
                stale.append(row)
        try:
            if snapshot.tip() != snapshot.commit:
                return [], 0
        except _Unverifiable:
            return [], 0
        expired = 0
        if stale:
            with self._q.transaction(mode="IMMEDIATE") as tx:
                for row in stale:
                    expired += tx.expire_direction(**source.project.bindings(), id=row.id, commit_sha=snapshot.commit)
        return valid, expired
