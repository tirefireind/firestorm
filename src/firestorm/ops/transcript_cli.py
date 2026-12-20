"""Export old Firestorm transcript history and reclaim verified redundant storage."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import sqlite3
import stat
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from anosqlc_runtime import ConnectionBuilder
from firestorm._health_queries import Queries as HealthQueries
from firestorm._queries import Queries

from firestorm.connections import read_only
from firestorm.mailbox import Mailbox
from firestorm.ops.legacy_transcript import (
    BODY_KINDS,
    RECEIPTS,
    SPAM_KINDS,
    Journal,
    Source,
    compact,
    declares_native_transcript,
    digest_file,
    encoded,
    exact_file,
    legacy_id,
    legacy_store,
    merge_sources,
    source_payload,
    verify_export,
    verify_native,
    write_export,
)
from firestorm.runtime.boot_identity import current_boot_id, read_birth_marker, runner_pid_absent
from firestorm.runtime.maintenance import owner_lock, web_owner_path
from firestorm.transcript import TranscriptStore


@dataclass
class Report:
    archived_checked: int = 0
    other_sessions_untouched: int = 0
    legacy_segments: int = 0
    pi_slices: int = 0
    transcript_rows_to_slim: int = 0
    spam_rows_to_delete: int = 0
    journal_bytes_to_reclaim: int = 0
    journals: list[str] = field(default_factory=list)
    journals_retained: dict[str, str] = field(default_factory=dict)


def _maybe(path: Path) -> bool:
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    return True


def _dir(path: Path) -> Path:
    if not path.is_dir() or path.resolve(strict=True) != path:
        raise ValueError(f"not an exact directory: {path}")
    return path


def _absolute(path: Path) -> Path:
    # Bazel's binary runs from runfiles, not the caller's workspace.
    cwd = Path(os.environ.get("BUILD_WORKING_DIRECTORY", Path.cwd()))
    path = cwd / path.expanduser()
    return Path(os.path.abspath(path))


def _sync(path: Path, *, directory: bool = False) -> None:
    fd = os.open(path, os.O_RDONLY | (os.O_DIRECTORY if directory else 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _resident(paths: set[Path], sid: str) -> str | None:
    for directory in sorted(paths):
        if not _maybe(directory):
            continue
        _dir(directory)
        birth = directory / "birth.json"
        if _maybe(birth):
            exact_file(birth)
            marker = read_birth_marker(birth, sid)
            if marker is None:
                return f"unverifiable birth marker: {birth}"
            if marker["boot_id"] == current_boot_id() and not runner_pid_absent(marker["runner_pid"]):
                return f"possible live runner: {birth}"
        for name in ("control.sock", "events.sock", "driver.sock"):
            path = directory / name
            if not _maybe(path):
                continue
            if not stat.S_ISSOCK(path.lstat().st_mode):
                return f"unexpected socket path: {path}"
            with socket.socket(socket.AF_UNIX) as client:
                client.settimeout(0.1)
                try:
                    client.connect(os.fspath(path))
                except ConnectionRefusedError:
                    continue  # A stale Unix socket is not a resident owner.
                except OSError:
                    return f"could not rule out owner of {path}"
                return f"runner is listening at {path}"
    return None


def _source_files(roots: list[Path], sid: str) -> tuple[set[Path], Journal | None]:
    if not sid or sid in {".", ".."} or "/" in sid or "\x00" in sid:
        raise ValueError("unsafe activation ID")
    paths = {root / sid for root in roots}
    existing = [_dir(path) for path in sorted(paths) if _maybe(path)]
    journals = [path / "events.jsonl" for path in existing if _maybe(path / "events.jsonl")]
    if len(journals) > 1:
        raise ValueError("more than one exact journal for the activation")
    return paths, Journal.read(journals[0], sid) if journals else None


def _has_pi_log(paths: set[Path]) -> bool:
    for path in sorted(paths):
        directory = path / "pi-session"
        # Enumerate exactly; an unreadable or redirected directory isn't proof
        # of an empty startup. Even an empty *.jsonl leaves the slice ambiguous.
        if _maybe(directory) and any(entry.name.endswith(".jsonl") for entry in _dir(directory).iterdir()):
            return True
    return False


@dataclass
class _DatabaseSources:
    sources: list[Source] = field(default_factory=list)
    changes: list[tuple[int, str]] = field(default_factory=list)
    native_receipt: bool = False
    has_transcript_rows: bool = False


def _db_sources(q: Queries, sid: str) -> _DatabaseSources:
    result = _DatabaseSources()
    for row in q.transcript_cleanup_events(
        session_id=sid, kinds=json.dumps(sorted(BODY_KINDS | SPAM_KINDS | RECEIPTS))
    ):
        event = json.loads(row.body)
        if not isinstance(event, dict) or event.get("type") != row.kind:
            raise ValueError(f"event {row.seq} does not match SQLite kind {row.kind}")
        result.native_receipt |= declares_native_transcript(event)
        if row.kind in RECEIPTS:
            continue
        # A metadata-only transcript row is evidence even when it has no body to export.
        result.has_transcript_rows = True
        if not source_payload(event):
            continue
        runner_seq = event.get("runner_sequence")
        if "runner_sequence" in event and (type(runner_seq) is not int or runner_seq < 1):
            raise ValueError(f"event {row.seq} has invalid runner_sequence")
        if not isinstance(event.get("recorded_at", row.created_at), str):
            raise TypeError(f"event {row.seq} has invalid timestamp")
        result.sources.append(
            Source({**event, "recorded_at": event.get("recorded_at", row.created_at)}, row.seq, runner_seq)
        )
        if row.kind not in SPAM_KINDS:
            result.changes.append((row.seq, encoded(compact(event)).decode()))
    return result


def _backup(db: sqlite3.Connection, path: Path) -> None:
    # Reserve the name before sqlite opens it; never overwrite a prior backup.
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    try:
        with closing(sqlite3.connect(path)) as target:
            db.backup(target)
            if HealthQueries(target).quick_check().quick_check != "ok":
                raise ValueError(f"backup failed SQLite quick_check: {path}")
        _sync(path)
        _sync(path.parent, directory=True)
    except BaseException:
        path.unlink()
        raise


def _space_for_vacuum(state: Path) -> None:
    wal = state.with_name(state.name + "-wal")
    size = state.stat().st_size + (wal.stat().st_size if _maybe(wal) else 0)
    needed = 2 * size  # SQLite can need up to twice the original DB size in free space.
    if shutil.disk_usage(state.parent).free < needed:
        raise ValueError(f"VACUUM needs at least {needed} free bytes on {state.parent}")


def _publish(source: Path, target: Path) -> None:
    try:
        os.link(source, target)
    except FileExistsError:
        exact_file(target)
        if digest_file(source) != digest_file(target):
            raise ValueError(f"existing export has different contents: {target}") from None


def _export(q: Queries, args: argparse.Namespace, sid: str, started_at: str, sources: list[Source]) -> None:
    directory = args.instance_root / "legacy-transcripts"
    if args.apply:
        directory.mkdir(mode=0o700, exist_ok=True)
        _dir(directory)
        _sync(directory.parent, directory=True)
    elif _maybe(directory):
        _dir(directory)
    target = directory / f"{legacy_id(sid)}.jsonl"
    with TemporaryDirectory(dir=directory if args.apply else None, prefix=".transcript-") as tmp:
        stage = Path(tmp) / target.name
        write_export(stage, sid, started_at, sources)
        staged_store = legacy_store(stage, sid)
        size, count = verify_export(staged_store, sid, sources)
        if count != len(sources) + 1:
            raise ValueError("legacy export did not publish one entry per source")
        digest = digest_file(stage)
        if _maybe(target):
            exact_file(target)
            if digest_file(target) != digest:
                raise ValueError(f"unregistered export conflicts with source: {target}")
        if not args.apply:
            return
        _sync(staged_store.index_path)
        _publish(stage, target)
        _publish(staged_store.index_path, target.with_suffix(".idx"))
        _sync(directory, directory=True)
        q.register_legacy_transcript(
            segment_id=legacy_id(sid),
            activation_id=sid,
            path=os.fspath(target),
            sha256=digest,
            committed_bytes=size,
            entry_count=count,
        )
        q.insert_activation_transcript_slice(
            activation_id=sid, segment_id=legacy_id(sid), start_offset=0, end_offset=size
        )


def _verify_slice(q: Queries, args: argparse.Namespace, sid: str, slice_: Any, sources: list[Source]) -> None:
    path = Path(slice_.path)
    info = exact_file(path)
    size = info.st_size
    if (
        slice_.storage_tier != "local"
        or slice_.end_offset is None
        or not size
        or not slice_.end_offset
        or (slice_.harness == "pi" and info.st_nlink != 1)
    ):
        raise ValueError("registered transcript is not an exact closed local slice")
    if q.transcript_cleanup_overlap(
        segment_id=slice_.segment_id, activation_id=sid, start_offset=slice_.start_offset, end_offset=slice_.end_offset
    ):
        raise ValueError("registered transcript overlaps another activation's slice")
    with TemporaryDirectory(prefix="firestorm-transcript-index-") as tmp:
        # Verification must scan the source, not trust the old sidecar. Using a
        # private sidecar also makes a dry run read-only against instance storage.
        index = Path(tmp) / "verify.idx"
        if slice_.harness == "legacy":
            if (
                slice_.segment_id != legacy_id(sid)
                or slice_.session_id != sid
                or slice_.start_offset != 0
                or slice_.end_offset != size
                or slice_.committed_bytes != size
                or not slice_.sealed_at
                or digest_file(path) != slice_.sha256
            ):
                raise ValueError("legacy export failed seal/identity verification")
            if verify_export(legacy_store(path, sid, index_path=index), sid, sources) != (size, slice_.entry_count):
                raise ValueError("legacy export does not match registry counts")
        elif slice_.harness == "pi":
            verify_native(
                TranscriptStore(path, pi_session_id=slice_.native_session_id, index_path=index),
                slice_.start_offset,
                slice_.end_offset,
                sources,
            )
            for cursor in q.native_transcript_summary_cursors(activation_id=sid):
                if cursor.segment_id == slice_.segment_id and cursor.next_offset < slice_.end_offset:
                    raise ValueError("native summary cursor has not reached the end of the slice")
        else:
            raise ValueError(f"unsupported registered harness {slice_.harness!r}")


def _reclaim_blocker(q: Queries, mailbox: Mailbox, journal: Journal, session: Any) -> str | None:
    sid = session.id
    if journal.last_kind != "runner_stopped":
        return "no terminal runner_stopped receipt at the exact journal tail"
    if not (
        session.runner_cursor == mailbox.cursor(sid) == journal.count
        and mailbox.cursor(f"file:{sid}") == journal.stamp[2]
    ):
        return "web sequence, mailbox sequence, and mailbox byte cursor do not all equal the exact journal tail"
    if _maybe(journal.path.with_name("lifecycle.jsonl")):
        return "an alternative lifecycle journal already exists beside this journal"
    if q.retired_agent_wake_claims(session_id=sid).fetchone() or q.pending_continuations(session_id=sid).fetchone():
        return "unresolved retired claims still need journal evidence"
    if not journal.matches_web_receipts(q.transcript_cleanup_journal_receipts(session_id=sid)):
        return "journal records do not match the web's persisted replay receipts"
    return None


def _process(
    q: Queries, args: argparse.Namespace, roots: list[Path], mailbox: Mailbox | None
) -> tuple[Report, list[tuple[Journal, set[Path], str]]]:
    report = Report()
    reclaim = []
    all_kinds = json.dumps(sorted(BODY_KINDS | SPAM_KINDS))
    if not args.activation and (orphan := q.transcript_cleanup_orphan(kinds=all_kinds)):
        raise ValueError(f"transcript event without a registered activation: {orphan.session_id}")
    sessions = q.transcript_cleanup_sessions().fetchall()
    if args.activation:
        selected = set(args.activation)
        if not selected <= {s.id for s in sessions if s.status == "archived"}:
            raise ValueError("every --activation must name a registered archived activation")
        sessions = [s for s in sessions if s.id in selected]
    else:
        registered = {s.id for s in sessions}
        for root in roots:
            if _maybe(root):
                for path in sorted(_dir(root).iterdir()):
                    if path.name not in registered and path.is_dir() and _maybe(path / "events.jsonl"):
                        report.journals_retained[os.fspath(path / "events.jsonl")] = "no registered activation"
    for session in sessions:
        if session.status != "archived":
            report.other_sessions_untouched += 1
            continue
        sid = session.id
        try:
            paths, journal = _source_files(roots, sid)
            owner_paths = paths | {args.instance_root / "driver" / sid}
            database = _db_sources(q, sid)
            slices = q.native_transcript_slices(session_ids=json.dumps([sid])).fetchall()
            spam = q.transcript_cleanup_count_spam(session_id=sid).count
            has_lifecycle = any(_maybe(path / "lifecycle.jsonl") for path in paths)
            if not (database.sources or journal is not None or slices or spam or database.native_receipt):
                # A runner can write lifecycle.jsonl before Pi starts. Check for
                # metadata-only transcript rows or a Pi log before treating it
                # as an empty start. Never infer a slice from that Pi log.
                if not has_lifecycle or not (database.has_transcript_rows or _has_pi_log(paths)):
                    continue
            native_evidence = (
                has_lifecycle or database.native_receipt or (journal is not None and journal.native_receipt)
            )
            if reason := _resident(owner_paths, sid):
                raise ValueError(reason)
            sources = merge_sources(database.sources, journal)
            if len(slices) > 1:
                raise ValueError("more than one registered slice for the activation")
            if (not slices or slices[0].harness == "legacy") and native_evidence:
                raise ValueError("native Pi transcript evidence exists without a registered Pi slice")
            if slices:
                _verify_slice(q, args, sid, slices[0], sources)
                report.pi_slices += slices[0].harness == "pi"
                report.legacy_segments += slices[0].harness == "legacy"
            elif sources or journal or spam:
                if args.command == "purge-db":
                    raise ValueError("run export-legacy before purge-db")
                _export(q, args, sid, session.started_at, sources)
                report.legacy_segments += 1
            if journal is not None:
                journal.recheck()
                journal.sources.clear()  # Do not retain bodies across the instance-wide pass.
            report.archived_checked += 1
            report.transcript_rows_to_slim += len(database.changes)
            report.spam_rows_to_delete += spam
            if args.command != "purge-db":
                continue
            if mailbox is not None and journal is not None:
                if reason := _reclaim_blocker(q, mailbox, journal, session):
                    report.journals_retained[os.fspath(journal.path)] = reason
                else:
                    report.journals.append(os.fspath(journal.path))
                    report.journal_bytes_to_reclaim += journal.stamp[2]
                    reclaim.append((journal, owner_paths, sid))
            if args.apply:
                for seq, body in database.changes:
                    q.transcript_cleanup_update(seq=seq, body=body)
                if spam:
                    q.transcript_cleanup_delete_spam(session_id=sid)
        except (OSError, ValueError, TypeError) as exc:
            raise ValueError(f"activation {sid}: {exc}") from exc
    return report, reclaim


def run(args: argparse.Namespace) -> Report:
    args.instance_root = _dir(_absolute(args.instance_root))
    args.web_state = _absolute(args.web_state)
    exact_file(args.web_state)
    roots = [args.instance_root / "activations", *(_dir(_absolute(root)) for root in args.archive_root)]
    if len(set(roots)) != len(roots):
        raise ValueError("duplicate archive root")
    if args.apply != (args.backup is not None):
        raise ValueError("--apply and a fresh --backup path are required together")
    with ExitStack() as stack:
        if args.apply:
            # dispatch.lock also fences older dispatchers; schema.lock fences a
            # managed restart's ExecStartPre. Stop pre-lock web versions first.
            for path in (
                web_owner_path(args.web_state),
                args.instance_root / "dispatch.lock",
                args.instance_root / "schema.lock",
            ):
                stack.enter_context(owner_lock(path))
            db = ConnectionBuilder(
                os.fspath(args.web_state), pragmas=("foreign_keys=ON", "synchronous=FULL", "busy_timeout=0")
            ).open()
            db.row_factory = sqlite3.Row
        else:
            db = read_only(args.web_state, database="web")
        stack.callback(db.close)
        mailbox = None
        if args.reclaim_journals:
            state = args.instance_root / "dispatch.sqlite3"
            exact_file(state)
            dispatch = stack.enter_context(closing(read_only(state, database="dispatch")))
            mailbox = Mailbox(dispatch, migrate=False)
        if args.apply:
            _backup(db, _absolute(args.backup))
            if args.vacuum:
                _space_for_vacuum(args.web_state)
        q = Queries(db)
        with q.transaction(mode="IMMEDIATE" if args.apply else "DEFERRED"):
            report, reclaim = _process(q, args, roots, mailbox)
            for journal, _, _ in reclaim:
                journal.recheck()
        if args.apply:
            if args.vacuum:
                _space_for_vacuum(args.web_state)
                q.transcript_cleanup_vacuum()
                if HealthQueries(db).quick_check().quick_check != "ok":
                    raise ValueError("SQLite quick_check failed after VACUUM")
                wal = args.web_state.with_name(args.web_state.name + "-wal")
                if _maybe(wal) and wal.stat().st_size:
                    raise ValueError("could not truncate the SQLite WAL; close other readers and rerun")
            for journal, paths, sid in reclaim:
                if reason := _resident(paths, sid):
                    raise ValueError(f"journal retained for {sid}: {reason}")
                journal.recheck()
                journal.path.unlink()
                _sync(journal.path.parent, directory=True)
    return report


def add_commands(parser: argparse.ArgumentParser) -> None:
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("export-legacy", "verify and register legacy archive segments"),
        ("purge-db", "verify and reclaim redundant transcript storage"),
    ):
        p = commands.add_parser(name, help=help_text)
        p.add_argument("--instance-root", required=True, type=Path)
        p.add_argument("--web-state", required=True, type=Path)
        p.add_argument(
            "--archive-root",
            action="append",
            type=Path,
            default=[],
            help="additional root with <activation-id>/events.jsonl",
        )
        p.add_argument("--activation", action="append", help="limit to these archived activations")
        p.add_argument("--apply", action="store_true", help="write changes (default: dry run)")
        p.add_argument("--backup", type=Path, help="fresh destination for a pre-change SQLite backup")
        p.set_defaults(reclaim_journals=False, vacuum=False, transcript_handler=execute)
        if name == "purge-db":
            p.add_argument(
                "--reclaim-journals", action="store_true", help="also unlink exact, fully consumed events.jsonl files"
            )
            p.add_argument("--vacuum", action="store_true", help="compact SQLite after committing cleanup")


def execute(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    try:
        result = run(args)
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        parser.exit(1, f"firestorm transcript {args.command}: {exc}\n")
    print(json.dumps({"mode": "apply" if args.apply else "dry-run", **asdict(result)}, indent=2))
