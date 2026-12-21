"""Plan or reclaim redundant dispatch storage offline."""

from __future__ import annotations

import argparse
import json
import sqlite3
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from itertools import batched, groupby
from pathlib import Path
from tempfile import TemporaryFile
from typing import Any, TextIO

from firestorm._watch_queries import SCHEMA, Queries

from firestorm.connections import read_only
from firestorm.ops.legacy_transcript import exact_file
from firestorm.ops.sqlite_maintenance import (
    absolute_path,
    backup_database,
    database_bytes,
    quick_check,
    require_space,
    space_for_vacuum,
)
from firestorm.plugins.documents import utc_timestamp
from firestorm.plugins.embeddings import DEFAULT_CACHE_ENTRIES, EmbeddingCache
from firestorm.runtime.maintenance import owner_lock
from firestorm.schema import prepare
from firestorm.watch.decision_history import (
    OBSERVATION_RETENTION,
    intern_trace_payload,
    is_delivery_receipt,
    pack_trace_payload,
)


@dataclass
class Plan:
    before: str
    bytes_before: int
    duplicate_rows_to_delete: int = 0
    expired_rows_to_delete: int = 0
    expired_inputs_to_clear: int = 0
    receipt_payloads_to_intern: int = 0
    clock_snapshots_to_pack: int = 0
    expired_documents_to_delete: int = 0
    embedding_vectors_to_prune: int = 0
    bytes_after: int | None = None


def _stream(row) -> tuple[str, ...]:
    return (row.watch_id, row.chart, row.entity_key, row.phase)


def _signature(row) -> tuple[str | None, ...]:
    return (row.revision, row.digest, row.path, row.exit_kind, row.effect, row.observation_json)


def _scan(q: Queries, plan: Plan, staged: TextIO | None) -> None:
    # One run at a time. Stage only IDs and timestamps, never payloads.
    # Do not change tables until the history cursor has closed.
    def stage(action: str, trace_id: int, value: str | None = None) -> None:
        if staged is not None:
            staged.write(json.dumps((action, trace_id, value)) + "\n")

    def keep(row, end: str) -> None:
        if end < plan.before and (row.observation_json is not None or row.payload_id is not None):
            plan.expired_inputs_to_clear += 1
        if end >= plan.before and row.payload_id is None and row.observation_json is not None:
            packed = pack_trace_payload(row.chart, row.entity_key, row.observation_json)
            if packed is not None:
                if row.chart == "review_continuation":
                    plan.receipt_payloads_to_intern += 1
                else:
                    plan.clock_snapshots_to_pack += 1
                stage("pack", row.id)
        if end > row.last_seen:
            stage("extend", row.id, end)

    with closing(iter(q.trace_maintenance_history())) as rows:
        for _, stream in groupby(rows, _stream):
            anchor = next(stream)
            end = anchor.last_seen
            dedup_allowed = None
            for row in stream:
                if (end >= plan.before and row.last_seen >= plan.before and not row.pinned
                    and anchor.payload_id is None and row.payload_id is None
                    and anchor.observation_json is not None and _signature(anchor) == _signature(row)):
                    if dedup_allowed is None:
                        slot = json.loads(anchor.observation_json).get("decision_slot")
                        dedup_allowed = not is_delivery_receipt(anchor.chart, slot)
                    if dedup_allowed:
                        end = max(end, row.last_seen)
                        plan.duplicate_rows_to_delete += 1
                        stage("delete", row.id)
                        continue
                if end < plan.before and not anchor.pinned:
                    plan.expired_rows_to_delete += 1
                    stage("delete", anchor.id)
                else:
                    keep(anchor, end)
                anchor, end, dedup_allowed = row, row.last_seen, None
            # Keep the current row (or its run anchor), even after input expiry.
            keep(anchor, end)



def _apply(q: Queries, plan: Plan, staged: TextIO) -> None:
    staged.seek(0)
    for batch in batched(map(json.loads, staged), 2000):
        deletes = [key for action, key, _ in batch if action == "delete"]
        extensions = {key: stamp for action, key, stamp in batch if action == "extend"}
        if deletes:
            q.trace_maintenance_delete(ids=json.dumps(deletes))
        if extensions:
            q.trace_maintenance_extend(ends=json.dumps(extensions))
        for key in (key for action, key, _ in batch if action == "pack"):
            row = q.trace_maintenance_inline_input(id=key)
            if row is None or (packed := pack_trace_payload(row.chart, row.entity_key, row.observation_json)) is None:
                raise ValueError("staged decision trace input is no longer packable")
            template, delta = packed
            payload_id = intern_trace_payload(q, template)
            if q.trace_maintenance_pack(id=key, payload_id=payload_id, delta=delta, original=row.observation_json) != 1:
                raise ValueError("staged decision trace input changed before packing")
    q.prune_decision_observations(before=plan.before)
    q.prune_unreferenced_decision_payloads()


def _checkpoint(q: Queries, state: Path) -> None:
    q.trace_maintenance_checkpoint()
    wal = state.with_name(state.name + "-wal")
    try:
        if wal.stat().st_size:
            raise ValueError("could not truncate the dispatch WAL; close other SQLite connections")
    except FileNotFoundError:
        pass


def run(args: argparse.Namespace, *, now: datetime | None = None) -> Plan:
    state = absolute_path(args.instance_root) / "dispatch.sqlite3"
    exact_file(state)
    if args.apply != (args.backup is not None):
        raise ValueError("--apply and a fresh --backup path are required together")
    if args.vacuum and not args.apply:
        raise ValueError("--vacuum requires --apply")
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("maintenance clock must be timezone-aware")
    before = (now.astimezone(timezone.utc) - OBSERVATION_RETENTION).isoformat()
    with ExitStack() as stack:
        if args.apply:
            for name in ("dispatch.lock", "schema.lock"):
                stack.enter_context(owner_lock(state.parent / name))
            db = stack.enter_context(closing(sqlite3.connect(state.as_uri() + "?mode=rw", uri=True, timeout=0)))
            db.row_factory = sqlite3.Row
            q = Queries(db)
            q.trace_maintenance_exclusive()
            q.trace_maintenance_foreign_keys()
            q.trace_maintenance_synchronous()
            # Also refuse non-Firestorm owners. Keep the exclusive SQLite lock
            # across the backup, mutation and optional vacuum, not just a txn.
            q.trace_maintenance_begin_exclusive()
            db.commit()
        else:
            db = stack.enter_context(closing(read_only(state, database="dispatch")))
        q = Queries(db)
        prepare(db, SCHEMA, migrate=False, store="dispatch")
        plan = Plan(before, database_bytes(state))
        if args.apply:
            backup = absolute_path(args.backup)
            require_space(backup.parent, plan.bytes_before, "backup")
            backup_database(db, backup)
            if args.vacuum:
                space_for_vacuum(state)
            else:
                require_space(state.parent, plan.bytes_before, "cleanup transaction")
        with db:
            (q.trace_maintenance_begin_write if args.apply else q.begin_replay_snapshot)()
            expiry = utc_timestamp(now)
            plan.expired_documents_to_delete = q.count_expired_storm_documents(now=expiry).total
            plan.embedding_vectors_to_prune = q.count_prunable_workflow_embeddings(
                max_entries=DEFAULT_CACHE_ENTRIES
            ).total
            if args.apply:
                # Receipts follow run retention, not document TTL. They
                # contain read snapshots and keep referenced embedding BLOBs live.
                q.delete_expired_storm_documents(now=expiry)
                EmbeddingCache(db).prune(max_entries=DEFAULT_CACHE_ENTRIES)
                with TemporaryFile(mode="w+t", encoding="utf-8", dir=state.parent) as staged:
                    _scan(q, plan, staged)
                    _apply(q, plan, staged)
            else:
                _scan(q, plan, None)
        if args.apply:
            _checkpoint(q, state)
            if args.vacuum:
                space_for_vacuum(state)
                q.trace_maintenance_vacuum()
                quick_check(db)
                _checkpoint(q, state)
            plan.bytes_after = database_bytes(state)
    return plan


def add_commands(parser: argparse.ArgumentParser) -> None:
    commands = parser.add_subparsers(dest="command", required=True)
    prune = commands.add_parser("prune-traces", help="prune traces, expired documents and unreferenced LRU vectors offline")
    prune.add_argument("--instance-root", required=True, type=Path)
    prune.add_argument("--apply", action="store_true", help="write changes (default: read-only plan)")
    prune.add_argument("--backup", type=Path, help="fresh destination for a verified pre-change SQLite backup")
    prune.add_argument("--vacuum", action="store_true", help="reclaim filesystem space after committing cleanup")


def execute(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    try:
        result = run(args)
    except (OSError, sqlite3.Error, ValueError, RuntimeError) as exc:
        parser.exit(1, f"firestorm dispatch {args.command}: {exc}\n")
    payload: dict[str, Any] = {"mode": "apply" if args.apply else "dry-run", **asdict(result)}
    print(json.dumps(payload, indent=2))
