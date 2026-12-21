"""Offline dispatch cleanup retains replay and feed anchors and can shrink SQLite."""

import json
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from firestorm.cli import main
from firestorm.driver.scheduler import DispatchStore
from firestorm.ops import dispatch_cli
from firestorm.ops.dispatch_cli import run
from firestorm.plugins.embeddings import EmbeddingCache, text_sha256
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.workflow_effects import WORKFLOW_HOST_GRANTS, WorkflowHostEffects
from firestorm.runtime.maintenance import owner_lock

NOW = datetime(2026, 12, 15, 12, tzinfo=timezone.utc)
OLD = NOW - timedelta(days=31)


def _trace(watch, when, *, chart="review_turn", effect="", entity="pr:12"):
    # Seed duplicates as the old dispatcher did, bypassing the new writer.
    with watch.db:
        watch.q.insert_decision_definition(chart=chart, digest="pin", definition_json="{}")
        watch.q.insert_decision_trace(
            watch_id="watch", entity_key=entity, chart=chart, digest="pin", revision="head",
            phase="settled", path='["ready"]', exit_kind="active", effect=effect,
            observation_json=json.dumps({"decision_slot": chart, "facts": {"body": "x" * 8192}}),
            observed_at=when.isoformat(), payload_id=None, latest_sweep=None,
        )
        return watch.sweep_watermark()[0]


def _args(root, *, apply=False, vacuum=False):
    return SimpleNamespace(instance_root=root, apply=apply, vacuum=vacuum,
                           backup=root / "backup.sqlite3" if apply else None)


def _traces(db):
    return db.execute("SELECT id, last_seen_at, (observation_json IS NOT NULL OR payload_id IS NOT NULL) FROM decision_chart_trace ORDER BY id").fetchall()


def _workflow(store, run_id="flow"):
    q = store.watches.q
    with store.db:
        assert (
            q.insert_review_run(
                id=run_id,
                watch_id="storm",
                pr=12,
                head_sha="head",
                base_ref="trunk",
                base_sha="base",
                manifest_id="pin",
                rule_key=run_id,
                supersession_group=None,
                event_json="{}",
            )
            == 1
        )


def _runner(db, now, backend=None, *, run_id="flow"):
    return WorkflowHostEffects(
        db,
        HostAccess(WORKFLOW_HOST_GRANTS, lambda _: False, storm_id="storm"),
        run_id,
        now,
        lambda: backend,
    )


def _effect(key, name, **args):
    return {"actors": {}, "host_effects": {key: {"effect": name, "args": args}}}


def test_document_write_rolls_back_if_receipt_cannot_commit(tmp_path):
    store = DispatchStore(tmp_path / "dispatch.sqlite3")
    plan = _effect("put", "docs_put", collection="records", documents=[{"doc_id": "a", "doc": {}}])
    with closing(store.db) as db:
        _workflow(store)
        # A failure mirroring the receipt must abort the document write as well.
        db.execute("""CREATE TEMP TRIGGER reject_receipt BEFORE INSERT ON workflow_host_effect
                      BEGIN SELECT RAISE(ABORT, 'journal unavailable'); END""")
        runner = _runner(db, NOW)
        with pytest.raises(sqlite3.IntegrityError, match="journal unavailable"):
            runner.advance(plan, {})
        assert store.watches.q.storm_document(storm_id="storm", collection="records", doc_id="a") is None
        assert list(store.watches.q.host_effect_fingerprints(run_id="flow")) == []
        db.execute("DROP TRIGGER reject_receipt")
        settled = {}
        runner.advance(plan, settled)
        assert settled["put"]["documents"] == [{"doc_id": "a", "rev": 1, "changed": True}]


def test_interrupted_http_reservation_never_reissues_request(tmp_path):
    class ProcessLost(BaseException):
        pass

    class Backend:
        space = "fixture"
        calls = 0

        def embed(self, _texts):
            self.calls += 1
            raise ProcessLost()

    backend = Backend()
    path = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(path)
    plan = _effect("embed", "embed", texts=["private input"], profile="default")
    with closing(store.db) as db:
        _workflow(store)
        with pytest.raises(ProcessLost):
            _runner(db, NOW, backend).advance(plan, {})
        reservation = store.watches.q.host_effect_receipt(run_id="flow", future_key="embed")
        assert (reservation.status, reservation.receipt_json) == ("pending", None)
    store = DispatchStore(path, migrate=False)
    with closing(store.db) as db:
        settled = {}
        _runner(db, NOW, backend).advance(plan, settled)
        assert settled["embed"]["status"] == "unavailable"
        assert backend.calls == 1
        receipt = store.watches.q.host_effect_receipt(run_id="flow", future_key="embed")
        assert (receipt.status, json.loads(receipt.receipt_json)) == ("settled", settled["embed"])


def test_offline_prunes_expired_docs_and_unreferenced_vectors_but_preserves_receipts(tmp_path, monkeypatch):
    monkeypatch.setattr(dispatch_cli, "DEFAULT_CACHE_ENTRIES", 1)
    backend = SimpleNamespace(space="fixture", embed=lambda texts: [(3.0, 4.0)] * len(texts))
    path = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(path)
    put = _effect(
        "put",
        "docs_put",
        collection="records",
        documents=[
            {"doc_id": "a", "doc": {"durable": "snapshot"}, "expires_at": NOW.isoformat()},
        ],
    )
    read = _effect("get", "docs_get", collection="records", doc_id="a")
    embed = _effect("embed", "embed", texts=["keep"], profile="default")
    plan = {"actors": {}, "host_effects": put["host_effects"] | read["host_effects"] | embed["host_effects"]}
    before = {}
    with closing(store.db) as db:
        _workflow(store)
        _runner(db, OLD, backend).advance(plan, before)
        with db:
            EmbeddingCache(db).put("fixture", text_sha256("drop"), [1.0, 0.0], now=NOW)
    dry_run = run(_args(tmp_path), now=NOW)
    assert (dry_run.expired_documents_to_delete, dry_run.embedding_vectors_to_prune) == (1, 1)
    applied = run(_args(tmp_path, apply=True), now=NOW)
    assert (applied.expired_documents_to_delete, applied.embedding_vectors_to_prune) == (1, 1)
    store = DispatchStore(path, migrate=False)
    with closing(store.db) as db:
        assert store.watches.q.storm_document(storm_id="storm", collection="records", doc_id="a") is None
        assert EmbeddingCache(db).get("fixture", text_sha256("drop")) is None
        replay = {}
        _runner(db, NOW).advance(plan, replay)
        assert replay == before
        assert replay["get"]["document"]["doc"] == {"durable": "snapshot"}


def test_expiry_and_recreation_do_not_reuse_a_replayed_patch_fence(tmp_path):
    path = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(path)
    put = _effect(
        "put",
        "docs_put",
        collection="records",
        documents=[{"doc_id": "a", "doc": {"owner": "original"}, "expires_at": NOW.isoformat()}],
    )
    read = _effect("read", "docs_get", collection="records", doc_id="a")
    plan = {"actors": {}, "host_effects": put["host_effects"] | read["host_effects"]}
    before = {}
    with closing(store.db) as db:
        _workflow(store)
        _runner(db, OLD).advance(plan, before)

    assert run(_args(tmp_path, apply=True, vacuum=True), now=NOW).expired_documents_to_delete == 1
    store = DispatchStore(path, migrate=False)
    with closing(store.db) as db:
        _workflow(store, "replacement")
        replacement = {}
        _runner(db, NOW, run_id="replacement").advance(
            _effect("put", "docs_put", collection="records", documents=[{"doc_id": "a", "doc": {"owner": "new"}}]),
            replacement,
        )
        runner = _runner(db, NOW)
        replay = {}
        runner.advance(plan, replay)
        assert replay == before
        stale_patch = _effect(
            "patch",
            "docs_patch",
            collection="records",
            doc_id="a",
            patch={"owner": "stale"},
            expected_rev=replay["read"]["document"]["rev"],
        )
        plan["host_effects"].update(stale_patch["host_effects"])
        runner.advance(plan, replay)
        new_rev = replacement["put"]["documents"][0]["rev"]
        assert replay["patch"] == {"status": "conflict", "doc_id": "a", "rev": new_rev}
        assert new_rev > before["read"]["document"]["rev"]
        row = store.watches.q.storm_document(storm_id="storm", collection="records", doc_id="a")
        assert (row.run_id, row.rev, json.loads(row.doc_json)) == ("replacement", new_rev, {"owner": "new"})


def test_dry_run_backup_apply_and_vacuum(tmp_path: Path):
    state = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(state)
    with closing(store.db) as db:
        watch = store.watches
        for _ in range(30):
            _trace(watch, OLD)
        # A negative dispatch predecessor is just as important as a true cause.
        pinned = _trace(watch, OLD, effect="wait")
        watch.start_case(activation_id="case", watch_id="watch", pr=12, head_sha="head", base_ref="trunk",
                         base_sha="base", attempt=1, slot=0, now=OLD, graph_revision=1, actor_profile_revision=1,
                         actor={"model": "test"}, prompt="test")
        start = _trace(watch, NOW)
        for seconds in range(1, 101):
            _trace(watch, NOW + timedelta(seconds=seconds))
        first_receipt = _trace(watch, NOW, chart="review_continuation", entity="publication:case")
        last_receipt = _trace(watch, NOW + timedelta(seconds=1), chart="review_continuation", entity="publication:case")
        original = [tuple(row) for row in _traces(db)]
        # The dispatch bridge mirrors even nullable legacy activation IDs by
        # rowid. VACUUM must keep the sparse ID in both indexed tables.
        with db:
            db.execute("""INSERT INTO supervisor_head (rowid, activation_id, watch_id, state, started_at)
                           VALUES (42, NULL, 'watch', 'running', ?)""", (NOW.isoformat(),))
    before = state.read_bytes()
    planned = run(_args(tmp_path), now=NOW)
    assert (planned.duplicate_rows_to_delete, planned.expired_rows_to_delete, planned.expired_inputs_to_clear) == (100, 30, 1)
    assert planned.receipt_payloads_to_intern == 2
    assert state.read_bytes() == before
    assert not (tmp_path / "backup.sqlite3").exists()
    applied = run(_args(tmp_path, apply=True, vacuum=True), now=NOW)
    assert (applied.duplicate_rows_to_delete, applied.expired_rows_to_delete, applied.expired_inputs_to_clear) == (100, 30, 1)
    assert applied.bytes_after < applied.bytes_before
    with closing(sqlite3.connect(tmp_path / "backup.sqlite3")) as backup:
        assert _traces(backup) == original
    with closing(sqlite3.connect(state)) as db:
        assert _traces(db) == [
            (pinned, None, 0), (start, (NOW + timedelta(seconds=100)).isoformat(), 1),
            (first_receipt, None, 1), (last_receipt, None, 1),
        ]
        assert db.execute("SELECT COUNT(*) FROM decision_trace_payload").fetchone()[0] == 1
        assert db.execute("SELECT rowid FROM supervisor_head").fetchall() == [(42,)]
        assert db.execute("SELECT rowid FROM dispatch_head").fetchall() == [(42,)]
    fresh = run(_args(tmp_path), now=NOW)
    assert fresh.receipt_payloads_to_intern == 0
    assert (fresh.duplicate_rows_to_delete, fresh.expired_rows_to_delete, fresh.expired_inputs_to_clear) == (0, 0, 0)



def test_offline_packs_clock_vectors_without_changing_replay_inputs(tmp_path):
    state = tmp_path / "dispatch.sqlite3"
    store = DispatchStore(state)
    first = NOW - timedelta(days=30)
    raw_inputs = [json.dumps({
        "decision_slot": "turn_baseline",
        "facts": {"body": "x" * 8192, "age_seconds": age, "head_age_seconds": 0.12345678901234566,
                  "cases": [{"elapsed_seconds": age, "attempt": 1}, {"elapsed_seconds": None}]},
        "outcome": {"action": "wait"},
    }, separators=(",", ":")) for age in (-0.0, 0.000001)]
    q = store.watches.q
    with closing(store.db) as db, db:
        q.insert_decision_definition(chart="review_turn", digest="pin", definition_json="{}")
        for now, raw in zip((first, NOW), raw_inputs, strict=True):
            q.insert_decision_trace(
                watch_id="watch", chart="review_turn", entity_key="pr:12", phase="settled", digest="pin",
                revision="head", path="[]", exit_kind="wait", effect="", observed_at=now.isoformat(),
                observation_json=raw, payload_id=None, latest_sweep=None,
            )
        original = q.replay_decision_observations(since=first.isoformat()).fetchall()

    assert run(_args(tmp_path), now=NOW).clock_snapshots_to_pack == 2
    assert run(_args(tmp_path, apply=True), now=NOW).clock_snapshots_to_pack == 2
    assert run(_args(tmp_path), now=NOW).clock_snapshots_to_pack == 0
    store = DispatchStore(state)
    q = store.watches.q
    with closing(store.db) as db:
        assert q.replay_decision_observations(since=first.isoformat()).fetchall() == original
        assert len({row[0] for row in db.execute("SELECT payload_id FROM decision_chart_trace")}) == 1
        assert db.execute("SELECT COUNT(*) FROM decision_trace_payload").fetchone()[0] == 1
        assert store.maintenance(now=NOW + timedelta(microseconds=1)) == 1
        assert q.replay_decision_observations(since=first.isoformat()).fetchall() == original[1:]
        assert db.execute("SELECT COUNT(*) FROM decision_trace_payload").fetchone()[0] == 1
        assert store.maintenance(now=NOW + timedelta(days=31)) == 1
        assert db.execute("SELECT COUNT(*) FROM decision_trace_payload").fetchone()[0] == 0


def test_cli_exposes_read_only_plan(tmp_path, monkeypatch, capsys):
    DispatchStore(tmp_path / "dispatch.sqlite3").db.close()
    monkeypatch.setattr(sys, "argv", ["firestorm", "dispatch", "prune-traces", "--instance-root", str(tmp_path)])
    main()
    report = json.loads(capsys.readouterr().out)
    assert report["mode"] == "dry-run"
    assert report["bytes_before"] > 0
    assert report["bytes_after"] is None


def test_apply_refuses_owner_missing_backup_and_existing_backup(tmp_path: Path):
    DispatchStore(tmp_path / "dispatch.sqlite3").db.close()
    args = _args(tmp_path, apply=True)
    for lock in ("dispatch.lock", "schema.lock"):
        with owner_lock(tmp_path / lock):
            with pytest.raises(RuntimeError, match=lock):
                run(args, now=NOW)
            assert not args.backup.exists()
    with pytest.raises(ValueError, match="--backup"):
        run(SimpleNamespace(**(vars(args) | {"backup": None})), now=NOW)
    args.backup.write_text("irreplaceable")
    with pytest.raises(FileExistsError):
        run(args, now=NOW)
    assert args.backup.read_text() == "irreplaceable"
    args.backup.unlink()
    with closing(sqlite3.connect(tmp_path / "dispatch.sqlite3")) as reader:
        reader.execute("BEGIN")
        reader.execute("SELECT COUNT(*) FROM decision_chart_trace").fetchone()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            run(args, now=NOW)
        assert not args.backup.exists()
