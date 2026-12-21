from __future__ import annotations

import json
import sqlite3
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from threading import Event

import pytest
from job_fixtures import add_job, review_graph, review_source

from firestorm import _queries, _watch_queries, _watch_web_queries
from firestorm.bundles.personas import default_actor_profile
from firestorm.driver.scheduler import DispatchStore
from firestorm.ops import migrate
from firestorm.ops.migrate import migrate_databases
from firestorm.plugins.agent import FEED_SOURCE_ALIASES
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.workflow_effects import WORKFLOW_HOST_GRANTS, WorkflowHostEffects
from firestorm.schema import prepare
from firestorm.store import Store
from firestorm.watch import duty_records
from firestorm.watch.cases import read_packet


@pytest.mark.parametrize("quick_check", [False, True])
def test_migrate_cli_checks_schema_and_only_scans_on_request(tmp_path, monkeypatch, quick_check):
    statements = []
    original_health = migrate.HealthQueries

    def traced_health(db):
        db.set_trace_callback(statements.append)
        return original_health(db)

    monkeypatch.setattr(migrate, "HealthQueries", traced_health)
    args = ["migrate", "--instance-root", str(tmp_path), "--web-state", str(tmp_path / "state.sqlite3")]
    monkeypatch.setattr(sys, "argv", args + (["--quick-check"] if quick_check else []))
    assert migrate.main() == 0
    assert sum("pragma_schema_version" in query for query in statements) == 2
    assert sum("pragma_quick_check" in query for query in statements) == (2 if quick_check else 0)


def test_managed_services_require_prepared_schemas(tmp_path: Path) -> None:
    instance_root = tmp_path / "instance"
    web_state = tmp_path / "web" / "state.sqlite3"
    with pytest.raises(RuntimeError, match="web schema is not prepared: it lacks job"):
        Store(web_state, migrate=False)
    with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks watch"):
        DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(migrate_databases, instance_root, web_state) for _ in range(2)]
        for future in futures:
            future.result(timeout=10)

    web = Store(web_state, migrate=False)
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        add_job(web, "watch-a", "Watch A", "forgejo:owner/repo")
        dispatch.watches.ensure("watch-a")
    finally:
        web.db.close()
        dispatch.db.close()

    migrate_databases(instance_root, web_state)
    web = Store(web_state, migrate=False)
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        assert web.job("watch-a") is not None
        assert dispatch.watches.q.watch_row(watch_id="watch-a") is not None
    finally:
        web.db.close()
        dispatch.db.close()


def test_managed_migration_rekeys_legacy_repair_receipts(tmp_path: Path) -> None:
    web_state = tmp_path / "state.sqlite3"
    with sqlite3.connect(web_state) as db:
        db.execute("""CREATE TABLE pr_repair_dispatch (
            repo TEXT NOT NULL, pr_number INTEGER NOT NULL, publication TEXT NOT NULL,
            PRIMARY KEY (repo, pr_number, publication)
        )""")
        db.execute("INSERT INTO pr_repair_dispatch VALUES ('owner/repo', 42, 'publication-a')")

    migrate_databases(tmp_path, web_state)
    store = Store(web_state, migrate=False)
    try:
        receipt = dict(repo="owner/repo", pr_number=42, publication="publication-a")
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of=None) == 0
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of="refused-command") == 1
        assert store.q.record_pr_repair_dispatch(**receipt, retry_of="refused-command") == 0
        store.db.commit()
    finally:
        store.db.close()

    migrate_databases(tmp_path, web_state)
    with sqlite3.connect(web_state) as db:
        assert db.execute("SELECT * FROM pr_repair_dispatch ORDER BY attempt_key").fetchall() == [
            ("owner/repo", 42, "publication-a", ""),
            ("owner/repo", 42, "publication-a", "refused-command"),
        ]


def test_saved_revision_cutover_keeps_mixed_version_edits(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    job = "cl-review"
    role = "critic"
    profile = default_actor_profile(role)
    config, template = profile.config, profile.template_source
    config_text = json.dumps(config, indent=2) + "\n"
    source = review_graph(review_source()) + "# Keep this comment and trailing whitespace.  \n"
    timestamp = "2026-12-18 14:30:00"

    with closing(sqlite3.connect(path)) as old:
        # Keep an old connection using the old physical tables and their original column order.
        old.executescript("""
            CREATE TABLE persona_bundle (
                job_id TEXT NOT NULL, role TEXT NOT NULL, revision INTEGER NOT NULL,
                config TEXT NOT NULL, template_source TEXT NOT NULL,
                note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (job_id, role, revision)
            );
            CREATE TABLE graph_bundle (
                job_id TEXT NOT NULL, revision INTEGER NOT NULL,
                source TEXT NOT NULL, persona_refs TEXT NOT NULL,
                note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (job_id, revision)
            );
        """)
        with old:
            old.executemany(
                "INSERT INTO persona_bundle VALUES (?, ?, ?, ?, ?, ?, ?)",
                [
                    (job, role, rev, config_text, template + f"\nRevision {rev} — review.\n", " old ", timestamp)
                    for rev in (4, 2)
                ],
            )
            old.executemany(
                "INSERT INTO graph_bundle VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (job, rev, source, f'{{ "{role}" : {pin} }}\n', " old graph ", timestamp)
                    for rev, pin in [(9, 2), (3, 4)]
                ],
            )

        # Reconciled tables alone are not a prepared database: the bridge must also be installed.
        prepare(old, _queries.SCHEMA, migrate=True, store="web")
        _watch_web_queries.Queries(old).migrate()
        with pytest.raises(RuntimeError, match="lacks the saved revision bridge"):
            Store(path, migrate=False)
        store = Store(path)
        with closing(store.db):
            add_job(store, job, "Review", "forgejo:o/r")
        with closing(Store(path, migrate=False).db) as db:
            assert [tuple(row) for row in db.execute("SELECT * FROM actor_bundle ORDER BY revision")] == (
                old.execute("SELECT * FROM persona_bundle ORDER BY revision").fetchall()
            )
            assert [tuple(row) for row in db.execute("SELECT * FROM graph_revision ORDER BY revision")] == (
                old.execute("SELECT * FROM graph_bundle ORDER BY revision").fetchall()
            )

        web = Store(path, migrate=False)
        with closing(web.db):
            assert [row.revision for row in web.actor_revision_history(job, role)] == [4, 2]
            assert [row.revision for row in web.actor_revision_history(job, role, before=4)] == [2]
            assert web.resolved_graph_bundle(job, 3).actor_revisions[role].revision == 4
            assert web.current_graph_bundle(job).actor_revisions[role].revision == 2

            # An old writer's actor + graph edit is invisible to the new reader until commit.
            old.execute("PRAGMA recursive_triggers = ON")
            with old:
                old.execute(
                    "INSERT INTO persona_bundle (job_id, role, revision, config, template_source, note) "
                    "VALUES (?, ?, 5, ?, ?, 'old edit')",
                    (job, role, config_text, template),
                )
                assert web.actor_revision(job, role).revision == 4
                old.execute(
                    "INSERT INTO graph_bundle (job_id, revision, source, persona_refs, note) "
                    "VALUES (?, 10, ?, ?, 'old pin')",
                    (job, source, '{"critic":5}'),
                )
                assert web.graph_bundle(job).revision == 9
            assert web.current_graph_bundle(job).actor_revisions[role].revision == 5

            # The new writer advances both histories; the old reader sees the exact same rows.
            web.db.execute("PRAGMA recursive_triggers = ON")
            saved = web.add_actor_revision(
                job, role, expected_revision=5, config=config, template_source=template, note="new edit"
            )
            assert saved == {"persona_revision": 6, "graph_revision": 11}
            assert old.execute("SELECT * FROM persona_bundle WHERE revision = 6").fetchone() == tuple(
                web.db.execute("SELECT * FROM actor_bundle WHERE revision = 6").fetchone()
            )
            assert old.execute("SELECT * FROM graph_bundle WHERE revision = 11").fetchone() == tuple(
                web.db.execute("SELECT * FROM graph_revision WHERE revision = 11").fetchone()
            )

            # A graph-only edit can still select a historical actor, not the latest revision.
            restored = web.add_graph_bundle(
                job, expected_revision=11, source=source, actor_refs={role: 2}, note="restore pin"
            )
            assert restored == {"graph_revision": 12}
            assert old.execute("SELECT persona_refs FROM graph_bundle WHERE revision = 12").fetchone() == (
                '{"critic": 2}',
            )

    Store(path).db.close()  # A later migrating restart must not recopy or change any edits.
    reopened = Store(path, migrate=False)
    with closing(reopened.db):
        assert [row.revision for row in reopened.actor_revision_history(job, role)] == [6, 5, 4, 2]
        assert reopened.graph_bundle(job).revision == 12
        assert reopened.current_graph_bundle(job).actor_revisions[role].revision == 2
        assert reopened.resolved_graph_bundle(job, 11).actor_revisions[role].revision == 6

    reader = Store.open_read_only(path)
    with closing(reader.db):
        assert reader.current_graph_bundle(job).actor_revisions[role].revision == 2


_DISPATCH_CUTOVER = "migration_0055_dispatch_bookkeeping"
_STAMP = "2026-12-18T10:00:00+00:00"
_DISPATCH_ROWS = {
    "head": ("head-activation", "watch-a", "running", "root", "head details", _STAMP, None, "goal"),
    "task": ("watch-a", 7, "title", "brief", "trunk", "open", "task details", _STAMP, None, 42, "incident", "plan"),
    "branch": ("watch-a", "work", "trunk", "branch-sha", _STAMP),
    "event": ("watch-a", 9, _STAMP, "task dispatched", None, 1, "plan"),
    "pull": ("watch-a", 42, "pull-signature"),
    "child": ("watch-a", "child-a", _STAMP, "running"),
    "task_test_policy": ("watch-a", 7),
    "task_slice": ("watch-a", 7, "build", "//pkg:test", "trunk"),
    "ci_rerun": ("watch-a", 42, "head-a", "[99]", "stuck check", _STAMP),
}


def _seed_dispatch(path: Path, prefix: str) -> None:
    with closing(sqlite3.connect(path)) as db, db:
        for suffix, values in _DISPATCH_ROWS.items():
            if (prefix, suffix) == ("dispatch", "task"):
                values += (None,)  # Legacy tasks have no captured plan assignment.
            marks = ", ".join("?" for _ in values)
            db.execute(f"INSERT INTO {prefix}_{suffix} VALUES ({marks})", values)


def _interrupt_dispatch_migration(tmp_path: Path, web_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    # Interrupt after the copy, at the migration receipt. Neither can become durable alone.
    migrate = _watch_queries.Queries.migrate

    def interrupt_receipt(self):
        def authorize(action, table, *_):
            if action == sqlite3.SQLITE_INSERT and table == "anosqlc_migration":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        self._conn.set_authorizer(authorize)
        try:
            return migrate(self)
        finally:
            self._conn.set_authorizer(None)

    with monkeypatch.context() as m:
        m.setattr(_watch_queries.Queries, "migrate", interrupt_receipt)
        with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
            migrate_databases(tmp_path, web_path)


_PACKET_CUTOVER = "migration_0062_activation_packet_profile"
_INSERT_PREVIOUS_PACKET = """
    INSERT INTO watch_packet (activation_id, graph_revision, persona_revision, actor, prompt)
    VALUES (?, ?, ?, ?, ?)
"""
_SELECT_PREVIOUS_PACKET = "SELECT * FROM watch_packet WHERE activation_id = ?"
_PACKET_PROMPT = "First line\r\nRésumé \x00 with trailing spaces  \n"
_PACKET_ACTOR = '{"model": "pinned-model", "provider": "local"}'


def test_fresh_activation_packet_storage(tmp_path: Path) -> None:
    path = tmp_path / "dispatch.sqlite3"
    dispatch = DispatchStore(path)
    with closing(dispatch.db) as db, db:
        dispatch.watches.q.insert_packet(
            activation_id="fresh",
            graph_revision=12,
            actor_profile_revision=0,
            actor=_PACKET_ACTOR,
            prompt=_PACKET_PROMPT,
        )
        assert tuple(db.execute(_SELECT_PREVIOUS_PACKET, ("fresh",)).fetchone()) == (
            "fresh",
            12,
            0,
            _PACKET_ACTOR,
            _PACKET_PROMPT,
        )
    assert read_packet(path, "fresh") == {
        "activation_id": "fresh",
        "graph_revision": 12,
        "actor_profile_revision": 0,
        "actor": json.loads(_PACKET_ACTOR),
        "prompt": _PACKET_PROMPT,
    }


def test_activation_packet_cutover_survives_interruption_and_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "dispatch.sqlite3"
    web_path = tmp_path / "web.sqlite3"
    previous_migrations = tuple(entry for entry in _watch_queries._MIGRATIONS if entry[0] < _PACKET_CUTOVER)
    previous_packet_schema = dict(previous_migrations)["migration_0002_watch_packet"]
    saved = ("saved", 42, 7, _PACKET_ACTOR, _PACKET_PROMPT)
    with monkeypatch.context() as m:
        m.setattr(_watch_queries, "_MIGRATIONS", previous_migrations)
        migrate_databases(tmp_path, web_path)

    # Keep the previous daemon's connection open across both attempts at rollout.
    with closing(sqlite3.connect(path)) as old:
        with old:
            old.execute(_INSERT_PREVIOUS_PACKET, saved)
        _interrupt_dispatch_migration(tmp_path, web_path, monkeypatch)
        assert old.execute(_SELECT_PREVIOUS_PACKET, ("saved",)).fetchone() == saved
        assert not old.execute("SELECT 1 FROM sqlite_schema WHERE name = 'activation_packet'").fetchone()
        assert not old.execute("SELECT 1 FROM anosqlc_migration WHERE name = ?", (_PACKET_CUTOVER,)).fetchone()
        with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks activation_packet"):
            DispatchStore(path, migrate=False)

        migrate_databases(tmp_path, web_path)
        new = DispatchStore(path, migrate=False)
        with closing(new.db) as db:
            assert tuple(db.execute("SELECT * FROM activation_packet").fetchone()) == saved
            from_old = ("from-old", 8, 0, _PACKET_ACTOR, _PACKET_PROMPT)
            with old:
                old.execute(_INSERT_PREVIOUS_PACKET, from_old)
            row = db.execute("SELECT * FROM activation_packet WHERE activation_id = ?", ("from-old",)).fetchone()
            assert tuple(row) == from_old
            from_new = {
                "activation_id": "from-new",
                "graph_revision": 9,
                "actor_profile_revision": 5,
                "actor": _PACKET_ACTOR,
                "prompt": _PACKET_PROMPT,
            }
            with db:
                new.watches.q.insert_packet(**from_new)
            assert old.execute(_SELECT_PREVIOUS_PACKET, ("from-new",)).fetchone() == tuple(from_new.values())
            with pytest.raises(sqlite3.IntegrityError), db:
                new.watches.q.insert_packet(**(from_new | {"prompt": "must not overwrite"}))
            with pytest.raises(sqlite3.IntegrityError), old:
                old.execute(_INSERT_PREVIOUS_PACKET, from_old)

    # Reopen with the old release's requirements and migrations after the new writer stops.
    with closing(sqlite3.connect(path)) as rollback, rollback:
        prepare(rollback, previous_packet_schema, migrate=False, store="dispatch")
        with monkeypatch.context() as m:
            m.setattr(_watch_queries, "_MIGRATIONS", previous_migrations)
            assert _watch_queries.Queries(rollback).migrate() == []
        assert rollback.execute(_SELECT_PREVIOUS_PACKET, ("from-new",)).fetchone() == tuple(from_new.values())
        rollback.execute(_INSERT_PREVIOUS_PACKET, ("rollback", 31, 17, _PACKET_ACTOR, _PACKET_PROMPT))

    migrate_databases(tmp_path, web_path)
    assert read_packet(path, "rollback") == {
        "activation_id": "rollback",
        "graph_revision": 31,
        "actor_profile_revision": 17,
        "actor": json.loads(_PACKET_ACTOR),
        "prompt": _PACKET_PROMPT,
    }
    assert read_packet(path, "from-new")["prompt"] == _PACKET_PROMPT


_TELEMETRY_CUTOVER = "migration_0063_coordination_telemetry"
_PREVIOUS_CURSOR = """
    INSERT INTO prime_duty_cursor (activation_id, watch_id, event_seq, projection, idle_through)
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT (activation_id) DO UPDATE SET
        event_seq = excluded.event_seq, projection = excluded.projection, idle_through = excluded.idle_through
"""
_PREVIOUS_SPAN = "INSERT INTO prime_duty_span VALUES (?, ?, ?, ?, ?, ?, ?)"
_PREVIOUS_DECISION = "INSERT INTO prime_decision_span VALUES (?, ?, ?, ?, ?, ?, ?, ?)"


@pytest.mark.parametrize("upgraded", [False, True], ids=["fresh", "upgraded"])
def test_coordination_telemetry_cutover(tmp_path, monkeypatch, upgraded):
    path = tmp_path / "dispatch.sqlite3"
    web_path = tmp_path / "state.sqlite3"
    previous = tuple(entry for entry in _watch_queries._MIGRATIONS if entry[0] < _TELEMETRY_CUTOVER)
    cursor = ("a", "job", 7, '{"activation":"a","sequence":5,"phase":"settled_idle","phase_at":20}', 40)
    span = ("job", "a", "streaming", 10, 20, "", 3.5)
    decision = ("job", "leading_handoff", "repair", "outstanding", "Finish the repair", 20, 20, 35)

    def time(at):
        return datetime.fromtimestamp(at, UTC)

    with monkeypatch.context() as m:
        if upgraded:
            m.setattr(_watch_queries, "_MIGRATIONS", previous)
        migrate_databases(tmp_path, web_path)

    web = Store(web_path, migrate=False)
    with closing(sqlite3.connect(path)) as old, closing(web.db):
        # The old connection stays open across migration, and both generations can write afterwards.
        old.execute("PRAGMA recursive_triggers = ON")
        with old:
            old.execute(_PREVIOUS_CURSOR, cursor)
            old.execute(_PREVIOUS_SPAN, span)
            old.execute(_PREVIOUS_DECISION, decision)
        report = duty_records.read(path, web, "job", time(0), time(40))
        assert report["rollup"]["settled_idle_s"] == 20
        assert report["last_evidenced_decision"]["age_s"] == 15
        if upgraded:
            _interrupt_dispatch_migration(tmp_path, web_path, monkeypatch)
            assert not old.execute("SELECT 1 FROM sqlite_schema WHERE name GLOB 'coordination_*'").fetchone()
            assert not old.execute("SELECT 1 FROM anosqlc_migration WHERE name = ?", (_TELEMETRY_CUTOVER,)).fetchone()
            assert old.execute("SELECT * FROM prime_duty_cursor").fetchone() == cursor
            with pytest.raises(
                RuntimeError, match="dispatch schema is not prepared: it lacks coordination_duty_cursor"
            ):
                DispatchStore(path, migrate=False)
            migrate_databases(tmp_path, web_path)
            assert duty_records.read(path, web, "job", time(0), time(40)) == report

        current = DispatchStore(path, migrate=False).watches
        q = current.q
        with closing(current.db):
            assert tuple(current.db.execute("SELECT * FROM coordination_duty_cursor").fetchone()) == cursor
            # New observation coalesces into the old span across the cutover, retaining its age.
            duty_records.observe_decision(
                current,
                "job",
                source=decision[1],
                scope=decision[2],
                kind=decision[3],
                label=decision[4],
                now=time(45),
                max_gap_s=30,
            )
            assert old.execute("SELECT * FROM prime_decision_span").fetchall() == [(*decision[:-1], 45)]

            waiting = Event()

            def write_current():
                writer = DispatchStore(path, migrate=False).watches
                with closing(writer.db):
                    writer.db.set_trace_callback(lambda sql: waiting.set() if sql == "BEGIN IMMEDIATE" else None)
                    with writer.q.transaction(mode="IMMEDIATE") as tx:
                        tx.insert_coordination_duty_span(
                            watch_id="job",
                            activation_id="b",
                            kind="streaming",
                            started=30,
                            ended=34,
                            label="",
                            reported_s=None,
                        )
                        tx.save_coordination_duty_cursor(
                            activation_id="b",
                            watch_id="job",
                            event_seq=13,
                            projection="{}",
                            idle_through=None,
                        )

            with ThreadPoolExecutor(max_workers=1) as pool:
                with old:
                    old.execute(_PREVIOUS_CURSOR, (*cursor[:-1], 50))
                    old.execute(_PREVIOUS_SPAN, span)  # Equal payloads are legitimate separate appends.
                    writer = pool.submit(write_current)
                    assert waiting.wait(timeout=5)
                    assert q.coordination_duty_cursor(activation_id="a").idle_through == 40
                writer.result(timeout=10)

            assert q.coordination_duty_cursor(activation_id="a").idle_through == 50
            assert old.execute("SELECT event_seq FROM prime_duty_cursor WHERE activation_id = 'b'").fetchone() == (13,)
            with pytest.raises(RuntimeError, match="abort projection"), current.db:
                q.save_coordination_duty_cursor(
                    activation_id="a",
                    watch_id="job",
                    event_seq=9,
                    projection="{}",
                    idle_through=None,
                )
                q.insert_coordination_duty_span(
                    watch_id="job",
                    activation_id="a",
                    kind="streaming",
                    started=50,
                    ended=51,
                    label="",
                    reported_s=None,
                )
                raise RuntimeError("abort projection")
            assert old.execute("SELECT count(*) FROM prime_duty_span").fetchone() == (3,)
            assert q.coordination_duty_cursor(activation_id="a").event_seq == 7
            with current.db:
                q.save_coordination_duty_cursor(
                    activation_id="a", watch_id="job", event_seq=9, projection=cursor[3], idle_through=None,
                )
            assert old.execute("SELECT * FROM prime_duty_cursor WHERE activation_id = 'a'").fetchone() == (
                "a", "job", 9, cursor[3], None,
            )

    # Roll the daemon back on disk, keeping both the old schema gate and its migrator usable.
    with closing(sqlite3.connect(path)) as rollback, rollback:
        prepare(rollback, dict(previous)["migration_0030_prime_duty"], migrate=False, store="dispatch")
        with monkeypatch.context() as m:
            m.setattr(_watch_queries, "_MIGRATIONS", previous)
            assert _watch_queries.Queries(rollback).migrate() == []
        rollback.execute(_PREVIOUS_CURSOR, ("b", "job", 14, "{}", 60))
        rollback.execute("UPDATE prime_decision_span SET observed = 55")

    migrate_databases(tmp_path, web_path)
    reopened = DispatchStore(path, migrate=False).watches
    with closing(reopened.db):
        assert reopened.q.coordination_duty_cursor(activation_id="b").event_seq == 14
        assert reopened.q.latest_coordination_decision(watch_id="job", source=decision[1]).observed == 55
        for table in ("prime_duty_span", "coordination_duty_span"):
            assert [tuple(row) for row in reopened.db.execute(f"SELECT * FROM {table} ORDER BY rowid")] == [
                span,
                span,
                ("job", "b", "streaming", 30, 34, "", None),
            ]


@pytest.mark.parametrize("legacy", [False, True], ids=["fresh", "upgraded"])
def test_dispatch_bookkeeping_cutover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, legacy: bool) -> None:
    web_path = tmp_path / "web.sqlite3"
    dispatch_path = tmp_path / "dispatch.sqlite3"
    if legacy:
        # Apply the real historical migrations, stopping at the previous release.
        with monkeypatch.context() as m:
            m.setattr(
                _watch_queries,
                "_MIGRATIONS",
                [entry for entry in _watch_queries._MIGRATIONS if entry[0] < _DISPATCH_CUTOVER],
            )
            migrate_databases(tmp_path, web_path)
        _seed_dispatch(dispatch_path, "supervisor")
        with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks ") as error:
            DispatchStore(dispatch_path, migrate=False)
        # This fixture predates both the bookkeeping cutover and the trace schema.
        # Check membership, not the order in which missing schema items are reported.
        missing_items = str(error.value).split("it lacks ", 1)[1].split(";", 1)[0]
        assert "dispatch_head" in missing_items.removesuffix(" and more").split(", ")

        _interrupt_dispatch_migration(tmp_path, web_path, monkeypatch)
        with closing(sqlite3.connect(dispatch_path)) as db:
            assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name = 'dispatch_head'").fetchone()
            assert not db.execute("SELECT 1 FROM anosqlc_migration WHERE name = ?", (_DISPATCH_CUTOVER,)).fetchone()
            for suffix, values in _DISPATCH_ROWS.items():
                assert db.execute(f"SELECT * FROM supervisor_{suffix}").fetchall() == [values]

    migrate_databases(tmp_path, web_path)
    if not legacy:
        _seed_dispatch(dispatch_path, "dispatch")

    dispatch = DispatchStore(dispatch_path, migrate=False)
    job = {"watch_id": "watch-a"}
    receipt = dict(**job, pr=42, head_sha="head-a")
    with closing(dispatch.db) as db, db:
        q = dispatch.watches.q
        for suffix, values in _DISPATCH_ROWS.items():
            for prefix in ("dispatch", "supervisor"):
                expected = values + (None,) if (prefix, suffix) == ("dispatch", "task") else values
                assert [tuple(row) for row in db.execute(f"SELECT * FROM {prefix}_{suffix}")] == [expected]
        assert q.dispatch_head(activation_id="head-activation").session_root == "root"
        assert [row.watch_id for row in q.watches_needing_recovery()] == ["watch-a"]
        q.finish_dispatch_head(activation_id="head-activation", state="finished", detail="done", finished_at=_STAMP)
        assert not q.watches_needing_recovery().fetchone()
        assert q.dispatch_task(**job, task=7).allow_new_tests
        assert q.open_task_slices(**job).fetchone().row_label == "//pkg:test"
        assert q.undelivered_dispatch_events(**job).fetchone().seq == 9
        assert q.dispatch_ci_rerun(**receipt).run_ids == "[99]"
        reservation = dict(run_ids="[100]", reason="retry", created_at=_STAMP)
        assert q.reserve_dispatch_ci_rerun(**receipt, **reservation) == 0
        assert q.reserve_dispatch_ci_rerun(**(receipt | {"head_sha": "head-b"}), **reservation) == 1
        snapshot = '{"plan_items": [], "more_plan_items": false}'
        task = dict(
            **job, task=8, title="next", brief="", base="trunk", created_at=_STAMP, pr=None,
            plan_root_id=None, plan_assignment_json=snapshot,
        )
        q.insert_dispatch_task(**task)
        q.insert_dispatch_task(**(task | {"task": 9}))  # empty incident identities are not constrained
        db.execute("UPDATE supervisor_task SET pr = 43 WHERE watch_id = 'watch-a' AND task = 8")
        assert q.dispatch_task(**job, task=8).pr == 43
        assert q.dispatch_task(**job, task=8).plan_assignment_json == snapshot
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed"):
            q.mark_task_incident(**job, task=8, identity="incident")
        q.close_dispatch_task(**job, task=7, state="closed", detail="closed", closed_at=_STAMP)
        q.mark_task_incident(**job, task=8, identity="incident")  # closed tasks release the identity
        db.execute("DELETE FROM dispatch_task WHERE watch_id = 'watch-a' AND task = 7")
        for prefix in ("dispatch", "supervisor"):
            assert not db.execute(f"SELECT 1 FROM {prefix}_task_test_policy").fetchone()
        # An older writer can upsert an existing row, not just insert a new receipt.
        db.execute(
            "INSERT INTO supervisor_pull VALUES ('watch-a', 42, 'updated') "
            "ON CONFLICT (watch_id, pr) DO UPDATE SET signature = excluded.signature"
        )
        assert db.execute("SELECT signature FROM dispatch_pull").fetchone()[0] == "updated"
        q.allow_dispatch_task_tests(**job, task=9)
        db.execute("DELETE FROM supervisor_task WHERE watch_id = 'watch-a' AND task = 9")
        assert q.dispatch_task(**job, task=9) is None
        for prefix in ("dispatch", "supervisor"):
            assert not db.execute(f"SELECT 1 FROM {prefix}_task_test_policy").fetchone()
        assert not db.execute("PRAGMA foreign_key_check").fetchone()
        assert (
            db.execute(
                "SELECT tbl_name FROM sqlite_schema WHERE name = 'dispatch_task_slice_by_watch_base'"
            ).fetchone()[0]
            == "dispatch_task_slice"
        )
        q.deliver_dispatch_events(**job, seq=9, at=_STAMP)

    migrate_databases(tmp_path, web_path)
    reopened = DispatchStore(dispatch_path, migrate=False)
    with closing(reopened.db):
        q = reopened.watches.q
        assert q.dispatch_task(**job, task=7) is None  # reopen preserves the committed deletion
        assert not q.watches_needing_recovery().fetchone()
        assert q.open_task_for_incident(**job, identity="incident").task == 8
        assert q.undelivered_dispatch_events(**job).fetchone() is None
        assert q.dispatch_ci_rerun(**receipt).run_ids == "[99]"
        assert q.dispatch_ci_rerun(**(receipt | {"head_sha": "head-b"})).run_ids == "[100]"


_REVIEW_JOURNAL_CUTOVER = "migration_0057_review_journal"
_TRACE_READY = "migration_0058_decision_trace_runs"
_JOURNAL_SCOPE = dict(watch_id="watch-a", pr=42, head_sha="head-a", base_ref="trunk")
_PIN = '{ "manifest_id" : "review-v1", "param_values" : {"model":"old"}, "change":{"patch":"pinned"} }'
_PUBLICATION = f'{{"verdict":"approve","review_id":72,"published_at":"{_STAMP}"}}'
_INSERT_OLD_RUN = """INSERT OR IGNORE INTO workflow_run (
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, flow_key, supersession_group
) VALUES (:id, :watch_id, :pr, :head_sha, :base_ref, :base_sha, :manifest_id, :event_json, :flow_key, :supersession_group)"""
_INSERT_OLD_EFFECT = "INSERT OR IGNORE INTO workflow_effect VALUES (:run_id, :future_key, :request_hash, :expires_at)"


def _journal_rows(db: sqlite3.Connection, prefix: str) -> dict:
    return {
        name: [tuple(row) for row in db.execute(f"SELECT rowid, * FROM {prefix}_{name} ORDER BY rowid")]
        for name in ("run", "future", "effect")
    }


def _dispatch_feed(q):
    return q.feed_dispatch_events(
        job_id="watch-a",
        jobs=None,
        kind=None,
        node=None,
        since=None,
        limit=20,
        include_noop=1,
        **FEED_SOURCE_ALIASES,
    ).fetchall()


def _seed_trace_ready_feed(db, q):
    observation = '{"input":"retained"}'
    with db:
        q.insert_decision_definition(chart="review_turn", digest="pin", definition_json="{}")
        q.intern_decision_payload(digest="input", observation_json=observation)
        payload = q.decision_payload_id(digest="input", observation_json=observation).id
        q.insert_decision_trace(
            watch_id="watch-a",
            entity_key="pr:42",
            revision="head-a",
            chart="review_turn",
            digest="pin",
            phase="settled",
            path='["ready"]',
            exit_kind="active",
            effect="",
            observed_at=_STAMP,
            observation_json=None,
            payload_id=payload,
            latest_sweep="sweep-a",
        )
        trace = q.latest_decision_trace(watch_id="watch-a", entity_key="pr:42", chart="review_turn", phase="settled")
        q.insert_watch_sweep_event(
            watch_id="watch-a",
            at=_STAMP,
            reason="fixture",
            error=None,
            noop=0,
            triggers='["fixture"]',
            first_trace=trace.id,
            last_trace=trace.id,
            sweep_token="sweep-a",
        )
        q.record_dispatch_decision_cause(
            watch_id="watch-a",
            entity_key="pr:42",
            revision="head-a",
            activation_id="linked",
            at=_STAMP,
        )
    return trace.id, observation


def _replay_cutover_document(db):
    runner = WorkflowHostEffects(
        db,
        HostAccess(WORKFLOW_HOST_GRANTS, lambda _: False, storm_id="watch-a"),
        "held",
        datetime.fromisoformat(_STAMP),
        lambda: None,
    )
    plan = {
        "actors": {"actor": {}},
        "host_effects": {
            "put": {
                "effect": "docs_put",
                "args": {"collection": "records", "documents": [{"doc_id": "a", "doc": {"ok": True}}]},
            }
        },
    }
    settled = {}
    runner.advance(plan, settled, actor_keys={"actor"})
    return settled["put"]


@pytest.mark.parametrize("starting_schema", ["fresh", "pre-bridge", "trace-ready"])
def test_review_journal_cutover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, starting_schema: str) -> None:
    legacy = starting_schema == "pre-bridge"
    trace_ready = starting_schema == "trace-ready"
    web_path = tmp_path / "web.sqlite3"
    dispatch_path = tmp_path / "dispatch.sqlite3"
    with monkeypatch.context() as m:
        cutoff = {"pre-bridge": _REVIEW_JOURNAL_CUTOVER, "trace-ready": "migration_0059"}.get(starting_schema)
        if cutoff:
            m.setattr(
                _watch_queries, "_MIGRATIONS", [entry for entry in _watch_queries._MIGRATIONS if entry[0] < cutoff],
            )
        migrate_databases(tmp_path, web_path)

    # A legacy connection stays open through preparation and resumes writing afterward.
    with closing(sqlite3.connect(dispatch_path)) as old:
        old.row_factory = sqlite3.Row
        old.execute("PRAGMA recursive_triggers = ON")
        old_q = _watch_queries.Queries(old)
        with old:
            old.executemany(
                "INSERT INTO workflow_run (rowid, id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, "
                "event_json, state, result_json, flow_key, supersession_group, next_replay_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (rowid, run_id, *_JOURNAL_SCOPE.values(), "base-a", "review-v1", _PIN, state, result, key, group, clock)
                    for rowid, run_id, state, result, key, group, clock in (
                        (4, "z-older", "posted", '{"review_id":71,"verdict":"request_changes"}', None, None, None),
                        (18, "a-posted", "posted", _PUBLICATION, None, None, None),
                        (25, "held", "held", None, "review", "review-group", _STAMP),
                        (41, None, "stale", None, "review", "review-group", None),
                    )
                ],
            )
            for attempt, activation in enumerate(("linked", "ordinary", "old-actor"), start=1):
                old_q.insert_case(
                    **_JOURNAL_SCOPE, activation_id=activation, base_sha="base-a", attempt=attempt,
                    slot="review", started_at=_STAMP, patch_base_sha=None,
                )
            old.execute("INSERT INTO workflow_future(rowid, run_id, future_key, request_hash, activation_id) "
                        "VALUES (17, 'held', 'actor', 'actor-hash', 'linked')")
            old.execute("INSERT INTO workflow_effect(rowid, run_id, future_key, request_hash, expires_at) "
                        "VALUES (32, 'held', 'actor', 'actor-hash', ?)", (_STAMP,))
            old_q.record_pr_feed_fact(watch_id="watch-a", at=_STAMP, pr=42, source="review_result",
                                      detail=_PUBLICATION, dedupe_key="a-posted", session_id=None)
        before = _journal_rows(old, "workflow")
        # The pre-cutover schema can read the publication view. The current full
        # feed also joins trace tables introduced after the journal cutover.
        publications = [
            tuple(row)
            for row in old.execute(
                "SELECT id, pr, detail FROM pr_dispatch_feed WHERE job_id = 'watch-a' AND source = 'review_result'"
            )
        ]
        assert len(publications) == 1

        if legacy:
            # Capture the durable dispatch fields without the trace joins the new feed needs.
            dispatches = [
                tuple(row)
                for row in old.execute(
                    """SELECT 'review-start:' || activation_id AS id, strftime('%Y-%m-%dT%H:%M:%fZ', started_at) AS at,
                              watch_id, pr, activation_id, head_sha, base_ref
                       FROM watch_case WHERE watch_id = 'watch-a' ORDER BY at DESC, id DESC"""
                )
            ]
            assert len(dispatches) == 3
            with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks ") as error:
                DispatchStore(dispatch_path, migrate=False)
            assert "review_run" in str(error.value)
            assert "dispatch_decision_cause" in str(error.value)
            _interrupt_dispatch_migration(tmp_path, web_path, monkeypatch)
            assert not old.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'review_bridge_%' "
                                   "OR name IN ('review_run', 'review_future', 'review_effect')").fetchall()
            assert not old.execute("SELECT 1 FROM anosqlc_migration WHERE name = ?", (_REVIEW_JOURNAL_CUTOVER,)).fetchone()
            assert _journal_rows(old, "workflow") == before
        else:
            if trace_ready:
                assert old.execute("SELECT MAX(name) FROM anosqlc_migration").fetchone()[0] == _TRACE_READY
                assert not old.execute("SELECT 1 FROM sqlite_schema WHERE name = 'workflow_host_effect'").fetchone()
                trace_id, observation = _seed_trace_ready_feed(old, old_q)
                initial_traces = old_q.replay_decision_observations(since=_STAMP).fetchall()
                assert [(row.id, row.observation_json) for row in initial_traces] == [(trace_id, observation)]
                assert _journal_rows(old, "review") == before
                assert old_q.review_run_by_id(id="held").state == "held"
            initial_feed = _dispatch_feed(old_q)
            if trace_ready:
                linked = next(row for row in initial_feed if row.session_id == "linked")
                assert json.loads(linked.detail)["decision"] == trace_id
                assert json.loads(linked.detail)["triggers"] == ["fixture"]

        migrate_databases(tmp_path, web_path)
        dispatch = DispatchStore(dispatch_path, migrate=False)
        with closing(dispatch.db) as db:
            db.execute("PRAGMA recursive_triggers = ON")
            q = dispatch.watches.q
            assert _journal_rows(db, "review") == before
            feed = _dispatch_feed(q)
            assert [(row.id, row.pr, row.detail) for row in feed if row.source == "review_result"] == publications
            if legacy:
                dispatches_after = []
                for row in feed:
                    if row.source == "review_dispatch":
                        detail = json.loads(row.detail)
                        dispatches_after.append(
                            (row.id, row.at, row.job_id, row.pr, row.session_id, detail["revision"], detail["base"])
                        )
                assert dispatches_after == dispatches
            else:
                assert feed == initial_feed
            assert q.last_posted_review_run(watch_id="watch-a", pr=42).id == "a-posted"
            assert {r.review_id: (r.id, r.published_at) for r in q.scoreboard_reviews(watch_id="watch-a")} == {
                71: ("z-older", None), 72: ("a-posted", _STAMP),
            }
            held = q.review_run_by_id(id="held")
            assert (held.manifest_id, held.event_json, held.rule_key, held.result_json) == ("review-v1", _PIN, "review", None)
            assert q.review_run_replay_clock(watch_id="watch-a").next_at == _STAMP
            assert q.workflow_futures(run_id="held").fetchone().activation_id == "linked"
            assert [r.activation_id for r in q.ordinary_review_cases(watch_id="watch-a", pr=42, head_sha="head-a")] == [
                "ordinary", "old-actor",
            ]

            if trace_ready:
                assert q.replay_decision_observations(since=_STAMP).fetchall() == initial_traces
                receipt = _replay_cutover_document(db)
                assert receipt["status"] == "ok" and receipt["documents"][0]["changed"]
                persisted = q.host_effect_receipt(run_id="held", future_key="put")
                assert persisted.status == "settled" and json.loads(persisted.receipt_json) == receipt

            run = dict(**_JOURNAL_SCOPE, base_sha="base-a", manifest_id="review-v2", event_json="{}",
                       supersession_group="review-group")
            old_run = dict(run, id="later", flow_key="review")
            reservation = dict(run_id="held", future_key="actor", request_hash="actor-hash", expires_at=_STAMP)
            legacy_effect = reservation | {"run_id": "later"}
            with old:
                assert old.execute(_INSERT_OLD_RUN, old_run).rowcount == 0  # The held run still owns the snapshot.
                assert old.execute("UPDATE workflow_run SET state = 'stale' WHERE id = 'held'").rowcount == 1
                assert old.execute(_INSERT_OLD_RUN, old_run).rowcount == 1
                assert old.execute(_INSERT_OLD_EFFECT, reservation).rowcount == 0
                assert old.execute(_INSERT_OLD_EFFECT, legacy_effect).rowcount == 1
                old.execute("INSERT INTO workflow_future VALUES ('later', 'actor', 'actor-hash', 'old-actor')")
                assert q.review_run_by_id(id="later") is None
            later = q.matching_review_runs(**_JOURNAL_SCOPE).fetchone()
            assert (later.id, later.rule_key) == ("later", "review")
            assert q.review_run_replay_clock(watch_id="watch-a").next_at == ""
            assert q.review_run_future(activation_id="old-actor").run_id == "later"
            assert q.review_run_effect(run_id="later", future_key="actor").request_hash == "actor-hash"
            assert q.insert_review_run(**run, id="duplicate", rule_key="review") == 0
            assert q.insert_review_run_effect(**(legacy_effect | {"request_hash": "wrong"})) == 0

            new_effect = reservation | {"run_id": "current", "future_key": "report"}
            with db:
                assert q.insert_review_run(**run, id="current", rule_key="other") == 1
                assert q.insert_review_run_effect(**new_effect) == 1
                q.insert_review_run_future(run_id="current", future_key="report", request_hash="actor-hash",
                                           activation_id="ordinary")
                assert q.schedule_review_run_replay(id="current", next_replay_at=_STAMP) == 1
                assert q.finish_review_run(id="later", state="posted", result_json=_PUBLICATION) == 1
                assert old.execute("SELECT state FROM workflow_run WHERE id = 'later'").fetchone()[0] == "running"
            assert old.execute(_INSERT_OLD_RUN, dict(run, id="current", flow_key="other")).rowcount == 0
            assert old.execute(_INSERT_OLD_EFFECT, new_effect).rowcount == 0
            old.rollback()
            with pytest.raises(sqlite3.IntegrityError), db:
                q.finish_review_run(id="current", state="failed", result_json=None)
                q.insert_review_run_future(run_id="held", future_key="duplicate", request_hash="wrong",
                                           activation_id="ordinary")
            assert tuple(old.execute("SELECT state, next_replay_at FROM workflow_run WHERE id = 'current'").fetchone()) == (
                "running", _STAMP,
            )
            assert _journal_rows(db, "review") == _journal_rows(old, "workflow")
            assert _dispatch_feed(q) == feed  # Bridge writes cannot emit duplicate publication facts.

    migrate_databases(tmp_path, web_path)
    with closing(DispatchStore(dispatch_path, migrate=False).db) as db:
        q = _watch_queries.Queries(db)
        assert q.last_posted_review_run(watch_id="watch-a", pr=42).id == "later"
        assert q.review_run_future(activation_id="ordinary").run_id == "current"
        assert q.review_run_effect(run_id="current", future_key="report").expires_at == _STAMP
        assert _journal_rows(db, "review") == _journal_rows(db, "workflow")
        assert _dispatch_feed(q) == feed
        if trace_ready:
            # Reopen after the legacy writer superseded the run. Only replay is
            # allowed now; no host write can run again on this terminal run.
            assert q.review_run_by_id(id="held").state == "stale"
            assert _replay_cutover_document(db) == receipt


_HOST_RECEIPT_CUTOVER = "migration_0064_host_effect_receipts"
_INSERT_OLD_HOST_RECEIPT = "INSERT INTO workflow_host_effect VALUES (?, ?, ?, ?, ?, ?, ?)"
_SELECT_OLD_HOST_RECEIPTS = "SELECT * FROM workflow_host_effect ORDER BY future_key"
_SETTLE_OLD_HOST_RECEIPT = """UPDATE workflow_host_effect SET status = 'settled', receipt_json = ?, settled_at = ?
WHERE run_id = 'host-run' AND future_key = 'new-embed' AND status = 'pending'"""
_PRUNE_OLD_EMBEDDINGS = """DELETE FROM embedding_cache WHERE (embedding_space, text_sha256) IN (
    SELECT embedding_space, text_sha256 FROM embedding_cache
    WHERE (embedding_space, text_sha256) NOT IN (
        SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(:protected_json)
    )
    AND (embedding_space, text_sha256) NOT IN (SELECT embedding_space, text_sha256 FROM workflow_embedding_ref)
    ORDER BY last_used_at, embedding_space, text_sha256
    LIMIT max(0, (SELECT count(*) FROM embedding_cache) - :max_entries)
)"""


def test_host_effect_receipt_cutover_survives_interruption_and_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "dispatch.sqlite3"
    web_path = tmp_path / "web.sqlite3"
    previous = tuple(entry for entry in _watch_queries._MIGRATIONS if entry[0] < _HOST_RECEIPT_CUTOVER)
    document = '{ "status":"ok", "document":{"name":"Résumé", "z":1, "a":2} }\n'
    pinned, old_pin, new_pin, first_drop, second_drop = [digit * 64 for digit in "12345"]

    def embed_receipt(key):
        return json.dumps({"status": "ok", "embedding_space": "fixture", "text_hashes": [key]})

    with monkeypatch.context() as m:
        m.setattr(_watch_queries, "_MIGRATIONS", previous)
        migrate_databases(tmp_path, web_path)
        old = DispatchStore(path).db

    with closing(old):
        old.execute("PRAGMA recursive_triggers = ON")
        q = _watch_queries.Queries(old)
        with old:
            assert (
                q.insert_review_run(
                    **_JOURNAL_SCOPE,
                    id="host-run",
                    base_sha="base-a",
                    manifest_id="review-v1",
                    event_json=_PIN,
                    rule_key="rule",
                    supersession_group=None,
                )
                == 1
            )
            old.executemany(
                _INSERT_OLD_HOST_RECEIPT,
                [
                    ("host-run", "doc", "docs_get", "doc-hash", "settled", document, _STAMP),
                    ("host-run", "embed", "embed", "embed-hash", "settled", embed_receipt(pinned), _STAMP),
                ],
            )
            for key in (pinned, old_pin, new_pin, first_drop, second_drop):
                q.insert_embedding(
                    embedding_space="fixture", text_sha256=key, dim=1, vector_blob=b"\x00\x00\x80\x3f", now=_STAMP
                )
        original = old.execute(_SELECT_OLD_HOST_RECEIPTS).fetchall()
        _interrupt_dispatch_migration(tmp_path, web_path, monkeypatch)
        assert not old.execute("SELECT 1 FROM sqlite_schema WHERE name LIKE 'host_effect_%'").fetchone()
        assert not old.execute("SELECT 1 FROM anosqlc_migration WHERE name = ?", (_HOST_RECEIPT_CUTOVER,)).fetchone()
        assert old.execute(_SELECT_OLD_HOST_RECEIPTS).fetchall() == original
        with pytest.raises(RuntimeError, match="dispatch schema is not prepared: it lacks host_effect_receipt"):
            DispatchStore(path, migrate=False)

        migrate_databases(tmp_path, web_path)
        with closing(DispatchStore(path, migrate=False).db) as db:
            db.execute("PRAGMA recursive_triggers = ON")
            q = _watch_queries.Queries(db)
            assert db.execute("SELECT * FROM host_effect_receipt ORDER BY future_key").fetchall() == original
            assert q.review_run_by_id(id="host-run").event_json == _PIN
            doc = q.host_effect_receipt(run_id="host-run", future_key="doc")
            assert (doc.effect_name, doc.request_hash, doc.receipt_json) == ("docs_get", "doc-hash", document)
            assert [(r.future_key, r.request_hash) for r in q.host_effect_fingerprints(run_id="host-run")] == [
                ("doc", "doc-hash"),
                ("embed", "embed-hash"),
            ]

            from_old = ("host-run", "old-embed", "embed", "old-hash", "pending", None, None)
            with old:
                old.execute(_INSERT_OLD_HOST_RECEIPT, from_old)
            old_key = {"run_id": "host-run", "future_key": "old-embed"}
            assert q.host_effect_receipt(**old_key).status == "pending"
            with db:
                assert q.settle_host_effect_receipt(**old_key, receipt_json=embed_receipt(old_pin), now=_STAMP) == 1
                assert q.settle_host_effect_receipt(**old_key, receipt_json="{}", now=_STAMP) == 0
                q.insert_host_effect_receipt(
                    run_id="host-run",
                    future_key="new-embed",
                    effect_name="embed",
                    request_hash="new-hash",
                    receipt_json=None,
                    settled_at=None,
                )
            with pytest.raises(sqlite3.IntegrityError), old:
                old.execute(_INSERT_OLD_HOST_RECEIPT, from_old)  # Direct duplicates still fail.
            assert [tuple(row)[4:] for row in old.execute(_SELECT_OLD_HOST_RECEIPTS).fetchall()[-2:]] == [
                ("pending", None, None),
                ("settled", embed_receipt(old_pin), _STAMP),
            ]

    # Run only the previous migration set on rollback, then use its SQL on a reopened connection.
    with monkeypatch.context() as m:
        m.setattr(_watch_queries, "_MIGRATIONS", previous)
        with closing(DispatchStore(path).db) as old:
            with old:
                assert old.execute(_SETTLE_OLD_HOST_RECEIPT, (embed_receipt(new_pin), _STAMP)).rowcount == 1
                assert old.execute(_PRUNE_OLD_EMBEDDINGS, {"max_entries": 4, "protected_json": "[]"}).rowcount == 1
            assert [r[0] for r in old.execute("SELECT text_sha256 FROM embedding_cache ORDER BY text_sha256")] == [
                pinned,
                old_pin,
                new_pin,
                second_drop,
            ]

    migrate_databases(tmp_path, web_path)
    with closing(DispatchStore(path, migrate=False).db) as db:
        q = _watch_queries.Queries(db)
        row = q.host_effect_receipt(run_id="host-run", future_key="new-embed")
        assert (row.status, row.request_hash, row.receipt_json) == ("settled", "new-hash", embed_receipt(new_pin))
        with db:
            q.finish_review_run(id="host-run", state="stale", result_json=None)
            assert q.count_prunable_embeddings(max_entries=0).total == 1
            assert q.prune_embeddings(max_entries=0, protected_json="[]") == 1
            assert {r[0] for r in db.execute("SELECT text_sha256 FROM embedding_cache")} == {pinned, old_pin, new_pin}
            assert db.execute("DELETE FROM review_run WHERE id = 'host-run'").rowcount == 1
            assert not q.host_effect_fingerprints(run_id="host-run").fetchall()
            assert not db.execute(_SELECT_OLD_HOST_RECEIPTS).fetchall()
            assert q.count_prunable_embeddings(max_entries=0).total == 3
            assert q.prune_embeddings(max_entries=0, protected_json="[]") == 3


def test_job_command_queue_cutover(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    web_path = tmp_path / "web.sqlite3"
    cutover = "migration_0012_job_command_queue"
    with monkeypatch.context() as m:
        m.setattr(
            _watch_web_queries,
            "_MIGRATIONS",
            [entry for entry in _watch_web_queries._MIGRATIONS if entry[0] < cutover],
        )
        migrate_databases(tmp_path, web_path)

    # Keep the previous release's connection open through the cutover. Its SQL and
    # UPDATE row counts must still work when rollback sends it back to this queue.
    insert = """INSERT INTO supervisor_command
        (id, job_id, activation_id, action, payload, payload_hash)
        VALUES (?, 'watch-a', 'activation', ?, '{}', 'legacy-hash')"""
    claim = "UPDATE supervisor_command SET taken_at = CURRENT_TIMESTAMP WHERE id = ? AND taken_at IS NULL"
    reserve = "INSERT INTO supervisor_assignment_reservation (command_id) VALUES (?)"
    with closing(sqlite3.connect(web_path)) as previous:
        previous.execute("PRAGMA foreign_keys=ON")
        previous.execute("PRAGMA recursive_triggers=ON")
        with previous:
            previous.executemany(insert, [("already-taken", "spawn_task"), ("z-first", "spawn_supervisor")])
            assert previous.execute(claim, ("already-taken",)).rowcount == 1
            previous.execute(reserve, ("already-taken",))
        with pytest.raises(RuntimeError, match="web schema is not prepared: it lacks job_command"):
            Store(web_path, migrate=False)

        migrate_databases(tmp_path, web_path)
        web = Store(web_path, migrate=False)
        job = {"job_id": "watch-a"}
        with closing(web.db) as db:
            db.execute("PRAGMA recursive_triggers=ON")
            q = web.wq
            assert q.job_command(id="already-taken").payload_hash == "legacy-hash"
            assert q.has_claimed_job_command(**job)
            assert {row.id for row in q.job_assignment_reservations(**job)} == {"already-taken", "z-first"}

            with db:
                q.settle_job_command(id="already-taken")
                q.insert_job_command(
                    **job,
                    id="b-second",
                    activation_id="activation",
                    action="spawn_task",
                    payload="{}",
                    payload_hash="new-hash",
                )
            assert previous.execute("SELECT * FROM supervisor_assignment_reservation").fetchall() == []
            assert previous.execute("SELECT payload_hash FROM supervisor_command WHERE id = 'b-second'").fetchone() == (
                "new-hash",
            )

            with previous:
                previous.execute(insert, ("a-third", "grade_turn"))
            assert [row.id for row in q.pending_job_commands(**job)] == ["z-first", "b-second", "a-third"]
            with previous:
                assert previous.execute(claim, ("z-first",)).rowcount == 1
                previous.execute(reserve, ("z-first",))
            assert {row.id for row in q.job_assignment_reservations(**job)} == {"z-first", "b-second"}

            # Recovery drops interrupted claims without re-running a command that was taken.
            # Both new claims are visible to the previous release, but only the assignment counts.
            assert [row["id"] for row in web.take_job_commands(**job)] == ["b-second", "a-third"]
            with previous:
                assert previous.execute(claim, ("b-second",)).rowcount == 0
                previous.execute("DELETE FROM supervisor_assignment_reservation WHERE command_id = 'b-second'")
            assert not q.job_assignment_reservations(**job).fetchall()
            assert q.has_claimed_job_command(**job)
            assert not db.execute("PRAGMA foreign_key_check").fetchall()

        migrate_databases(tmp_path, web_path)
        with closing(Store(web_path, migrate=False).db) as db:
            assert [row[0] for row in db.execute("SELECT id FROM job_command ORDER BY rowid")] == [
                row[0] for row in previous.execute("SELECT id FROM supervisor_command ORDER BY rowid")
            ]
            assert db.execute("SELECT command_id FROM job_command_claim").fetchone()[0] == "a-third"


def test_managed_services_open_a_newer_schema(tmp_path: Path) -> None:
    instance_root = tmp_path / "instance"
    web_state = tmp_path / "web.sqlite3"
    migrate_databases(instance_root, web_state)
    for path, table in ((web_state, "job"), (instance_root / "dispatch.sqlite3", "watch")):
        db = sqlite3.connect(path)
        db.execute(f"ALTER TABLE {table} ADD COLUMN from_a_newer_release TEXT")
        db.execute("PRAGMA user_version=99")
        db.commit()
        db.close()
    # Both schemas are reconciled, not versioned: a newer one only adds, and an older reader opens it.
    Store(web_state, migrate=False).db.close()
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        dispatch.watches.ensure("watch-a")
        assert dispatch.watches.q.watch_row(watch_id="watch-a") is not None
    finally:
        dispatch.db.close()
    migrate_databases(instance_root, web_state)


def test_worktree_gc_indexes_on_existing_database_preserve_retention(tmp_path: Path) -> None:
    worktree_modes = '["implementer"]'
    web_state = tmp_path / "state.sqlite3"
    web = Store(web_state)
    with closing(web.db):
        # Simulate the previous schema on a connection that stays open during upgrade.
        web.db.execute("DROP INDEX event_conversation_retention")
        web.db.execute("DROP INDEX agent_session_by_job_status")
        for job, state, status, kind in (
            ("closed", "done", "hibernated", "conversation_auto_closed"),
            ("retired", "stopped", "hibernated", "conversation_legacy_retired"),
            ("archived", "archived", "archived", "conversation_auto_closed"),
            ("ordinary", "done", "hibernated", "runner_ready"),
            ("running", "stopped", "running", None),
            ("unknown", "archived", "unknown", None),
            ("hibernating", "done", "hibernating", None),
        ):
            add_job(web, job, job, "forgejo:owner/repo")
            web.q.insert_conversation(
                id=job, job_id=job, project="owner/repo", forge="", mode="implementer", launch=None
            )
            web.q.register_session(
                id=job, job_id=job, session_class="implementer", daemon="pi", tasking="", task_ref="", status=status
            )
            web.set_job_state(job, state)
            if kind:
                web.append(job, job, kind, {})
        # A retention event must belong to a session of the same job.
        web.append("retired", "ordinary", "conversation_legacy_retired", {})
        web.db.commit()

        migrate_databases(tmp_path, web_state)
        migrate_databases(tmp_path, web_state)
        statements: list[str] = []
        web.db.set_trace_callback(statements.append)
        try:
            rows = web.q.worktree_gc_candidates(cutoff=10**12, job_id=None, worktree_modes=worktree_modes).fetchall()
        finally:
            web.db.set_trace_callback(None)
        assert [row.id for row in rows] == ["archived", "ordinary"]
        assert not web.q.worktree_gc_candidates(cutoff=10**12, job_id="closed", worktree_modes=worktree_modes).fetchall()
        oldest = web.q.worktree_gc_candidates(cutoff=0, job_id=None, worktree_modes=worktree_modes).fetchall()
        assert [row.id for row in oldest] == ["archived"]

        (sql,) = statements
        plan = [row[3] for row in web.db.execute("EXPLAIN QUERY PLAN " + sql)]
        assert any(line.startswith("SEARCH e ") and "event_conversation_retention" in line for line in plan), plan
        assert any(line.startswith("SEARCH s ") and "agent_session_by_job_status" in line for line in plan), plan
        assert not any(line.startswith(("SCAN e ", "SCAN s ")) or line in ("SCAN e", "SCAN s") for line in plan), plan


def test_transcript_slices_migrate_with_old_web_open_and_survive_restart(tmp_path: Path) -> None:
    web_state = tmp_path / "state.sqlite3"
    old_web = Store(web_state)
    with closing(old_web.db):
        old_web.db.execute("DROP TABLE IF EXISTS activation_transcript_slice")
        old_web.db.execute("DROP TABLE IF EXISTS transcript_segment")
        add_job(old_web, "job", "Transcript job", "forgejo:owner/repo")
        old_web.q.register_session(
            id="activation", job_id="job", session_class="implementer", daemon="pi", tasking="", task_ref="",
            status="running",
        )
        old_web.append("job", "activation", "runner_ready", {})
        old_web.db.commit()

        migrate_databases(tmp_path, web_state)
        assert old_web.db.execute("SELECT kind FROM event").fetchall()[0][0] == "runner_ready"
        assert old_web.db.execute("SELECT COUNT(*) FROM activation_transcript_slice").fetchone()[0] == 0
        old_web.q.insert_transcript_segment(
            segment_id="segment",
            session_id="activation",
            harness="pi",
            native_session_id="native",
            path="/not-scanned/pi-session/time_native.jsonl",
        )
        slice_key = {"activation_id": "activation", "segment_id": "segment"}
        old_web.q.insert_activation_transcript_slice(**slice_key, start_offset=100, end_offset=None)
        old_web.q.advance_transcript_segment(segment_id="segment", committed_bytes=180, entry_count=3)
        old_web.q.close_activation_transcript_slice(**slice_key, end_offset=180)
        old_web.db.commit()

    migrate_databases(tmp_path, web_state)
    restarted = Store(web_state, migrate=False)
    with closing(restarted.db):
        segment = restarted.q.transcript_segment(segment_id="segment")
        assert (segment.native_session_id, segment.storage_tier) == ("native", "local")
        assert (segment.committed_bytes, segment.entry_count) == (180, 3)
        (slice_row,) = restarted.q.activation_transcript_slices(activation_id="activation").fetchall()
        assert (slice_row.segment_id, slice_row.start_offset, slice_row.end_offset) == ("segment", 100, 180)
