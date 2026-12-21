"""The console routes join web and dispatch rollups without guessing a causal link."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from threading import Event, get_ident
from types import SimpleNamespace
from urllib.parse import urlencode

import pytest

from firestorm import app as console
from firestorm.activity import activity_for_event
from firestorm.bundles.follow import SupervisorFollow
from firestorm.driver.scheduler import DispatchStore
from firestorm.events_view import EventFilters, read_events
from firestorm.ops.dispatch_cli import run
from firestorm.plugins.agent import FEED_SESSION_PRESENTATION, FEED_SOURCE_ALIASES
from firestorm.statechart import DecisionTrace
from firestorm.store import Store
from firestorm.watch.review_reactor import ReviewReactor

JOB = "review-one"
OTHER = "review-two"
PROJECT = "owner/one"


@pytest.mark.parametrize(
    ("event", "phase", "label"),
    [
        ({"type": "compaction_end", "reason": "manual", "willRetry": False}, "idle", "Idle"),
        ({"type": "compaction_end", "aborted": True}, "idle", "Idle"),
        ({"type": "compaction_end", "willRetry": True}, "active", "Resuming request"),
        ({"type": "auto_compaction_finished"}, "idle", "Idle"),
        ({"type": "auto_compaction_finished", "started": False}, "idle", "Idle"),
        ({"type": "auto_compaction_finished", "started": True}, "idle", "Idle"),
    ],
)
def test_compaction_activity(event, phase, label):
    assert activity_for_event(event) == {"phase": phase, "label": label}


async def get_async(path, **query):
    messages = []

    async def send(message):
        messages.append(message)

    async def receive():
        return {"type": "http.request", "body": b""}

    await console.app(
        {
            "type": "http",
            "method": "GET",
            "path": path,
            "scheme": "http",
            "headers": [],
            "query_string": urlencode(query).encode(),
        },
        receive,
        send,
    )
    return messages[0]["status"], b"".join(message.get("body", b"") for message in messages[1:])


def get(path, **query):
    return asyncio.run(get_async(path, **query))


def events(**query):
    status, body = get("/api/events", **query)
    assert status == 200, body
    return json.loads(body)["events"]


@pytest.fixture
def instance(tmp_path, monkeypatch):
    path = tmp_path / "dispatch.sqlite3"
    dispatch = DispatchStore(path)
    web = Store(tmp_path / "state.sqlite3")
    monkeypatch.setattr(console, "runtime", type("Runtime", (), {"driver_path": path, "store": web})(), raising=False)
    monkeypatch.setattr(
        console,
        "_self_graph",
        lambda job_id, **kwargs: (
            {
                "manifest_id": "applied-review",
                "rule": "review",
                "svg": None,
                "nodes": {
                    JOB: {"scope": None, "label": "Review"},
                    "critic-ref": {"scope": "actor:review", "label": "Critic"},
                    "critic-class": {"scope": "critic", "label": "Critic class"},
                    "policy-check": {"scope": "policy:review_turn:check", "label": "Check"},
                    "policy-ready": {"scope": "policy:review_turn:ready", "label": "Ready"},
                },
                "edges": [{"from": "policy-check", "to": "policy-ready", "kind": "transition", "label": ""}],
            }
            if job_id == JOB
            else None
        ),
    )
    for job, project in ((JOB, PROJECT), (OTHER, "owner/two")):
        web.register_bundle_job(job, job, f"forgejo:{project}", project=project, forge="https://forge.test")
        dispatch.watches.ensure(job)
    try:
        yield web, dispatch.watches
    finally:
        web.db.close()
        dispatch.db.close()


def web_events(web, **overrides):
    params = {"project": None, "job_id": None, "jobs": None, "kind": None, "node": None, "since": None, "limit": 80}
    return web.q.feed_web_events(presentation=FEED_SESSION_PRESENTATION, **(params | overrides)).fetchall()


@pytest.mark.parametrize("kind", [None, "notification"])
def test_web_feed_reads_a_bounded_indexed_page(instance, kind):
    web, _watch = instance
    web.register_activation(activation_id="feed-runner", job_id=JOB, role="critic", tasking="Review", task_ref="pr:12")
    with web.db:
        for source, body in (
            ("agent_start", "{}"),
            ("message_end", "{}"),
            ("agent_notification", '{"title":"Notice"}'),
        ):
            for _ in range(2_000):
                web.q.insert_event(job_id=JOB, session_id="feed-runner", kind=source, body=body)

    statements = []
    steps = []
    web.db.set_trace_callback(statements.append)
    web.db.set_progress_handler(lambda: steps.append(1) or 0, 100)
    try:
        rows = web_events(web, kind=kind)
    finally:
        web.db.set_progress_handler(None, 0)
        web.db.set_trace_callback(None)
    assert len(rows) == 80
    if kind:
        assert {row.kind for row in rows} == {kind}

    [query] = statements
    plan = [row[3] for row in web.db.execute("EXPLAIN QUERY PLAN " + query)]
    assert any("USING INDEX" in step and "event_feed_" in step for step in plan), plan
    scans = [step for step in plan if step.split()[:2] in (["SCAN", "e"], ["SCAN", "event"]) and "USING" not in step]
    assert not scans, plan
    # VM steps, not wall time: a page should not walk the full history of even an indexed branch.
    assert len(steps) < 200, (len(steps), plan)


def test_events_api_serves_other_requests_while_feed_read_is_waiting(instance, monkeypatch):
    writer, _ = instance
    original_read = console.read_events

    async def check():
        loop = asyncio.get_running_loop()
        loop_thread = get_ident()
        entered = asyncio.Event()
        release = Event()

        def slow_read(store, *args, **kwargs):
            assert get_ident() != loop_thread
            assert store.db is not writer.db
            assert store.db.execute("PRAGMA query_only").fetchone()[0] == 1
            loop.call_soon_threadsafe(entered.set)
            assert release.wait(timeout=5), "the event loop did not serve the other request"
            return original_read(store, *args, **kwargs)

        monkeypatch.setattr(console, "read_events", slow_read)
        slow = asyncio.create_task(get_async("/api/events"))
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            status, _ = await asyncio.wait_for(get_async("/api/commands"), timeout=5)
            assert status == 200
            assert not slow.done()
        finally:
            release.set()
            status, _ = await slow
            assert status == 200

    asyncio.run(check())


def dispatch_events(watch, **overrides):
    params = dict(job_id=None, jobs=None, kind=None, node=None, since=None, limit=60, include_noop=0)
    return watch.q.feed_dispatch_events(**FEED_SOURCE_ALIASES, **(params | overrides)).fetchall()


@pytest.mark.parametrize("include_noop", [0, 1])
def test_dispatch_feed_reads_a_bounded_indexed_page(instance, include_noop):
    _, watch = instance
    with watch.db:
        watch.db.execute("INSERT INTO decision_chart_definition VALUES ('review_turn', 'digest', '{}')")
        watch.db.execute("""
            WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM n WHERE i < 6000)
            INSERT INTO decision_chart_trace
                (id, watch_id, entity_key, revision, phase, chart, digest, path, exit_kind, effect, observed_at)
            SELECT i, ?, 'pr:12', 'head', 'settled', 'review_turn', 'digest', '["check","ready"]',
                CASE WHEN i > 4000 THEN 'out_of_scope' ELSE 'active' END, '',
                CASE WHEN i > 4000 THEN '2026-12-05T12:00:00Z' ELSE '2026-12-04T12:00:00Z' END
            FROM n
        """, (JOB,))
        watch.db.execute("""
            INSERT INTO watch_sweep_event (id, watch_id, at, reason, noop, triggers, first_trace, last_trace)
            SELECT id, watch_id, observed_at, 'interval', exit_kind = 'out_of_scope', '[]', id, id
            FROM decision_chart_trace
        """)
        watch.db.execute("ANALYZE")

    statements = []
    steps = []
    watch.db.set_trace_callback(statements.append)
    watch.db.set_progress_handler(lambda: steps.append(1) or 0, 100)
    try:
        rows = dispatch_events(watch, include_noop=include_noop)
    finally:
        watch.db.set_progress_handler(None, 0)
        watch.db.set_trace_callback(None)
    assert len(rows) == 60
    assert {row.noop for row in rows} == {include_noop}
    [query] = statements
    plan = [row[3] for row in watch.db.execute("EXPLAIN QUERY PLAN " + query)]
    for stem in ("decision", "sweep"):
        for suffix in ("_top", "_active_top"):
            assert any(step.startswith("SEARCH ") and f"dispatch_feed_{stem}{suffix}" in step for step in plan), plan
    assert not any(step.startswith(("SCAN decision_chart_trace", "SCAN watch_sweep_event", "SCAN ws")) for step in plan), plan
    # A plan can use an index but still read all of it. Bound VM work independently of machine speed.
    assert len(steps) < 200, (len(steps), plan)


def test_web_feed_filters_before_limit_and_sorts_normalized_ties(instance):
    web, _watch = instance
    for session, job, role in (("review", JOB, "critic"), ("fix", JOB, "mender"), ("other-review", OTHER, "critic")):
        web.register_activation(activation_id=session, job_id=job, role=role, tasking=session, task_ref="pr:12")

    def runner(at, *, job=JOB, session="review"):
        return web.append(session, job, "agent_start", {"recorded_at": at})["seq"]

    since = "2026-01-01T12:00:00.000Z"
    older = runner("2026-01-01T13:59:59+02:00")  # Lexically later but actually before `since`.
    first = runner("2026-01-01T07:00:00-05:00")  # Same millisecond as `since`.
    for _ in range(9):
        runner("2026-01-01T12:01:00Z", session="fix")  # Wrong node, despite being newer.
    second = runner("2026-01-01T12:00:00Z")
    runner("2026-01-01T12:02:00Z", job=OTHER, session="other-review")
    runner("2026-01-01T12:03:00Z", session="other-review")  # Event job matches, session job doesn't.
    web.append("review", JOB, "conversation_legacy_retired", {})  # No timestamp in this legacy event.

    scope = {"project": PROJECT, "jobs": json.dumps([JOB]), "kind": "lifecycle", "node": "actor:review", "since": since}
    expected = sorted([f"runner:{first}", f"runner:{second}"], reverse=True)
    assert [row.id for row in web_events(web, job_id=JOB, limit=1, **scope)] == expected[:1]
    rows = web_events(web, job_id=JOB, limit=2, **scope)
    assert [row.id for row in rows] == expected
    assert {row.at for row in rows} == {since}
    assert f"runner:{older}" not in {row.id for row in web_events(web, **scope)}
    assert web_events(web, job_id=OTHER, limit=1, **scope) == []
    assert web_events(web, **(scope | {"project": "owner/two"})) == []

    web.set_session_status("review", "archived", ended_at=since)
    rows = web_events(web, job_id=JOB, limit=2, **scope)
    assert [row.id for row in rows] == ["session-end:review", expected[0]]
    assert web_events(web, kind="lifecycle", job_id=JOB)[-1].at is None


@pytest.mark.parametrize(
    ("session_class", "task_ref", "actor"),
    [
        ("critic", "rebase:12", "review"),
        ("resolver", "pr:12", "rebase"),
        ("rebaser", "pr:12", "rebase"),
        ("finisher", "span:12", "mend"),
        ("implementer", "Trusted-Refresh:12", "rebase"),
        ("mender", "rebase:12", "rebase"),
        ("search", "query", "watchdog"),
        ("watchdog", "", "watchdog"),
        ("future-class", "rebase:12", "rebase"),
        ("future-class", "rebaser:12", "future-class"),
    ],
)
def test_session_events_and_active_health_share_actor_scopes(instance, session_class, task_ref, actor):
    web, _ = instance
    # Historical and unknown classes may be stored without being admitted for new sessions.
    with web.db:
        web.q.register_session(
            id="subject",
            job_id=JOB,
            session_class=session_class,
            daemon="fixture",
            tasking="Inspect",
            task_ref=task_ref,
            status="running",
        )
    runner = web.append("subject", JOB, "agent_start", {})["seq"]
    actor_node = f"actor:{actor}"
    graph = {"nodes": {"actor-ref": {"scope": actor_node}, "stored-class": {"scope": session_class}}}
    filters = EventFilters(job_id=JOB, node="actor-ref")
    result = read_events(web, None, filters, graph=graph, health=True)
    assert {row["id"] for row in result["events"]} == {"session:subject", f"runner:{runner}"}
    assert all(row["nodes"] == [session_class, actor_node] for row in result["events"])
    for counts in result["health"]["nodes"].values():
        assert (counts["events"], counts["active"]) == (2, 1)

    web.set_session_status("subject", "archived")
    result = read_events(web, None, filters, graph=graph, health=True)
    assert {row["id"] for row in result["events"]} == {"session:subject", f"runner:{runner}", "session-end:subject"}
    assert all(row["nodes"] == [session_class, actor_node] for row in result["events"])
    for counts in result["health"]["nodes"].values():
        assert (counts["events"], counts["active"]) == (3, 0)


@pytest.fixture
def populated(instance):
    web, watch = instance
    now = datetime.now(UTC) + timedelta(seconds=1)
    trigger = web.submit_watch_trigger(JOB, source="webhook:pull_request", reason="New head <script>")["trigger_id"]
    web.take_watch_triggers(JOB)
    web.submit_watch_trigger(OTHER, source="console", reason="Unrelated")
    trace = DecisionTrace("review_turn", "digest", "{}", ("check", "ready"), "active", "", observation_json="{}")
    watermark = watch.sweep_watermark()
    with watch.feed_sweep(JOB):
        watch.record_decision(JOB, "pr:12", "abcdef12", trace, now)
        watch.record_sweep(
            JOB, reason="trigger:webhook:pull_request", error=None, now=now, watermark=watermark, triggers=(trigger,)
        )
    # A later triggering sweep observes the same decision. A repeat is not a
    # second decision event but it must be the cause of the eventual dispatch.
    second = web.submit_watch_trigger(JOB, source="console", reason="Later <script>")["trigger_id"]
    web.take_watch_triggers(JOB)
    watermark = watch.sweep_watermark()
    with watch.feed_sweep(JOB):
        watch.record_decision(JOB, "pr:12", "abcdef12", trace, now + timedelta(seconds=1))
        watch.record_sweep(JOB, reason="trigger:console", error=None, now=now + timedelta(seconds=1),
                           watermark=watermark, triggers=(second,))
    # An empty sweep is not a fresh observation and must not steal the cause.
    watch.record_sweep(JOB, reason="interval", error=None, now=now + timedelta(seconds=1))
    watch.record_sweep(JOB, reason="interval", error="forge stalled", now=now + timedelta(seconds=2))
    watch.start_case(
        activation_id="review-act",
        watch_id=JOB,
        pr=12,
        head_sha="abcdef12",
        base_ref="trunk",
        base_sha="base",
        attempt=1,
        slot=0,
        now=now + timedelta(seconds=3),
        graph_revision=1,
        actor_profile_revision=1,
        actor={"model": "test"},
        prompt="secret prompt not in events",
    )
    web.register_activation(
        activation_id="review-act", job_id=JOB, role="critic", tasking="Review PR <script>", task_ref="pr:12@abcdef12"
    )
    web.append_runner_event(
        "review-act",
        {
            "activation_id": "review-act",
            "sequence": 1,
            "type": "agent_start",
            "recorded_at": now.isoformat(),
        },
    )
    watch.finish_case(
        "review-act",
        "posted",
        verdict="approve",
        review_url="https://forge.test/review/1",
        now=now + timedelta(seconds=4),
    )
    for status in ("installed", "unchanged", "unchanged", "error"):
        web.record_project_reconcile({"project": PROJECT, "status": status, "commit": "reconciled"})
    return trigger, second


def test_dispatch_feed_filters_before_limit_and_matches_pr_projection(populated, instance):
    _, watch = instance
    since = "2030-01-01T12:00:00.000Z"
    with watch.db:
        # Equal instants in different formats and IDs whose text and numeric orders differ.
        watch.db.executemany("""
            INSERT INTO decision_chart_trace
                (id, watch_id, entity_key, revision, phase, chart, digest, path, exit_kind, effect, observed_at)
            VALUES (?, ?, 'pr:12', 'head', 'settled', 'review_turn', 'digest', '["ready"]', ?, '', ?)
        """, [
            (9, JOB, "active", "2030-01-01T07:00:00-05:00"),
            (10, JOB, "active", since),
            (11, JOB, "out_of_scope", "2030-01-01T12:02:00Z"),
            (12, OTHER, "active", "2030-01-01T12:01:00Z"),
            (13, JOB, "active", "2030-01-01T13:59:59+02:00"),
            (14, JOB, "active", "unparseable"),
        ])
        watch.db.execute("""
            INSERT INTO watch_sweep_event (id, watch_id, at, reason, noop, triggers, first_trace, last_trace)
            VALUES (99, ?, ?, 'workflow_binding', 0, '[12]', 9, 10)
        """, (JOB, since))
        watch.db.execute("""
            INSERT INTO pr_feed_fact (watch_id, at, pr, source, detail, dedupe_key)
            VALUES (?, ?, 12, 'pr_head_changed', '{"summary":"New head"}', 'new-head')
        """, (JOB, since))
        watch.db.execute("""
            INSERT INTO watch_rebase (watch_id, span, pr, head_sha, base_sha, state, updated_at)
            VALUES (?, 3, 12, 'head', 'base', 'conflict', ?)
        """, (JOB, since))
        watch.db.execute("""
            INSERT INTO mend_case
                (activation_id, watch_id, span, label, branch, trunk_sha, attempt, slot, state, started_at, finished_at)
            VALUES ('repair-act', ?, 3, 'Build failure', 'repair', 'tip', 1, 0, 'failed', ?, ?)
        """, (JOB, since, since))
        watch.db.execute(
            """
            INSERT INTO mend_case
                (activation_id, watch_id, span, label, branch, trunk_sha, attempt, slot, state, started_at, finished_at, kind)
            VALUES ('rebase-act', ?, 4, 'Rebase conflict', 'rebase', 'tip', 1, 0, 'failed', ?, ?, 'rebase')
            """,
            (JOB, since, since),
        )
        watch.db.execute("""
            INSERT INTO auto_rebase (repo, watch_id, pr, head_sha, base_sha, attempted_at, finished_at, outcome)
            VALUES ('owner/two', ?, 12, 'head', 'base', ?, ?, 'conflict')
        """, (OTHER, since, since))
        watch.db.execute("UPDATE watch SET last_sweep_at = ?, last_error = 'legacy error' WHERE id = ?", (since, OTHER))
    all_rows = dispatch_events(watch, include_noop=1)
    assert all_rows[-1].at is None
    assert all_rows == sorted(all_rows, key=lambda row: (row.at or "", row.id), reverse=True)
    projected = {row.id: row for row in all_rows}
    for original in watch.db.execute("SELECT * FROM pr_dispatch_feed"):
        row = projected[original["id"]]
        assert row.kind == ("lifecycle" if row.source == "pr_head_changed" else original["kind"])
        for column in ("job_id", "source", "summary", "session_id", "pr", "noop", "nodes", "detail"):
            assert getattr(row, column) == original[column]

    # A repair's kind, not its historical class-like filter, determines the actor scope.
    for suffix in ("start", "finish"):
        assert json.loads(projected[f"repair-{suffix}:rebase-act"].nodes)[:2] == ["mender", "actor:rebase"]
        assert json.loads(projected[f"repair-{suffix}:repair-act"].nodes)[:2] == ["mender", "actor:mend"]

    for row_id in ("decision:9", "decision:10"):
        assert json.loads(projected[row_id].detail)["sweep"] == 99
        assert json.loads(projected[row_id].detail)["triggers"] == [12]
    matching = dispatch_events(
        watch, job_id=JOB, jobs=json.dumps([JOB]), kind="decision", node="policy:review_turn:ready", since=since, limit=2,
    )
    assert [row.id for row in matching] == ["decision:9", "decision:10"]
    assert not dispatch_events(watch, job_id=JOB, jobs=json.dumps([OTHER]))
    assert not dispatch_events(watch, node="not-a-node")
    assert not dispatch_events(watch, jobs="[]")
    scopes = (None, "actor:review", "critic", "trigger", "actor:rebase", "actor:mend", "mender", "policy:review_turn:ready")
    for include_noop in (0, 1):
        for kind in {row.kind for row in all_rows} | {None}:
            for node in scopes:
                opts = dict(include_noop=include_noop, kind=kind, node=node, since=since, limit=2,
                            jobs=json.dumps([JOB, OTHER]))
                expected = [
                    row for row in all_rows
                    if (include_noop or not row.noop) and (kind is None or row.kind == kind)
                    and (node is None or node in json.loads(row.nodes))
                    and row.at is not None and row.at >= since
                ][:2]
                assert dispatch_events(watch, **opts) == expected, opts


def test_unified_feed_filtering_order_and_limits(populated):
    all_events = events()
    assert {row["kind"] for row in all_events} == {
        "trigger",
        "decision",
        "dispatch",
        "verdict",
        "lifecycle",
        "reconcile",
        "error",
    }
    for project in (PROJECT, "owner/two", "owner/missing"):
        assert events(project=project) == [row for row in all_events if row["project"] == project]
    for job in (JOB, OTHER, "missing"):
        assert events(job_id=job) == [row for row in all_events if row["job_id"] == job]
    assert not events(project=PROJECT, job_id=OTHER)
    assert [row["at"] for row in all_events] == sorted((row["at"] for row in all_events), reverse=True)
    assert events(limit=2) == all_events[:2]
    for kind in {row["kind"] for row in all_events}:
        assert events(kind=kind) == [row for row in all_events if row["kind"] == kind]
    assert events(include_noop=0) == all_events
    noisier = events(include_noop=1)
    assert [row["source"] for row in noisier if row["noop"]] == ["watch_sweep", "project_reconcile"]
    assert [row for row in noisier if not row["noop"]] == all_events
    assert len(events(job_id=JOB, node="policy-ready", kind="decision")) == 1
    assert not events(job_id=JOB, node="policy-ready", kind="dispatch")
    assert {row["source"] for row in events(job_id=JOB, node="trigger:" + JOB)} == {"watch_trigger", "watch_sweep"}
    assert events(job_id=JOB, node=JOB) == events(job_id=JOB)
    assert not events(job_id=JOB, node="unrelated")


def test_follow_receipts_do_not_turn_an_idle_sweep_into_activity(instance):
    _, watch = instance
    now = datetime.now(UTC)
    watermark = watch.sweep_watermark()
    follow = SupervisorFollow(None, {}, None, None)
    facts = {"stage": "observe", "selected": True, "legacy_refresh": False, "merged": False, "open": True}
    outcome, calls = follow.decide(facts)
    watch.record_decision(
        JOB, "pr:12", "abcdef12", follow.trace(facts, outcome, calls), now, phase="observe", decision_slot="follow"
    )
    watch.record_sweep(JOB, reason="interval", error=None, now=now, watermark=watermark)

    assert not events(job_id=JOB)
    diagnostic = events(job_id=JOB, include_noop=1)
    assert {row["kind"] for row in diagnostic} == {"decision", "trigger"}
    assert all(row["noop"] for row in diagnostic)
    decision = next(row for row in diagnostic if row["kind"] == "decision")
    assert decision["detail"]["effect"] == "link,release_hold"
    assert decision["detail"]["sweep"] is not None
    assert len(watch.q.replay_decision_observations(since=now.isoformat()).fetchall()) == 1


def test_replay_receipts_do_not_turn_an_idle_sweep_into_activity(instance):
    _, watch = instance
    now = datetime.now(UTC)
    watermark = watch.sweep_watermark()
    reactor = ReviewReactor.bind(None, {})
    phase, allowed = "runner", ["wait"]
    facts = {"present": False, "past_startup_grace": False}
    trace, effect = reactor.trace(facts, allowed, reactor.evaluate(phase, facts, allowed)), "wait"
    watch.record_decision(JOB, "pr:12", "abcdef12", trace, now, phase=phase, decision_slot="review_reactor")
    watch.record_sweep(JOB, reason="interval", error=None, now=now, watermark=watermark)

    assert not events(job_id=JOB)
    diagnostic = events(job_id=JOB, include_noop=1)
    assert {row["kind"] for row in diagnostic} == {"decision", "trigger"}
    assert all(row["noop"] for row in diagnostic)
    decision = next(row for row in diagnostic if row["kind"] == "decision")
    assert decision["detail"]["effect"] == effect
    assert decision["detail"]["sweep"] is not None
    assert len(watch.q.replay_decision_observations(since=now.isoformat()).fetchall()) == 1


def test_workflow_node_controls_target_the_shared_drawer(instance):
    status, body = get(f"/jobs/{JOB}/workflow")
    assert status == 200, body
    page = body.decode()
    assert 'id="graph-node-inspector"' not in page
    assert page.count('id="drawer"') == 1
    assert f'data-job-id="{JOB}" data-events-url="/api/events"' in page
    assert 'data-graph-node="critic-ref" aria-expanded="false" aria-controls="drawer"' in page
    drawer = page.split('<aside id="drawer"', 1)[1].split("</aside>", 1)[0]
    assert 'id="drawer-close"' in drawer
    assert 'data-drawer-view="node" hidden' in drawer
    assert all(field in drawer for field in ("data-node-health", "data-node-edges", "data-node-events"))
    assert 'src="/app/drawer.js" defer' in page and 'src="/app/graph_inspector.js" defer' in page


def test_causal_evidence_and_node_health(populated, instance):
    web, _ = instance
    web.register_activation(
        activation_id="implement-act", job_id=JOB, role="implementer", tasking="", task_ref="", status="unknown"
    )
    web.register_activation(
        activation_id="archived-review", job_id=JOB, role="critic", tasking="", task_ref="", status="archived"
    )
    web.register_activation(activation_id="other-review", job_id=OTHER, role="critic", tasking="", task_ref="")

    status, body = get("/api/events", job_id=JOB, node="critic-ref", graph=1)
    assert status == 200, body
    data = json.loads(body)
    review = next(row for row in data["events"] if row["source"] == "review_dispatch")
    assert review["decision"]["path"] == ["check", "ready"]
    assert review["triggers"] == [
        {"id": "trigger:" + populated[1], "source": "console", "reason": "Later <script>"}
    ]
    assert review["session_url"] == "/sessions/review-act"
    assert review["pr_url"] == "https://forge.test/owner/one/pulls/12"
    assert "secret prompt" not in body.decode()
    nodes = data["health"]["nodes"]
    assert nodes["critic-class"]["active"] == 1
    assert nodes["critic-ref"]["active"] == 1
    assert nodes[JOB]["active"] == 2
    assert nodes["critic-ref"]["llm"] == 2  # The archived review is recent but not active.
    assert nodes[JOB]["errors"] == 1
    assert data["health"]["edges"][0]["count"] == 1
    assert all("actor:review" in row["nodes"] for row in data["events"])



def test_dispatch_and_first_sweep_keep_distinct_triggers_after_compaction(populated, instance, tmp_path):
    _, watch = instance
    original_trigger, dispatch_trigger = populated

    def assert_provenance():
        rows = events(job_id=JOB)
        [decision] = [row for row in rows if row["kind"] == "decision"]
        [dispatch] = [row for row in rows if row["source"] == "review_dispatch"]
        [first_sweep] = [row for row in rows if row["source"] == "watch_sweep" and row["detail"].get("last_trace")]
        assert [t["id"] for t in first_sweep["triggers"]] == [f"trigger:{original_trigger}"]
        assert [t["id"] for t in dispatch["triggers"]] == [f"trigger:{dispatch_trigger}"]
        assert dispatch["decision"]["id"] == decision["id"] == f'decision:{first_sweep["detail"]["last_trace"]}'
        assert [t["id"] for t in decision["triggers"]] == [f"trigger:{original_trigger}"]

    assert_provenance()
    watch.db.close()
    run(SimpleNamespace(instance_root=tmp_path, apply=True, vacuum=True, backup=tmp_path / "backup.sqlite3"))
    assert_provenance()



def test_follow_up_repair_freezes_the_dispatch_sweep(instance):
    web, watch = instance
    now = datetime.now(UTC)
    trace = DecisionTrace("mend_turn", "digest", "{}", ("check", "ready"), "active", "", observation_json="{}")

    def observe(at, label):
        trigger = web.submit_watch_trigger(JOB, source="console", reason=label)["trigger_id"]
        web.take_watch_triggers(JOB)
        watermark = watch.sweep_watermark()
        with watch.feed_sweep(JOB):
            watch.record_decision(JOB, "span:3", "head", trace, at)
            watch.record_sweep(JOB, reason="trigger:console", error=None, now=at, watermark=watermark,
                               triggers=(trigger,))
        return trigger

    observe(now, "First observation")
    dispatch_at = now + timedelta(seconds=1)
    dispatched_from = observe(dispatch_at, "Dispatch observation")
    watch.mends.start_case(activation_id="follow-up", watch_id=JOB, span=3, label="Flake", branch="repair",
                           trunk_sha="trunk", attempt=1, slot=0, now=dispatch_at, kind="follow_up", pr=12,
                           head_sha="head", graph_revision=1, actor_profile_revision=1, actor={}, prompt="")
    observe(now + timedelta(seconds=2), "Observation after dispatch")
    [repair] = [row for row in events(job_id=JOB) if row["source"] == "repair_dispatch"]
    assert [t["id"] for t in repair["triggers"]] == [f"trigger:{dispatched_from}"]


def test_events_html_filters_expandable_cause_and_escaping(populated):
    status, body = get("/events", project=PROJECT, job_id=JOB, kind="dispatch")
    assert status == 200
    html = body.decode()
    for snippet in (
        'name="project"',
        'name="job_id"',
        'name="node"',
        "Show $0 no-op sweeps",
        'aria-current="true"><span class="event-kind event-kind-dispatch" aria-hidden="true">→</span> dispatch',
        # A row's kind is its mark, named for screen readers and in the title, not a repeated word.
        '<span class="event-kind event-kind-dispatch" role="img" aria-label="dispatch" title="dispatch">→</span>',
        '<details class="event-row"',
        "$0 Starlark decision",
        "check → ready",
        "Later &lt;script&gt;",
        'href="/sessions/review-act"',
        'href="/events" aria-current="page"',
    ):
        assert snippet in html
    assert 'name="include_noop" value="1" checked' not in html
    status, body = get("/events", include_noop=1, job_id=JOB, kind="trigger")
    assert status == 200
    assert b'name="include_noop" value="1" checked' in body
    assert 'aria-label="no-op" title="no-op">·</span>'.encode() in body
    assert b"No events match these filters." in get("/events", node="missing")[1]


@pytest.mark.parametrize(
    "query", [{"kind": "other"}, {"include_noop": "yes"}, {"limit": -1}, {"limit": 201}, {"limit": "NaN"}]
)
def test_invalid_events_parameters(instance, query):
    for path in ("/api/events", "/events"):
        assert get(path, **query)[0] == 400


def test_repair_verdicts_and_runner_errors_are_distinct(instance):
    web, watch = instance
    web.register_activation(
        activation_id="fix-act",
        job_id=OTHER,
        role="mender",
        task_ref="span:7@trunk",
        tasking="Fix span 7",
    )
    web.record_repair(
        command_id="repair-7",
        activation_id="fix-act",
        span=7,
        outcome="no_fix",
        summary="No reliable fix",
        root_cause="Could not isolate the failure",
        evidence=["Reproduced on trunk"],
    )
    at = datetime.now(UTC)
    for seq, payload in enumerate(
        (
            {
                "type": "message_end",
                "message": {"role": "assistant", "stopReason": "error", "errorMessage": "Provider timeout"},
            },
            {"type": "pi_process_exited", "return_code": 0},
            {"type": "runner_stopped"},
        ),
        1,
    ):
        web.append_runner_event("fix-act", {**payload, "activation_id": "fix-act", "sequence": seq})
    web.set_session_status("fix-act", "archived", ended_at=at.isoformat())
    watch.record_error(OTHER, "Broken workflow binding", at)
    verdicts = events(job_id=OTHER, node="span:7", kind="verdict")
    assert [row["source"] for row in verdicts] == ["repair_submission"]
    errors = events(job_id=OTHER, kind="error")
    assert {row["source"] for row in errors} == {"model_error", "pi_process_exited", "workflow_binding"}
    model_error = next(row for row in errors if row["source"] == "model_error")
    assert model_error["detail"]["message"] == "Provider timeout"
    assert model_error["session_url"].startswith("/sessions/fix-act?event=")
    assert {row["source"] for row in events(job_id=OTHER, kind="lifecycle")} == {"session_ended", "runner_stopped"}


def test_unchanged_reconcile_keeps_the_previous_installation(instance):
    web, _watch = instance
    before = {"project": PROJECT, "status": "installed", "commit": "abc", "reconciled_at": "2026-01-01T00:00:00Z"}
    unchanged = {"project": PROJECT, "status": "unchanged", "commit": "abc"}
    for _ in range(3):
        web.record_project_reconcile(before, seed=True)
        web.record_project_reconcile(unchanged)
    assert [row["detail"]["status"] for row in events(kind="reconcile", include_noop=1)] == ["unchanged", "installed"]
    assert [row["detail"]["status"] for row in events(kind="reconcile")] == ["installed"]


def test_legacy_repair_circuit_links_use_the_job_project(instance):
    web, _watch = instance
    repair_key = f"https://forge.test/{PROJECT}"
    with web.db:
        web.q.insert_event(
            job_id=JOB,
            session_id="",
            kind="review_repair_circuit_open",
            body=json.dumps({"repo": repair_key, "pr": 12}),
        )

    [event] = events(job_id=JOB, kind="lifecycle")
    assert event["detail"]["repo"] == repair_key
    assert event["pr_url"] == f"https://forge.test/{PROJECT}/pulls/12"


def test_feed_can_run_without_dispatch_database(instance, monkeypatch):
    web, _watch = instance
    monkeypatch.setattr(console.runtime, "driver_path", None)
    web.submit_watch_trigger(JOB, source="console", reason="Wake")
    assert events(job_id=JOB)[0]["source"] == "watch_trigger"
    assert json.loads(get("/api/events")[1])["dispatch_available"] is False
