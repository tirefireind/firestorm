from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from urllib.parse import urlencode

from job_fixtures import add_job
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app
from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store
from firestorm.watch import duty_records
from firestorm.watch.prime_duty import Projection, Span, summarize


def event(sequence, at, kind, **values):
    return {"sequence": sequence, "at": at, "kind": kind, **values}


def test_partition_clips_across_buckets_and_nested_operations():
    projection = Projection(activation="a")
    spans = []
    for item in (
        event(1, 1, "runner_ready"),
        event(2, 20, "agent_start"),
        event(3, 110, "turn_start"),
        event(4, 150, "message_update", delta=True),
        event(5, 170, "tool_execution_start", tool="read"),
        event(6, 210, "message_end", role="assistant", duration_ms=100000),
        event(7, 300, "tool_execution_start", tool="firestorm_supervise", action="grade_turn"),
        event(8, 320, "agent_end"),
        event(9, 700, "runner_stop_requested"),
    ):
        spans.extend(projection.observe(item))
    # An overlapping activation counted at most once for the same wall-clock interval.
    spans.append(Span("settled_idle", 150, 210))
    report = summarize(
        10,
        710,
        spans,
        commands=[(301, "grade_turn", "verified_wait", "a")],
        decisions=[Span("outstanding", 310, 700, label="Finish the repair")],
    )
    first, second = report["windows"]
    assert (first["elapsed_s"], second["elapsed_s"]) == (590, 110)
    assert first["streaming_s"] == 60 and first["before_output_s"] == 40
    assert first["occupied_s"] == 200 and first["settled_idle_s"] == 290
    assert second["settled_idle_s"] == 100 and second["unavailable_or_unknown_s"] == 10
    assert first["wakes_completed"] == 1 and first["read_grade_wait_wakes"] == 1
    assert first["read_grade_wait_s"] == 300
    assert first["calls_completed"] == 1 and first["reported_call_s"] == 100
    assert first["decision_idle_s"] == 280 and second["decision_idle_s"] == 100
    assert first["oldest_decision_s"] == 290
    assert report["rollup"]["oldest_decision_s"] is None
    assert (
        sum(
            report["rollup"][k]
            for k in ("streaming_s", "before_output_s", "occupied_s", "settled_idle_s", "unavailable_or_unknown_s")
        )
        == 700
    )


def test_unfinished_calls_and_missing_sequences_keep_their_unobserved_tail_unknown():
    projection = Projection(activation="a")
    spans = []
    for item in (
        event(1, 10, "runner_ready"),
        event(2, 20, "agent_start"),
        event(3, 30, "turn_start"),
        event(4, 40, "message_update", delta=True),
        event(5, 50, "message_update", delta=True),
        event(8, 90, "runner_ready"),
        event(9, 110, "agent_end"),
    ):
        spans.extend(projection.observe(item))
    spans.extend(projection.open_spans())
    report = summarize(0, 120, spans)
    rollup = report["rollup"]
    assert rollup["streaming_s"] == 10
    assert rollup["before_output_s"] == 10
    assert rollup["unavailable_or_unknown_s"] == 60
    assert rollup["calls_completed"] == 0
    assert rollup["decision_unknown_s"] == 120


def test_projection_resumes_and_effectiveness_reads_the_same_duty(tmp_path, monkeypatch):
    def time(at):
        return datetime.fromtimestamp(at, timezone.utc)

    web = Store(tmp_path / "web.sqlite3")
    path = tmp_path / "dispatch.sqlite3"
    dispatch = DispatchStore(path).watches
    job = "sv-duty"
    add_job(web, job, "Prime duty", "goal:fixture")
    web.register_activation(
        activation_id="a", job_id=job, role="supervisor", task_ref="goal", tasking="Finish the repair"
    )
    dispatch.ensure(job)
    with dispatch.db:
        dispatch.q.insert_dispatch_head(
            activation_id="a", watch_id=job, session_root="", started_at=time(1).isoformat(), goal_digest=""
        )
        dispatch.q.insert_efficacy_sample(
            watch_id=job, at=time(600).isoformat(), card='{"existing":true}', starved_since=None, alarm_key="", woke=0
        )
    monkeypatch.setattr(duty_records, "PAGE_SIZE", 3)
    for sequence, at, kind in (
        (1, 1, "runner_ready"),
        (2, 30, "agent_start"),
        (3, 40, "turn_start"),
        (4, 50, "message_update"),
        (5, 60, "message_end"),
        (6, 70, "agent_end"),
    ):
        web.append_runner_event(
            "a",
            {
                "sequence": sequence,
                "recorded_at": time(at).isoformat(),
                "type": kind,
                "activation_id": "a",
                "assistantMessageEvent": {"type": "text_delta"},
                "message": {"role": "assistant", "durationMs": 19900},
                **({"first_output_at": time(50).isoformat()} if kind == "message_end" else {}),
            },
        )
    duty_records.project(dispatch, web, job, time(100), {})
    assert dispatch.q.coordination_duty_cursor(activation_id="a").event_seq == 3
    duty_records.project(dispatch, web, job, time(100), {"a": (6, 100)})
    cursor = dispatch.q.coordination_duty_cursor(activation_id="a")
    # The database cursor excludes the omitted delta; the settled watermark uses the journal sequence.
    assert (cursor.event_seq, cursor.idle_through) == (5, 100)
    window = {"watch_id": job, "since": 0, "until": 101}
    spans = dispatch.q.coordination_duty_spans(**window).fetchall()
    duty_records.project(dispatch, web, job, time(100), {"a": (6, 100)})
    assert dispatch.q.coordination_duty_spans(**window).fetchall() == spans
    for at, kind in ((65, "outstanding"), (85, "outstanding"), (95, "verified_wait"), (100, "verified_wait")):
        duty_records.observe_decision(
            dispatch,
            job,
            source="leading_handoff",
            scope="repair",
            kind=kind,
            label="Finish the repair",
            now=time(at),
            max_gap_s=30,
        )
    during = duty_records.read(path, web, job, time(1), time(81))
    assert during["last_evidenced_decision"]["age_s"] == 16
    runtime = SimpleNamespace(driver_path=path, store=web)
    monkeypatch.setattr(app, "runtime", runtime, raising=False)
    monkeypatch.setattr(app, "read_telemetry", lambda *_: None)
    client = TestClient(
        Starlette(
            routes=[
                Route("/jobs/{job_id}/effectiveness", app.effectiveness_view),
                Route("/api/jobs/{job_id}/effectiveness", app.effectiveness_json),
                Route("/api/jobs/{job_id}/efficacy", app.job_efficacy),
            ]
        )
    )
    query = urlencode({"duty_since": time(1).isoformat(), "duty_until": time(101).isoformat()})
    saved = client.get(f"/api/jobs/{job}/effectiveness?{query}").json()["prime_duty"]
    efficacy = client.get(f"/api/jobs/{job}/efficacy?{query}").json()
    assert saved == efficacy["prime_duty"]
    assert efficacy["sample"]["card"] == {"existing": True}
    rollup = saved["rollup"]
    assert rollup["streaming_s"] == 10
    assert rollup["settled_idle_s"] == 59
    assert rollup["reported_call_s"] == 19.9
    assert rollup["decision_idle_s"] == 25
    assert rollup["verified_wait_idle_s"] == 5
    assert rollup["unavailable_or_unknown_s"] == 1
    assert saved["last_evidenced_decision"] is None
    view = client.get(f"/jobs/{job}/effectiveness?{query}")
    assert view.status_code == 200 and 'id="prime-duty-title"' in view.text


def test_a_confirmed_suspension_overrides_run_time_and_preserves_independent_wait_evidence():
    rollup = summarize(
        0,
        100,
        [Span("settled_idle", 0, 100)],
        decisions=[Span("outstanding", 10, 80), Span("verified_suspension", 20, 40)],
    )["rollup"]
    assert rollup["settled_idle_s"] == 80
    assert rollup["unavailable_or_unknown_s"] == 20
    assert rollup["decision_idle_s"] == 50
    assert rollup["verified_wait_s"] == 20
    assert rollup["verified_wait_idle_s"] == 0
