"""Everything Pi reports about a model call is kept, and the provider's quota headers with it: what
cost and efficacy tracking need. Schema changes come through anosqlc migrations, which backfill
what the console already holds from the events it stored."""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from job_fixtures import add_job
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime
from firestorm.envelopes import input_cause
from firestorm.flow_page import flow_summary
from firestorm.runtime.boot_identity import write_birth_marker
from firestorm.runtime.journal import EventJournal, runner_journal_path
from firestorm.runtime.live_transcript import complete_offset
from firestorm.runtime.paths import driver_directory
from firestorm.store import Store
from firestorm.transcript import TranscriptStore

MESSAGE = {
    "role": "assistant",
    "provider": "openai",
    "model": "gpt-6.1-sol",
    "api": "openai-responses",
    "responseId": "resp-1",
    "durationMs": 4210,
    "stopReason": "toolUse",
    "thinkingLevel": "high",
    "usage": {
        "input": 1000,
        "output": 200,
        "cacheRead": 50000,
        "cacheWrite": 0,
        "reasoning": 80,
        "totalTokens": 51200,
        "cost": {
            "input": 0.002,
            "output": 0.004,
            "cacheRead": 0.005,
            "cacheWrite": 0,
            "total": 0.011,
            "totalFromProvider": False,
        },
    },
}
HEADERS = {
    "x-codex-primary-used-percent": "78",
    "x-codex-primary-window-minutes": "10080",
    "x-codex-primary-reset-at": "1795990384",
    "x-codex-credits-has-credits": "true",
    "x-codex-credits-balance": "41906.5",
    "x-codex-credits-unlimited": "false",
}


def _events(store: Store) -> None:
    add_job(store, "job-a", "Job A", "goal:o/r")
    store.register_activation(
        activation_id="sv-1", job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Coordinate"
    )
    for sequence, event in enumerate(
        [
            {"type": "agent_named", "name": "head:job-a", "source": "firestorm", "agent_id": "head:job-a"},
            {"type": "message_end", "message": MESSAGE, "recorded_at": "2026-11-29T00:00:00Z"},
            {
                "type": "entry_appended",
                "entry": {
                    "type": "custom",
                    "customType": "firestorm_rate_limit",
                    "data": {"status": 200, "headers": HEADERS},
                },
                "recorded_at": "2026-11-29T00:00:01Z",
            },
        ],
        start=1,
    ):
        store.append_runner_event("sv-1", {"activation_id": "sv-1", "sequence": sequence, **event})


def _check(store: Store) -> None:
    row = store.console_session("sv-1")
    assert (row["agent_name"], row["agent_id"]) == ("head:job-a", "head:job-a")
    [call] = store.db.execute("SELECT * FROM model_call").fetchall()
    assert (call["duration_ms"], call["stop_reason"], call["thinking_level"], call["api"]) == (
        4210,
        "toolUse",
        "high",
        "openai-responses",
    )
    assert (
        call["cost_input_usd"],
        call["cost_output_usd"],
        call["cost_cache_read_usd"],
        call["cost_from_provider"],
    ) == (0.002, 0.004, 0.005, 0)
    [quota] = store.db.execute("SELECT * FROM rate_limit_sample").fetchall()
    assert (quota["primary_used_percent"], quota["primary_window_minutes"], quota["primary_resets_at"]) == (
        78.0,
        10080,
        "2026-11-29T22:13:04+00:00",
    )
    assert (quota["credits_balance"], quota["credits_has"], quota["agent_id"]) == (41906.5, 1, "head:job-a")
    assert json.loads(quota["headers"]) == HEADERS


def test_a_model_calls_full_usage_and_its_quota_headers_are_kept(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    try:
        _events(store)
        _check(store)
    finally:
        store.db.close()


def test_an_existing_console_gains_agent_identity_and_full_usage_from_the_events_it_holds(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    _events(store)
    # As a console stood before this migration: the events are there, the derived rows are not.
    store.db.executescript("""
        DROP TABLE agent_identity; DROP TABLE rate_limit_sample; DROP TABLE model_price;
        ALTER TABLE model_call DROP COLUMN duration_ms; ALTER TABLE model_call DROP COLUMN stop_reason;
        ALTER TABLE model_call DROP COLUMN thinking_level; ALTER TABLE model_call DROP COLUMN api;
        ALTER TABLE model_call DROP COLUMN cost_input_usd; ALTER TABLE model_call DROP COLUMN cost_output_usd;
        ALTER TABLE model_call DROP COLUMN cost_cache_read_usd; ALTER TABLE model_call DROP COLUMN cost_cache_write_usd;
        ALTER TABLE model_call DROP COLUMN cost_from_provider;
        DELETE FROM anosqlc_migration WHERE name LIKE '%usage_detail%';""")
    store.db.commit()
    store.db.close()
    upgraded = Store(path)
    try:
        _check(upgraded)
    finally:
        upgraded.db.close()


def test_credits_are_priced_per_model_from_the_price_table(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    try:
        _events(store)
        [row] = store.usage_credits("2026-11-28T00:00:00Z")
        # Sol: 100 credits per million uncached input, 10 per million cached, 500 per million output.
        assert (row["job_id"], row["model"], row["calls"]) == ("job-a", "gpt-6.1-sol", 1)
        assert row["credits"] == pytest.approx(1000 * 100e-6 + 50000 * 10e-6 + 200 * 500e-6)
    finally:
        store.db.close()


def test_the_console_answers_credits_by_job_and_the_latest_quota(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    try:
        _events(runtime.store)
        page = asyncio.run(
            app_module.usage_json(
                Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "scheme": "http",
                        "path": "/api/usage",
                        "query_string": b"since=2026-11-28T00:00:00Z",
                        "headers": [],
                        "path_params": {},
                    }
                )
            )
        )
        usage = json.loads(page.body)
        assert [(row["job_id"], row["calls"]) for row in usage["credits"]] == [("job-a", 1)]
        assert usage["credits_total"] == pytest.approx(0.7)
        assert (usage["quota"]["primary_used_percent"], usage["quota"]["primary_resets_at"]) == (
            78.0,
            "2026-11-29T22:13:04+00:00",
        )
    finally:
        runtime.store.db.close()


UNAVAILABLE = (
    'OpenAI API error (503): {"code":"subscription_sharing_user_unavailable","message":"The ChatGPT '
    'user is temporarily unavailable. Please try again later.","param":null,"type":"service_unavailable_error"}'
)


def _retries(store: Store) -> None:
    add_job(store, "job-b", "Job B", "goal:o/r")
    store.register_activation(activation_id="mn-1", job_id="job-b", role="mender", task_ref="span:1", tasking="Fix")
    for sequence, event in enumerate(
        [
            # One backoff that recovered on its second try, then one that gave up after three.
            {
                "type": "auto_retry_start",
                "attempt": 1,
                "maxAttempts": 3,
                "delayMs": 2000,
                "errorMessage": UNAVAILABLE,
                "recorded_at": "2026-11-29T03:33:31Z",
            },
            {
                "type": "auto_retry_start",
                "attempt": 2,
                "maxAttempts": 3,
                "delayMs": 4000,
                "errorMessage": UNAVAILABLE,
                "recorded_at": "2026-11-29T03:33:34Z",
            },
            {"type": "auto_retry_end", "success": True, "attempt": 2, "recorded_at": "2026-11-29T03:33:39Z"},
            {
                "type": "auto_retry_start",
                "attempt": 1,
                "maxAttempts": 3,
                "delayMs": 2000,
                "errorMessage": 'OpenAI API error (429): {"code":"rate_limit_exceeded"}',
                "recorded_at": "2026-11-29T03:40:00Z",
            },
            {"type": "auto_retry_end", "success": False, "attempt": 3, "recorded_at": "2026-11-29T03:40:20Z"},
        ],
        start=1,
    ):
        store.append_runner_event("mn-1", {"activation_id": "mn-1", "sequence": sequence, **event})


def _check_backpressure(store: Store) -> None:
    rows = {(row["status"], row["code"]): row for row in store.backpressure("2026-11-29T00:00:00+00:00")}
    unavailable = rows[(503, "subscription_sharing_user_unavailable")]
    assert (
        unavailable["job_id"],
        unavailable["retries"],
        unavailable["episodes"],
        unavailable["backoff_ms"],
        unavailable["recovered"],
        unavailable["gave_up"],
    ) == ("job-b", 2, 1, 6000, 1, 0)
    limited = rows[(429, "rate_limit_exceeded")]
    assert (limited["retries"], limited["episodes"], limited["recovered"], limited["gave_up"]) == (1, 1, 0, 1)


def test_the_provider_backpressure_pi_retries_through_is_kept_by_cause(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    try:
        _retries(store)
        _check_backpressure(store)
        # A failure with no status or code still has a cause: what the provider said.
        store.append_runner_event(
            "mn-1",
            {
                "activation_id": "mn-1",
                "sequence": 6,
                "type": "auto_retry_start",
                "attempt": 1,
                "maxAttempts": 3,
                "delayMs": 2000,
                "errorMessage": "Our servers are currently overloaded. Please try again later.",
                "recorded_at": "2026-11-29T03:50:00Z",
            },
        )
        causes = {row["cause"]: row["retries"] for row in store.backpressure("2026-11-29T00:00:00+00:00")}
        assert causes == {
            "subscription_sharing_user_unavailable": 2,
            "rate_limit_exceeded": 1,
            "Our servers are currently overloaded. Please try again later.": 1,
        }
    finally:
        store.db.close()


def test_an_existing_console_gains_its_backpressure_history_from_the_events_it_holds(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    _retries(store)
    store.db.executescript("""DROP TABLE provider_retry;
        DELETE FROM anosqlc_migration WHERE name LIKE '%backpressure%';""")
    store.db.commit()
    store.db.close()
    upgraded = Store(path)
    try:
        _check_backpressure(upgraded)
    finally:
        upgraded.db.close()


def test_the_console_answers_backpressure_and_a_flow_shows_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    try:
        _retries(runtime.store)
        page = asyncio.run(
            app_module.usage_json(
                Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "scheme": "http",
                        "path": "/api/usage",
                        "query_string": b"since=2026-11-28T00:00:00Z",
                        "headers": [],
                        "path_params": {},
                    }
                )
            )
        )
        usage = json.loads(page.body)
        assert {(row["status"], row["code"], row["retries"]) for row in usage["backpressure"]} == {
            (503, "subscription_sharing_user_unavailable", 2),
            (429, "rate_limit_exceeded", 1),
        }
        flow = flow_summary(runtime.store, "job-b", [], now=datetime(2026, 11, 29, 4, tzinfo=timezone.utc))
        assert (flow["retries"], flow["backoff_s"]) == (3, 8)
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("titled", [False, True])
def test_native_compaction_usage_is_charged_once_without_changing_the_chat_model(tmp_path, monkeypatch, titled):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    store = runtime.store
    try:
        add_job(store, "job-a", "Job A", "goal:o/r")
        store.q.insert_conversation(id="job-a", job_id="job-a", project="", forge="", mode="interactive", launch=None)
        store.db.commit()
        sid = "sv-1"
        store.register_activation(
            activation_id=sid, job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Coordinate"
        )
        journal = EventJournal(runner_journal_path(tmp_path / sid), sid)
        path = tmp_path / "time_pi-id.jsonl"
        header = json.dumps({"type": "session", "id": "pi-id"}) + "\n"
        billed_model = "gpt-6.1-sol" if titled else "other-chat-model"
        entry = {
            "type": "compaction",
            "id": "compacted",
            "parentId": None,
            "timestamp": "2026-11-29T00:00:00Z",
            "summary": "Title: Native title" if titled else "Unstructured summary",
            "usage": {**MESSAGE["usage"], "cacheWrite": 15, "totalTokens": 51215},
            **({"provider": "openai", "model": billed_model} if titled else {}),
        }
        path.write_text(header + json.dumps(entry) + "\n")
        store.append_runner_event(
            sid,
            journal.append(
                {
                    "type": "runner_ready",
                    "pi": {"model": {"provider": "other-provider", "id": "other-chat-model", "contextWindow": 200000}},
                    "native_summaries": True,
                    "transcript": {"path": str(path), "native_session_id": "pi-id", "start_offset": len(header)},
                }
            ),
        )
        store.append_runner_event(sid, journal.append({"type": "agent_start", "causal_command_id": "work"}))
        fence = journal.append(
            {
                "type": "native_progress",
                "native_through": path.stat().st_size,
                "native_anchor": {"entry_id": entry["id"]},
            }
        )
        assert store.append_runner_event(sid, fence)
        assert not store.append_runner_event(sid, fence)
        cursor = store.q.native_transcript_summary_cursors(activation_id=sid).fetchone()
        # Re-scan the native bytes, not just the journal event: the summary receipt is independent.
        store.q.advance_native_transcript_summary(
            activation_id=sid, segment_id=cursor.segment_id, next_offset=len(header)
        )
        store.db.commit()
        assert store.summarize_exited_transcript(sid)

        [call] = store.uq.model_calls_for_activation(activation_id=sid).fetchall()
        assert call.response_id == f"compaction:{cursor.segment_id}:{entry['id']}"
        assert (call.stop_reason, call.provider, call.model) == (
            "compaction",
            "openai" if titled else "other-provider",
            billed_model,
        )
        assert (
            call.input_tokens,
            call.output_tokens,
            call.cache_read_tokens,
            call.cache_write_tokens,
            call.reasoning_tokens,
            call.total_tokens,
        ) == (1000, 200, 50000, 15, 80, 51215)
        assert (
            call.cost_usd,
            call.cost_input_usd,
            call.cost_output_usd,
            call.cost_cache_read_usd,
            call.cost_cache_write_usd,
            call.cost_from_provider,
        ) == (0.011, 0.002, 0.004, 0.005, 0, 0)
        assert store.job("job-a")["title"] == ("Native title" if titled else "Job A")
        assert store.latest_chat_model(sid)["model"] == "other-chat-model"
        assert store.context_estimate(sid) is None
        assert store.envelopes.usage(input_cause(sid, "work"))["model_calls"] == 1
        assert store.activation_usage(sid)["cost_usd"] == 0.011
        page = asyncio.run(
            app_module.usage_json(
                Request(
                    {
                        "type": "http",
                        "path": "/api/usage",
                        "query_string": b"since=2026-11-28T00:00:00Z",
                    }
                )
            )
        )
        [row] = json.loads(page.body)["credits"]
        assert (row["model"], row["calls"], row["input_tokens"], row["output_tokens"]) == (billed_model, 1, 1000, 200)
        assert row["credits"] == (pytest.approx(0.7) if titled else None)
    finally:
        store.db.close()


def test_native_summary_replay_across_web_restart_and_a_legacy_to_native_resume(tmp_path, monkeypatch):
    roots = tmp_path / "activations"
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(roots))
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    store = runtime.store
    _events(store)  # One pre-upgrade runner's usage and quota, already accounted for.
    store.q.insert_conversation(id="job-a", job_id="job-a", project="", forge="", mode="interactive", launch=None)
    store.db.commit()
    path = roots / "sv-1" / "pi-session" / "time_pi-id.jsonl"
    path.parent.mkdir(parents=True)

    def line(entry):
        return json.dumps(entry).encode() + b"\n"

    def message(entry_id, parent_id, content):
        return {"type": "message", "id": entry_id, "parentId": parent_id, "message": content}

    prior = {**MESSAGE, "content": [{"type": "text", "text": "previous body"}]}
    path.write_bytes(line({"type": "session", "id": "pi-id"}) + line(message("a", None, prior)))
    boundary = path.stat().st_size
    sid = "sv-2"
    store.register_activation(
        activation_id=sid, job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Resume"
    )
    journal = EventJournal(runner_journal_path(roots / sid), sid)
    assert journal.compact
    journal.append(
        {
            "type": "runner_ready",
            "native_summaries": True,
            "transcript": {
                "path": str(path),
                "native_session_id": "pi-id",
                "start_offset": boundary,
            },
        }
    )
    journal.append({"type": "agent_named", "name": "head:job-a", "agent_id": "head:job-a"})
    journal.append({"type": "owner_message", "command_id": "next", "message": "never mirror this prompt"})
    journal.append({"type": "agent_start", "causal_command_id": "next"})
    assistant = {**MESSAGE, "responseId": "resp-2", "content": [{"type": "text", "text": "never mirror this reply"}]}
    result = {"role": "toolResult", "toolName": "read", "toolCallId": "call", "content": "never mirror this result"}
    with path.open("ab") as stream:
        stream.write(line(message("b", "a", assistant)))
        stream.write(line(message("c", "b", result)))
        stream.write(
            line(
                {
                    "type": "custom",
                    "id": "d",
                    "parentId": "c",
                    "customType": "firestorm_rate_limit",
                    "data": {"headers": HEADERS, "status": 200},
                }
            )
        )
        stream.write(b'{"type":"compaction","id":"e","parentId":"d","summary":"Title: Native title')
    first_end = complete_offset(path)
    # Another reader can build the sidecar first. It must not acknowledge accounting.
    with TranscriptStore(path, pi_session_id="pi-id").snapshot() as view:
        assert view.committed_bytes == first_end
        assert view.entry_count == 5
    fence = journal.append(
        {"type": "turn_end", "native_through": first_end, "native_anchor": {"tool_call_id": "call"}}, durable=True
    )
    runtime.prepare_transcript([sid])
    assert store.activation_usage(sid)["input"] == 1000
    assert store.job("job-a")["title"] != "Native title"
    store.db.close()  # Web exits before handling the next fence; the runner keeps its lifecycle log.
    with path.open("ab") as stream:
        stream.write(b'\\nNever mirror this summary"}\n')
        # The native writer is already ahead of the RPC consumer, even though
        # the next turn's lifecycle has not been observed yet.
        stream.write(line(message("f", "e", {**assistant, "responseId": "next-response"})))
    journal.append({"type": "agent_settled", "native_through": path.stat().st_size}, durable=True)
    runtime = Runtime()
    try:
        runtime.prepare_transcript([sid])
        store = runtime.store
        assert not store.append_runner_event(sid, fence)  # Reconnect can redeliver a previously acknowledged fence.
        assert store.activation_usage(sid)["input"] == 1000
        assert store.envelopes.usage(input_cause(sid, "next"))["model_calls"] == 1
        assert store.job("job-a")["title"] == "Native title"
        assert store.tool_activity_snapshot(sid)["count"] == 1
        [call] = store.uq.model_calls_for_activation(activation_id=sid).fetchall()
        assert (call.response_id, call.duration_ms, call.cost_input_usd) == ("resp-2", 4210, 0.002)
        assert (
            store.db.execute("SELECT COUNT(*) FROM rate_limit_sample WHERE activation_id = ?", (sid,)).fetchone()[0]
            == 1
        )
        assert store.db.execute("SELECT COUNT(*) FROM transcript_summary").fetchone()[0] == 4
        assert "never mirror" not in json.dumps(store.events(sid)).lower()
        assert "never mirror" not in journal.path.read_text()
        assert not (journal.path.parent / "events.jsonl").exists()

        journal.append({"type": "agent_start", "causal_command_id": "other-turn"})
        runtime.prepare_transcript([sid])
        # The runner died before emitting this turn's end. A new activation
        # closes and drains the predecessor slice, without counting its bytes.
        next_id = "sv-3"
        store.register_activation(
            activation_id=next_id,
            job_id="job-a",
            role="supervisor",
            task_ref="goal:job-a",
            tasking="Resume again",
        )
        next_journal = EventJournal(runner_journal_path(roots / next_id), next_id)
        next_journal.append(
            {
                "type": "runner_ready",
                "native_summaries": True,
                "transcript": {
                    "path": str(path),
                    "native_session_id": "pi-id",
                    "start_offset": path.stat().st_size,
                },
            }
        )
        runtime.prepare_transcript([next_id])
        assert store.activation_usage(sid)["input"] == 2000
        assert store.activation_usage(next_id)["input"] == 0
        assert store.envelopes.usage(input_cause(sid, "other-turn"))["model_calls"] == 1
    finally:
        runtime.store.db.close()


@pytest.mark.parametrize("successor_kind", ["none", "legacy", "compact", "pending-ready"])
def test_discovery_fences_ungraceful_retirement_at_successor_start(tmp_path, monkeypatch, successor_kind):
    roots = tmp_path / "activations"
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(roots))
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    store = runtime.store
    predecessor, successor = "sv-1", "sv-2"
    path = roots / predecessor / "pi-session" / "time_pi-id.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"type": "session", "id": "pi-id"}) + "\n")

    def register(sid):
        store.register_activation(
            activation_id=sid, job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Resume"
        )

    def ready(journal, start):
        journal.append(
            {
                "type": "runner_ready",
                "native_summaries": journal.compact,
                "transcript": {"path": str(path), "native_session_id": "pi-id", "start_offset": start},
            }
        )

    def write_call(response_id, tokens):
        message = {**MESSAGE, "responseId": response_id, "usage": {**MESSAGE["usage"], "input": tokens}}
        with path.open("a") as stream:
            stream.write(json.dumps({"type": "message", "id": response_id, "message": message}) + "\n")
        return message

    try:
        add_job(store, "job-a", "Job A", "goal:o/r")
        register(predecessor)
        old = EventJournal(roots / predecessor / "lifecycle.jsonl", predecessor)
        started = old.append({"type": "runner_started"})
        marker = driver_directory(roots, predecessor) / "birth.json"
        write_birth_marker(marker, activation_id=predecessor, runner_sequence=started["sequence"])
        monkeypatch.setattr(app_module, "runner_pid_absent", lambda _pid: True)
        ready(old, 0)
        asyncio.run(runtime._reconcile_runners())
        assert runtime._running_runners == {predecessor}
        write_call("unfinished-turn", 1000)  # No final journal receipt from the dead Pi.
        boundary = path.stat().st_size
        store.set_session_status(predecessor, "archived")

        if successor_kind != "none":
            register(successor)
            if successor_kind == "pending-ready":
                # Dispatch has registered the replacement but hasn't yet published
                # a usable boundary. The predecessor's open slice isn't proof of ownership.
                asyncio.run(runtime._reconcile_runners())
                assert runtime._retiring_runners == {predecessor}
                assert store.activation_usage(predecessor)["input"] == 0
            name = "events.jsonl" if successor_kind == "legacy" else "lifecycle.jsonl"
            next_journal = EventJournal(roots / successor / name, successor)
            ready(next_journal, boundary)
            message = write_call("replacement-turn", 2000)
            if next_journal.compact:
                next_journal.append(
                    {
                        "type": "turn_end",
                        "native_through": path.stat().st_size,
                        "native_anchor": {"response_id": "replacement-turn"},
                    }
                )
                if successor_kind == "compact":
                    # Reconciliation must use the recorded boundary without waiting for RPC.
                    for socket in ("control.sock", "events.sock"):
                        (roots / successor / socket).touch()
            else:
                next_journal.append({"type": "message_end", "message": message})
            assert not store.q.activation_transcript_slices(activation_id=successor).fetchone()

        asyncio.run(runtime._reconcile_runners())
        assert store.activation_usage(predecessor)["input"] == 1000
        assert runtime._retiring_runners == set()
        if successor_kind != "none":
            assert store.activation_usage(successor)["input"] == 2000
            [prior_slice] = store.q.activation_transcript_slices(activation_id=predecessor).fetchall()
            [next_slice] = store.q.activation_transcript_slices(activation_id=successor).fetchall()
            assert prior_slice.end_offset == next_slice.start_offset == boundary
    finally:
        store.db.close()


@pytest.mark.parametrize(
    "mode", ["first-upgrade", "rollback", "retired", "handoff", "legacy-successor", "compact-successor"]
)
def test_recover_native_summaries_for_phase_two_acknowledgments(tmp_path, monkeypatch, mode):
    roots = tmp_path / "activations"
    monkeypatch.setenv("FIRESTORM_RUNNER_ROOT", str(roots))
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    store = runtime.store
    add_job(store, "job-a", "Job A", "goal:o/r")
    store.q.insert_conversation(id="job-a", job_id="job-a", project="", forge="", mode="interactive", launch=None)
    store.db.commit()
    sid = "sv-2"
    successor = "sv-3"
    handoff_during_rollback = mode in {"legacy-successor", "compact-successor"}
    handoff = mode == "handoff" or handoff_during_rollback
    store.register_activation(
        activation_id=sid, job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Resume"
    )
    path = roots / sid / "pi-session" / "time_pi-id.jsonl"
    path.parent.mkdir(parents=True)

    def write(entry):
        with path.open("ab") as stream:
            stream.write(json.dumps(entry).encode() + b"\n")
            return stream.tell()

    def assistant(response):
        return write({"type": "message", "id": response, "message": {**MESSAGE, "responseId": response}})

    write({"type": "session", "id": "pi-id"})
    start = assistant("pre-resume")  # Not this activation's usage.
    journal = EventJournal(runner_journal_path(roots / sid), sid)
    metadata = {"path": str(path), "native_session_id": "pi-id", "start_offset": start}
    ready = journal.append({"type": "runner_ready", "transcript": metadata, "native_summaries": True})

    def phase_two_ack(record):
        # Phase 2 registers/ends the slice and observes the receipt, but stores
        # the host's sampled offset unchanged and has no summary cursor logic.
        activation = record["activation_id"]
        with store.q.transaction(mode="IMMEDIATE") as tx:
            kind = record["type"]
            if kind == "runner_ready":
                # Use Phase 2's slice writes, not the current registration path:
                # neither side of an old handoff can recover accounting yet.
                start_offset = record["transcript"]["start_offset"]
                if not tx.transcript_segment_by_path(path=str(path)):
                    tx.insert_transcript_segment(
                        segment_id="segment",
                        session_id=activation,
                        harness="pi",
                        native_session_id="pi-id",
                        path=str(path),
                    )
                tx.insert_activation_transcript_slice(
                    activation_id=activation, segment_id="segment", start_offset=start_offset, end_offset=None
                )
                tx.close_previous_transcript_slices(
                    activation_id=activation, segment_id="segment", start_offset=start_offset
                )
            elif kind == "runner_stopped":
                store._finish_native_slice(tx, activation, record)
            body = {"runner_sequence": record["sequence"], **record}
            tx.insert_event(job_id="job-a", session_id=activation, kind=kind, body=json.dumps(body))
            store.envelopes.observe(activation, record, resident=True)
            tx.advance_runner_cursor(
                id=activation,
                runner_cursor=record["sequence"],
                first_output_at=None,
                clear_first_output=False,
            )

    def old(kind, **body):
        receipt = journal.append({"type": kind, **body})
        phase_two_ack(receipt)
        return receipt["sequence"]

    prior = 0
    if mode == "rollback":
        store.append_runner_event(sid, ready)
        end = assistant("before-rollback")
        store.append_runner_event(
            sid,
            journal.append(
                {
                    "type": "turn_end",
                    "native_anchor": {"response_id": "before-rollback"},
                    "native_through": end,
                }
            ),
        )
        prior = 1
    else:
        phase_two_ack(ready)
        assert store.q.native_transcript_summary_cursors(activation_id=sid).fetchone() is None

    old("agent_start", causal_command_id="during-rollback")
    assistant("rollback-call")
    write(
        {"type": "message", "id": "result", "message": {"role": "toolResult", "toolCallId": "call", "toolName": "read"}}
    )
    write({"type": "custom", "id": "quota", "customType": "firestorm_rate_limit", "data": {"headers": HEADERS}})
    end = write({"type": "compaction", "id": "compact", "summary": "Title: Recovered title"})
    later = assistant("after-rollback")  # The host's sample may run past the acknowledged anchor.
    old("turn_end", native_through=later, native_anchor={"tool_call_id": "call"})
    settled_seq = old("agent_settled", native_through=later)
    if mode == "retired" or handoff:
        cursor = old("runner_stopped", native_through=end, transcript_end_offset=end)
    else:
        cursor = old("agent_start", causal_command_id="after-upgrade")
    if handoff_during_rollback:
        store.set_session_status(sid, "archived")
        store.register_activation(
            activation_id=successor, job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Successor"
        )
        (roots / successor).mkdir()
        compact = mode == "compact-successor"
        successor_journal = EventJournal(
            roots / successor / ("lifecycle.jsonl" if compact else "events.jsonl"), successor
        )
        ready_body = {"type": "runner_ready", "transcript": {**metadata, "start_offset": end}}
        if compact:
            ready_body["native_summaries"] = True
        phase_two_ack(successor_journal.append(ready_body))
        assert store.activation_usage(sid)["input"] == 0
    store.db.close()

    runtime = Runtime()
    store = runtime.store
    try:
        if handoff_during_rollback:
            # Re-upgrade discovers only the running successor. Do not prepare
            # the archived predecessor's history before checking its accounting.
            if mode == "compact-successor":
                # Stale sockets must not block recovery from the registered slice.
                for name in ("control.sock", "events.sock"):
                    (roots / successor / name).touch()

            async def discover_twice():
                for _ in range(2):
                    await runtime._reconcile_runners()
                    await asyncio.gather(*runtime.runner_polls.values())

            asyncio.run(discover_twice())
            assert runtime._running_runners == {successor}
            assert store.console_session(sid)["status"] == "archived"
            assert store.console_session(successor)["runner_cursor"] == 1
            [next_slice] = store.q.activation_transcript_slices(activation_id=successor).fetchall()
            assert (next_slice.start_offset, next_slice.end_offset) == (end, None)
            assert store.activation_usage(successor)["input"] == 0
        elif mode == "handoff":
            # The successor can be discovered first. Its start also fences the
            # predecessor and must not cause those bytes to be lost or rebilled.
            store.register_activation(
                activation_id="sv-3",
                job_id="job-a",
                role="supervisor",
                task_ref="goal:job-a",
                tasking="Successor",
            )
            store.append_runner_event(
                "sv-3",
                {
                    **ready,
                    "activation_id": "sv-3",
                    "transcript": {**metadata, "start_offset": end},
                },
            )
            assert store.activation_usage("sv-3")["input"] == 0
        elif mode == "first-upgrade":
            # The next receipt may arrive over the socket before disk recovery.
            store.append_runner_event(
                sid,
                journal.append(
                    {
                        "type": "turn_end",
                        "native_anchor": {"response_id": "after-rollback"},
                        "native_through": later,
                    }
                ),
            )
            cursor += 1
        else:
            # No new records: the old web already advanced the replay cursor.
            runtime.prepare_transcript([sid])
        if not handoff_during_rollback:
            runtime.prepare_transcript([sid])
        assert store.console_session(sid)["runner_cursor"] == cursor
        extra = int(mode == "first-upgrade")
        assert store.activation_usage(sid)["input"] == 1000 * (prior + 1 + extra)
        assert store.envelopes.usage(input_cause(sid, "during-rollback"))["model_calls"] == 1
        if extra:
            assert store.envelopes.usage(input_cause(sid, "after-upgrade"))["model_calls"] == 1
        # An old head's compaction must not change its successor's title.
        assert store.job("job-a")["title"] == ("Job A" if handoff else "Recovered title")
        assert store.tool_activity_snapshot(sid)["count"] == 1
        assert (
            store.db.execute("SELECT COUNT(*) FROM rate_limit_sample WHERE activation_id = ?", (sid,)).fetchone()[0]
            == 1
        )
        assert store.q.native_settled_fence(session_id=sid, through=settled_seq).end_offset == end
        [slice_] = store.q.activation_transcript_slices(activation_id=sid).fetchall()
        assert (slice_.start_offset, slice_.end_offset) == (start, end if mode == "retired" or handoff else None)
    finally:
        store.db.close()
