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
from firestorm.flow_page import flow_summary
from firestorm.store import Store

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
    row = store.session("sv-1")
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
