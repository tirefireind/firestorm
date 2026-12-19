"""A running session's activity says since when the agent has been working: from the first
`agent_start` after it last settled, through tool calls and retries, until `agent_settled`."""

from __future__ import annotations

from pathlib import Path

from job_fixtures import add_job

from firestorm.store import Store


def _store(tmp_path: Path) -> Store:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "job-a", "Job A", "goal:test")
    store.register_activation(
        activation_id="agent-1", job_id="job-a", role="supervisor", task_ref="goal:job-a", tasking="Work"
    )
    return store


def _emit(store: Store, kind: str, at: str, **body) -> None:
    store.append("agent-1", "job-a", kind, {"type": kind, "recorded_at": at, **body})


def test_the_clock_runs_from_the_first_start_through_tools_and_retries_until_settled(tmp_path: Path) -> None:
    store = _store(tmp_path)
    try:
        assert "since" not in store.session_activity("agent-1", "running")
        _emit(store, "agent_start", "2026-11-28T22:00:00Z")
        _emit(store, "tool_execution_start", "2026-11-28T22:00:05Z", toolName="bash")
        activity = store.session_activity("agent-1", "running")
        assert activity["label"] == "Running bash" and activity["since"] == "2026-11-28T22:00:00Z"
        _emit(store, "tool_execution_end", "2026-11-28T22:01:00Z", toolName="bash")
        _emit(store, "agent_end", "2026-11-28T22:01:30Z", willRetry=True)
        _emit(store, "agent_start", "2026-11-28T22:01:31Z")  # A retry continues the same stretch.
        assert store.session_activity("agent-1", "running")["since"] == "2026-11-28T22:00:00Z"
        _emit(store, "agent_settled", "2026-11-28T22:02:00Z")
        settled = store.session_activity("agent-1", "running")
        assert settled["phase"] == "idle" and "since" not in settled
        _emit(store, "agent_start", "2026-11-28T22:10:00Z")  # The next turn starts its own clock.
        assert store.session_activity("agent-1", "running")["since"] == "2026-11-28T22:10:00Z"
    finally:
        store.db.close()
