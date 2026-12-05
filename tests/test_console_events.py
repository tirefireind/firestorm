"""Bounded console history and live event projections."""

from __future__ import annotations

from pathlib import Path

from firestorm.store import Store


def test_large_reasoning_metadata_does_not_hide_an_agent_reply(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    store.register_job("sv-x", "Supervisor", "goal:o/r", chart="supervise")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    reasoning = {"type": "thinking", "thinking": "Summary", "thinkingSignature": "x" * 80_000}
    reply = {"type": "text", "text": "Six more agents can start now."}
    saved = {"role": "assistant", "content": [reasoning, reply], "stopReason": "stop"}
    store.append("sv1", "sv-x", "message_end", {"message": saved})
    store.append(
        "sv1",
        "sv-x",
        "message_end",
        {
            "message": {"role": "assistant", "content": [{"type": "text", "text": "x" * 80_000}]},
        },
    )

    recovered, oversized = store.console_events_page("sv1")["items"]
    assert store.console_events_after("sv1", 0) == [recovered, oversized]
    assert recovered["type"] == "message_end"
    assert recovered["message"] == {"role": "assistant", "content": [reply], "stopReason": "stop"}
    assert store.console_event_detail("sv1", recovered["seq"])["message"] == saved
    assert oversized["type"] == "large_event"


def test_a_tool_call_with_a_large_result_still_says_which_call_it_ended(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    store.register_job("sv-x", "Supervisor", "goal:o/r", chart="supervise")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    store.append("sv1", "sv-x", "tool_execution_start", {"toolCallId": "call-1", "toolName": "firestorm_look"})
    store.append(
        "sv1",
        "sv-x",
        "tool_execution_end",
        {"toolCallId": "call-1", "toolName": "firestorm_look", "result": "x" * 100_000, "isError": False},
    )
    start, end = store.console_events_after("sv1", 0)
    # Too large to send whole, so the feed sends a placeholder; it still names the call it ended.
    assert (end["type"], end["original_type"]) == ("large_event", "tool_execution_end")
    assert (end["toolCallId"], end["toolName"]) == ("call-1", "firestorm_look")
    assert store.tool_activity_snapshot("sv1")["pending"] == []


def test_tool_count_survives_the_agents_reply_and_pending_calls_clear_when_the_turn_stops(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    store.register_job("sv-x", "Supervisor", "goal:o/r", chart="supervise")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    store.append("sv1", "sv-x", "message_end", {"message": {"role": "user", "content": "Run the checks."}})
    store.append("sv1", "sv-x", "tool_execution_start", {"toolCallId": "call1", "toolName": "read"})
    store.append("sv1", "sv-x", "tool_execution_end", {"toolCallId": "call1", "toolName": "read"})
    store.append(
        "sv1",
        "sv-x",
        "message_end",
        {"message": {"role": "assistant", "content": [{"type": "text", "text": "I read the test plan."}]}},
    )
    assert store.tool_activity_snapshot("sv1")["count"] == 1
    store.append("sv1", "sv-x", "tool_execution_start", {"toolCallId": "call2", "toolName": "bash"})
    working = store.tool_activity_snapshot("sv1")
    assert working["count"] == 2 and [item["name"] for item in working["pending"]] == ["bash"]
    store.append("sv1", "sv-x", "agent_settled", {})
    settled = store.tool_activity_snapshot("sv1")
    assert settled["count"] == 2 and settled["pending"] == []
    store.append("sv1", "sv-x", "message_end", {"message": {"role": "user", "content": "Thanks."}})
    assert store.tool_activity_snapshot("sv1")["count"] == 0
