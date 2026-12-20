"""Bounded console history and live event projections."""

from __future__ import annotations

import json
from pathlib import Path

from job_fixtures import add_job

from firestorm.session_transcript import forward, history, native_point, native_slices
from firestorm.store import Store


def test_large_reasoning_metadata_does_not_hide_an_agent_reply(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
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
    narration = {"type": "thinking", "thinking": "Summary"}
    assert recovered["message"] == {"role": "assistant", "content": [narration, reply], "stopReason": "stop"}
    assert store.console_event_detail("sv1", recovered["seq"])["message"] == saved
    assert oversized["type"] == "large_event"


def test_the_console_shows_an_agents_thinking_without_its_signature(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    signed = {
        "type": "thinking",
        "thinking": "**Checking the fixtures**",
        "thinkingSignature": '{"encrypted_content":"x"}',
    }
    call = {"type": "toolCall", "id": "call-1", "name": "read", "arguments": {"path": "a.md"}}
    saved = {"role": "assistant", "content": [signed, call], "stopReason": "toolUse"}
    store.append("sv1", "sv-x", "message_end", {"message": saved})
    # Thinking alone, with nothing said or done, is still an entry; a block with no narration is not.
    alone = {
        "role": "assistant",
        "content": [{"type": "thinking", "thinking": "**Waiting on CI**"}],
        "stopReason": "stop",
    }
    store.append("sv1", "sv-x", "message_end", {"message": alone})
    # Pi puts a placeholder where Anthropic redacted the thinking, and flags the block.
    redacted = {"type": "thinking", "thinking": "[Reasoning redacted]", "redacted": True}
    blank = {"role": "assistant", "content": [{"type": "thinking", "thinking": " "}, redacted]}
    store.append("sv1", "sv-x", "message_end", {"message": blank})

    shown, thought = store.console_events_page("sv1")["items"]
    assert shown["message"]["content"] == [{"type": "thinking", "thinking": "**Checking the fixtures**"}, call]
    assert thought["message"] == alone
    assert len(store.console_events_after("sv1", 0)) == 3  # the live feed sends every event; the pane skips the blank
    assert store.console_event_detail("sv1", shown["seq"])["message"] == saved


def test_thinking_too_long_to_send_gives_way_to_the_reply(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    reply = {"type": "text", "text": "Retrying the shard."}
    rambling = {"type": "thinking", "thinking": "The flake recurs. " * 5_000}
    store.append("sv1", "sv-x", "message_end", {"message": {"role": "assistant", "content": [rambling, reply]}})

    (shown,) = store.console_events_page("sv1")["items"]
    assert shown["type"] == "message_end"
    assert shown["message"]["content"] == [reply]


def test_a_tool_call_with_a_large_result_still_says_which_call_it_ended(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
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
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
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


def _native_slice(store: Store, path: Path, sid: str, *entries: tuple[str, dict]) -> None:
    """A registered Pi transcript for the session: each entry a (timestamp, message)."""
    lines = [{"type": "session", "id": "pi-id", "version": 3}]
    lines += [{"type": "message", "id": str(i), "timestamp": at, "message": m} for i, (at, m) in enumerate(entries)]
    path.write_bytes(b"".join(json.dumps(line).encode() + b"\n" for line in lines))
    store.q.insert_transcript_segment(
        segment_id="pi", session_id=sid, harness="pi", native_session_id="pi-id", path=str(path)
    )
    store.q.insert_activation_transcript_slice(activation_id=sid, segment_id="pi", start_offset=0, end_offset=None)
    store.db.commit()


def test_a_native_sessions_thinking_shows_as_the_feed_shows_it_and_ahead_of_its_call(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    signed = {"type": "thinking", "thinking": "**Writing the fixture**", "thinkingSignature": "s" * 10_000}
    write = {"type": "toolCall", "id": "c1", "name": "write", "arguments": {"path": "f.txt", "content": "x" * 60_000}}
    turn = {"role": "assistant", "content": [signed, write], "stopReason": "toolUse"}
    _native_slice(
        store,
        tmp_path / "pi.jsonl",
        "sv1",
        ("2026-12-20T10:00:00+00:00", {"role": "user", "content": "Write the fixture."}),
        ("2026-12-20T10:00:05+00:00", turn),
    )
    # The runner records the call's start just after Pi commits the message that made it.
    store.append(
        "sv1",
        "sv-x",
        "tool_execution_start",
        {"toolCallId": "c1", "toolName": "write", "recorded_at": "2026-12-20T10:00:05+00:00"},
    )
    store.append(
        "sv1",
        "sv-x",
        "tool_execution_end",
        {"toolCallId": "c1", "toolName": "write", "recorded_at": "2026-12-20T10:00:06+00:00"},
    )

    live = forward(store, "sv1", 0, -1)["items"]
    shown = [(item["type"], item.get("message", {}).get("role")) for item in live]
    assert shown == [
        ("message_end", "user"),
        ("message_end", "assistant"),
        ("tool_execution_start", None),
        ("tool_execution_end", None),
    ], "one poll with the message and its call draws the message, and so its thought, first"
    assert [item["seq"] for item in history(store, ["sv1"])["items"]] == [item["seq"] for item in live]
    # Too large whole, it fits once the signature goes: the thought and the call show, not a placeholder.
    assert live[1]["message"]["content"] == [{"type": "thinking", "thinking": "**Writing the fixture**"}, write]
    assert native_point(native_slices(store, ["sv1"]), live[1]["seq"])["message"] == turn


def test_a_native_turn_is_measured_as_the_utf8_the_console_is_sent(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "sv-x", "Supervisor", "goal:o/r")
    store.register_activation(activation_id="sv1", job_id="sv-x", role="supervisor", task_ref="goal:sv-x", tasking="t")
    # About 36 KiB of UTF-8, but twice the budget as ASCII escapes.
    write = {"type": "toolCall", "id": "c1", "name": "write", "arguments": {"path": "zh.md", "content": "界" * 12_000}}
    turn = {"role": "assistant", "content": [write], "stopReason": "toolUse"}
    _native_slice(store, tmp_path / "pi.jsonl", "sv1", ("2026-12-20T10:00:00+00:00", turn))

    (shown,) = forward(store, "sv1", 0, -1)["items"]
    assert shown["type"] == "message_end"
    assert shown["message"] == turn
