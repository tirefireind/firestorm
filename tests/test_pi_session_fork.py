import json
import stat
import uuid
from pathlib import Path

import pytest

from firestorm.runtime.pi_session_fork import fork_pi_session


HEADER = {"type": "session", "version": 3, "id": "old", "cwd": "/host/slot", "timestamp": "2026-01-01"}


def message(entry_id, parent, role, content, **fields):
    return {
        "type": "message", "id": entry_id, "parentId": parent,
        "message": {"role": role, "content": content, **fields},
    }


def call(call_id):
    return {"type": "toolCall", "id": call_id, "name": "read", "arguments": {"path": ["/host/slot/a"]}}


OPENING = message("u", None, "user", [
    {"type": "text", "text": "first instruction"},
    {"type": "image", "data": "opaque", "mimeType": "image/png"},
    {"type": "text", "text": "second instruction"},
])
CALLS = message("a", "u", "assistant", [call("first"), call("second")])
RESULTS = [
    message("r2", "a", "toolResult", [{"type": "text", "text": "read /host/slot/b"}], toolCallId="second"),
    message("r1", "r2", "toolResult", [{"type": "text", "text": "read /host/slot/a"}], toolCallId="first"),
]
ANSWER = message("b", "r1", "assistant", [{"type": "text", "text": "answer"}])


def write_transcript(path, *entries):
    path.write_text("\n".join(json.dumps(entry) for entry in entries) + "\n\n  \n")


def read_transcript(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.mark.parametrize(("cut", "entries"), [(1, [OPENING, CALLS, *RESULTS]), (2, [OPENING, CALLS, *RESULTS, ANSWER])])
def test_exact_turn_includes_all_matching_results(tmp_path, cut, entries):
    source, dest = tmp_path / "source.jsonl", tmp_path / "fork.jsonl"
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, ANSWER, message("next", "b", "user", "next"))
    before = source.read_bytes()
    dest.write_text("replaced")
    dest.chmod(0o644)
    session = fork_pi_session(source, dest, cut_turn=cut)
    assert uuid.UUID(session).version == 4 and session != HEADER["id"]
    assert read_transcript(dest) == [{**HEADER, "id": session}, *entries]
    assert stat.S_IMODE(dest.stat().st_mode) == 0o600
    assert set(tmp_path.iterdir()) == {source, dest}
    assert source.read_bytes() == before


def test_fork_reads_only_the_certified_tool_complete_prefix(tmp_path):
    source, dest = tmp_path / "source", tmp_path / "dest"
    prefix = b"".join((json.dumps(entry) + "\n").encode() for entry in (HEADER, OPENING, CALLS, *RESULTS))
    source.write_bytes(prefix + b"late bytes after the fence\n")
    fork_pi_session(source, dest, source_end_offset=len(prefix))
    assert read_transcript(dest)[1:] == [OPENING, CALLS, *RESULTS]
    for offset in (len(prefix) - 1, len(source.read_bytes()) + 1):
        with pytest.raises(ValueError, match="committed JSONL offset|invalid Pi JSON"):
            fork_pi_session(source, dest, source_end_offset=offset)
    assert read_transcript(dest)[1:] == [OPENING, CALLS, *RESULTS]


def test_fork_uses_the_active_branch_and_rewrites_only_payloads(tmp_path):
    source, first, second = (tmp_path / name for name in ("source", "first", "second"))
    discarded = message("other", "u", "assistant", [{"type": "text", "text": "unrelated branch"}])
    lookalike = {**CALLS, "message": {**CALLS["message"], "content": [
        {**call("first"), "arguments": {"/host/slot": ["/host/slot/a", "/host/slot/special/z", 8]}},
        call("second"),
    ]}}
    write_transcript(source, HEADER, OPENING, discarded, lookalike, *RESULTS)
    opts = dict(
        rewrite_opening_user="new /workspace prompt",
        canonical_cwd="/workspace",
        redact_paths=(("/host/slot", "/workspace"), ("/host/slot/special", "/special")),
    )
    first_id = fork_pi_session(source, first, **opts)
    second_id = fork_pi_session(source, second, **opts)
    assert first_id != second_id
    header, *branch = read_transcript(first)
    assert header == {**HEADER, "id": first_id, "cwd": "/workspace"}
    assert read_transcript(second)[1:] == branch
    assert [(entry["id"], entry["parentId"]) for entry in branch] == [
        (entry["id"], entry["parentId"]) for entry in (OPENING, CALLS, *RESULTS)
    ]
    opening, assistant, r2, _r1 = [entry["message"] for entry in branch]
    assert opening["content"] == [{"type": "text", "text": "new /workspace prompt"}, OPENING["message"]["content"][1]]
    assert assistant["content"][0]["arguments"] == {"/host/slot": ["/workspace/a", "/special/z", 8]}
    assert r2["content"][0]["text"] == "read /workspace/b"


@pytest.mark.parametrize("tail", [
    [message("hang", "r1", "assistant", [call("missing"), call("returns")]),
     message("partial", "hang", "toolResult", [], toolCallId="returns")],
    [message("orphan", "r1", "toolResult", [], toolCallId="unknown")],
    [message("next", "r1", "user", "waiting")],
])
def test_latest_complete_prefix_rolls_back_the_whole_incomplete_batch(tmp_path, tail):
    source, dest = tmp_path / "source", tmp_path / "dest"
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, *tail)
    fork_pi_session(source, dest)
    assert read_transcript(dest)[1:] == [OPENING, CALLS, *RESULTS]
    with pytest.raises(ValueError, match="turn 2 is absent or incomplete"):
        fork_pi_session(source, dest, cut_turn=2)


@pytest.mark.parametrize("stop_reason", ["error", "aborted"])
@pytest.mark.parametrize("has_tools", [False, True], ids=["reply", "tool-batch"])
def test_failed_reply_is_not_a_completed_turn(tmp_path, stop_reason, has_tools):
    source, dest = tmp_path / "source", tmp_path / "dest"
    failed = message("bad", "b", "assistant", [call("partial")] if has_tools else [], stopReason=stop_reason)
    tail = [failed]
    if has_tools:
        tail.append(message("late", "bad", "toolResult", [], toolCallId="partial"))
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, ANSWER, *tail)
    fork_pi_session(source, dest)
    assert read_transcript(dest)[-1] == ANSWER
    before = dest.read_bytes()
    with pytest.raises(ValueError, match="turn 3 is absent or incomplete"):
        fork_pi_session(source, dest, cut_turn=3)
    assert dest.read_bytes() == before


@pytest.mark.parametrize("cut_turn", [None, 2])
@pytest.mark.parametrize("reason", ["aborted", "error"])
def test_followup_to_failed_partial_call_needs_no_saved_omission(tmp_path, cut_turn, reason):
    source, dest = tmp_path / "source", tmp_path / "dest"
    failed = message("interrupted", "u", "assistant", [call("partial")], stopReason=reason)
    followup = message("followup", "interrupted", "user", "Continue without the tool")
    success = message("success", "followup", "assistant", [{"type": "text", "text": "Finished"}], stopReason="stop")
    write_transcript(source, HEADER, OPENING, failed, followup, success)
    fork_pi_session(source, dest, cut_turn=cut_turn)
    assert read_transcript(dest)[1:] == [OPENING, failed, followup, success]


@pytest.mark.parametrize("reason", ["toolUse", "length"])
def test_followup_keeps_replayed_tool_pairs_required(tmp_path, reason):
    source, dest = tmp_path / "source", tmp_path / "dest"
    pending = message("pending", "u", "assistant", [call("missing")], stopReason=reason)
    followup = message("followup", "pending", "user", "Continue")
    success = message("success", "followup", "assistant", [{"type": "text", "text": "Finished"}], stopReason="stop")
    write_transcript(source, HEADER, OPENING, pending, followup, success)
    with pytest.raises(ValueError, match="incomplete tool exchange"):
        fork_pi_session(source, dest, cut_turn=2)


def test_length_reply_is_never_a_cut_but_keeps_its_turn_number(tmp_path):
    source, dest = tmp_path / "source", tmp_path / "dest"
    length = message("length", "b", "assistant", [{"type": "text", "text": "Part of an answer"}], stopReason="length")
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, ANSWER, length)
    fork_pi_session(source, dest)
    assert read_transcript(dest)[-1] == ANSWER
    with pytest.raises(ValueError, match="turn 3 is absent or incomplete"):
        fork_pi_session(source, dest, cut_turn=3)
    after = message("after", "length", "assistant", [{"type": "text", "text": "Complete"}], stopReason="stop")
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, ANSWER, length, after)
    fork_pi_session(source, dest, cut_turn=4)
    assert read_transcript(dest)[-2:] == [length, after]


@pytest.mark.parametrize("cut_turn", [None, 2])
@pytest.mark.parametrize("tools", ["none", "partial", "paired"])
def test_completed_retry_keeps_pis_saved_omission_and_parent_chain(tmp_path, cut_turn, tools):
    source, dest = tmp_path / "source", tmp_path / "dest"
    failed = message("failed", "u", "assistant", [call("partial")] if tools != "none" else [], stopReason="error")
    tail = [failed]
    if tools == "paired":
        tail.append(message("result", "failed", "toolResult", [], toolCallId="partial"))
    # Pi persists one null edit for the failed assistant and for each result it already recorded.
    for attempt_entry in tuple(tail):
        target = attempt_entry["id"]
        tail.append({"type": "context_edit", "id": f"omit-{target}", "parentId": tail[-1]["id"],
                     "targetId": target, "replacement": None})
    retry = message("retry", tail[-1]["id"], "assistant", [{"type": "text", "text": "completed retry"}])
    write_transcript(source, HEADER, OPENING, *tail, retry)
    fork_pi_session(source, dest, cut_turn=cut_turn, rewrite_opening_user="New task")
    saved = read_transcript(dest)
    assert saved[1]["message"]["content"][0]["text"] == "New task"
    assert saved[2:] == [*tail, retry]


@pytest.mark.parametrize("kind", ["compaction", "branch_summary"])
def test_opening_rewrite_refuses_summaries_in_the_retained_prefix(tmp_path, kind):
    source, dest = tmp_path / "source", tmp_path / "dest"
    summary = {
        "type": kind, "id": "summary", "parentId": "r1", "firstKeptEntryId": "a",
        "summary": "Remember the first instruction from /host/slot/a", "tokensBefore": 100,
    }
    if kind == "compaction":
        summary["systemMessage"] = {"role": "system", "content": "System text /host/slot"}
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, summary, {**ANSWER, "parentId": "summary"})
    with pytest.raises(ValueError, match="cannot rewrite the opening of a summarized Pi prefix"):
        fork_pi_session(source, dest, rewrite_opening_user="New task")
    assert not dest.exists()
    # A cut before the checkpoint still has the original opening in its projected context.
    fork_pi_session(source, dest, rewrite_opening_user="New task", cut_turn=1)
    assert read_transcript(dest)[1]["message"]["content"][0]["text"] == "New task"
    # Pure transcript forks retain and redact the summaries Pi will load.
    fork_pi_session(source, dest, redact_paths=(("/host/slot", "/workspace"),))
    saved = read_transcript(dest)[-2]
    assert saved["summary"] == "Remember the first instruction from /workspace/a"
    if kind == "compaction":
        assert saved["systemMessage"]["content"] == "System text /workspace"


@pytest.mark.parametrize(("target", "error"), [
    ("r1", "incomplete tool exchange"), ("a", "orphaned tool result"), ("u", "opening user message omitted"),
])
def test_context_omission_must_leave_whole_tool_exchanges_and_visible_rewritten_opening(tmp_path, target, error):
    source, dest = tmp_path / "source", tmp_path / "dest"
    hidden = {"type": "context_edit", "id": "edit", "parentId": "r1", "targetId": target, "replacement": None}
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, hidden, {**ANSWER, "parentId": "edit"})
    with pytest.raises(ValueError, match=error):
        fork_pi_session(source, dest, rewrite_opening_user="New task")
    assert not dest.exists()
    fork_pi_session(source, dest, cut_turn=1)
    assert read_transcript(dest)[1:] == [OPENING, CALLS, *RESULTS]


def test_context_replacement_is_refused(tmp_path):
    source, dest = tmp_path / "source", tmp_path / "dest"
    replaced = {"type": "context_edit", "id": "edit", "parentId": "r1", "targetId": "u",
                "replacement": {"content": "another opening"}}
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, replaced, {**ANSWER, "parentId": "edit"})
    with pytest.raises(ValueError, match="cannot fork a Pi prefix with context replacement edits"):
        fork_pi_session(source, dest)
    assert not dest.exists()


@pytest.mark.parametrize("content", ["See /host/slot", [{"type": "text", "text": "See /host/slot"}]])
def test_redact_model_visible_payloads_but_not_custom_metadata(tmp_path, content):
    source, dest = tmp_path / "source", tmp_path / "dest"
    custom = {
        "type": "custom_message", "id": "custom", "parentId": "r1", "content": content,
        "customType": "notice", "details": {"path": "/host/slot"},
    }
    bash = message(
        "shell", "custom", "bashExecution", None,
        command="ls /host/slot", output="/host/slot/a", fullOutputPath="/host/slot/log.txt",
    )
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS, custom, bash, {**ANSWER, "parentId": "shell"})
    fork_pi_session(source, dest, redact_paths=(("/host/slot", "/workspace"),))
    saved, shell, _ = read_transcript(dest)[-3:]
    expected = "See /workspace" if isinstance(content, str) else [{"type": "text", "text": "See /workspace"}]
    assert saved == {**custom, "content": expected}
    assert shell["message"] == {
        **bash["message"], "command": "ls /workspace", "output": "/workspace/a", "fullOutputPath": "/workspace/log.txt",
    }


@pytest.mark.parametrize("damage", [b"{", b"[]", b"\xff", b'{"type":"model_change","id":"later","parentId":"missing"}'])
def test_corrupt_transcript_cannot_replace_a_destination(tmp_path, damage):
    source, dest = tmp_path / "source", tmp_path / "dest"
    source.write_bytes((json.dumps(HEADER) + "\n").encode() + damage)
    dest.write_text("original")
    with pytest.raises(ValueError, match="line 2"):
        fork_pi_session(source, dest)
    assert dest.read_text() == "original"


def test_failed_atomic_publish_preserves_destination_and_cleans_up(tmp_path, monkeypatch):
    source, dest = tmp_path / "source", tmp_path / "dest"
    write_transcript(source, HEADER, OPENING, CALLS, *RESULTS)
    dest.write_text("original")

    def fail_publish(staging, target):
        assert staging.parent == dest.parent and target == dest
        assert stat.S_IMODE(staging.stat().st_mode) == 0o600
        assert read_transcript(staging)[-1] == RESULTS[-1]
        assert dest.read_text() == "original"
        raise OSError("publish failure")

    monkeypatch.setattr(Path, "replace", fail_publish)
    with pytest.raises(OSError, match="publish failure"):
        fork_pi_session(source, dest)
    assert set(tmp_path.iterdir()) == {source, dest}
    assert dest.read_text() == "original"


def test_missing_header_or_complete_turn_is_refused(tmp_path):
    source, dest = tmp_path / "source", tmp_path / "dest"
    write_transcript(source, OPENING)
    with pytest.raises(ValueError, match="missing Pi session header"):
        fork_pi_session(source, dest)
    write_transcript(source, HEADER, OPENING, CALLS, RESULTS[0])
    with pytest.raises(ValueError, match="no complete assistant turn"):
        fork_pi_session(source, dest)
    assert not dest.exists()


@pytest.mark.parametrize("cut", [0, -1, True, 1.5])
def test_turn_index_must_be_positive_integer(tmp_path, cut):
    with pytest.raises(ValueError, match="positive integer"):
        fork_pi_session(tmp_path / "source", tmp_path / "dest", cut_turn=cut)
