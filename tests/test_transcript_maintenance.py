from __future__ import annotations

import argparse
import asyncio
import json
import os
import sqlite3
import sys
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from firestorm.cli import main
from firestorm.driver.scheduler import DispatchStore
from firestorm.lookout import build_lookout
from firestorm.mailbox_host import MailboxHost
from firestorm.ops.legacy_transcript import legacy_id
from firestorm.ops.transcript_cli import add_commands, run
from firestorm.runtime.attachments import prompt_with_attachment_refs
from firestorm.runtime.boot_identity import current_boot_id, write_birth_marker
from firestorm.runtime.journal import EventJournal
from firestorm.runtime.maintenance import owner_lock, web_owner_path
from firestorm.runtime.runner_host import _pi_lifecycle
from firestorm.session_transcript import history, native_forward, native_point, native_slices
from firestorm.store import Store
from firestorm.watch.commands import _fork_transcript
from firestorm.watch.telemetry import _account, _tests


@pytest.fixture
def instance(tmp_path):
    root = tmp_path / "instance"
    root.mkdir()
    archive = tmp_path / "archive"
    archive.mkdir()
    with (
        closing(Store(root / "state.sqlite3", seed_demo=False).db),
        closing(DispatchStore(root / "dispatch.sqlite3").db),
    ):
        pass
    return root, archive


def _args(instance, *options):
    root, archive = instance
    parser = argparse.ArgumentParser()
    add_commands(parser)
    command, *flags = options
    return parser.parse_args(
        [
            command,
            "--instance-root",
            str(root),
            "--web-state",
            str(root / "state.sqlite3"),
            "--archive-root",
            str(archive),
            *flags,
        ]
    )


def _applied(instance, command, name, *flags):
    return _args(instance, command, "--apply", "--backup", str(instance[0].parent / name), *flags)


def _register(store, sid, *, status="archived", task_ref=""):
    store.q.upsert_job(id="job", title="Job", tracker="forgejo:owner/repo", dispatch_managed=0)
    store.q.register_session(
        id=sid, job_id="job", session_class="implementer", daemon="pi", tasking="", task_ref=task_ref, status=status
    )
    store.db.commit()


def _record(text):
    return {"type": "message_end", "message": {"role": "assistant", "content": [{"type": "text", "text": text}]}}


def _mailbox_at(root, journal, sequence, *, byte_offset):
    dispatch = DispatchStore(root / "dispatch.sqlite3", migrate=False)
    with closing(dispatch.db):
        mailbox = dispatch.watches.mailbox
        with mailbox.transaction():
            mailbox.q.advance_cursor(dispatch.db, session_id=journal.activation_id, sequence=sequence)
            mailbox.q.advance_cursor(dispatch.db, session_id=f"file:{journal.activation_id}", sequence=byte_offset)


def test_export_and_purge_sqlite_and_archive_only_history(instance):
    root, archive = instance
    state = root / "state.sqlite3"
    store = Store(state, migrate=False)
    with closing(store.db):
        for sid in ("sqlite-only", "journal-only", "mixed", "running"):
            _register(store, sid, status="running" if sid == "running" else "archived")
        store.append("sqlite-only", "job", "message_end", _record("SQLite history"))
        store.append("sqlite-only", "job", "message_update", {"delta": "x" * (1 << 20)})
        store.append("sqlite-only", "job", "tool_execution_update", {"partialResult": "drop me too"})
        store.append(
            "sqlite-only", "job", "tool_execution_end", {"toolName": "bash", "toolCallId": "t", "result": "output"}
        )
        store.append("sqlite-only", "job", "agent_settled", {"source": "fixture"})
        store.append("running", "job", "message_end", _record("active history"))
        journal_only = EventJournal(archive / "journal-only" / "events.jsonl", "journal-only")
        journal_only.append(_record("archive history"))
        journal_only.append({"type": "runner_stopped"})
        mixed = EventJournal(root / "activations" / "mixed" / "events.jsonl", "mixed")
        for record in (mixed.append(_record("same message")), mixed.append({"type": "runner_stopped"})):
            store.append_runner_event("mixed", record)
    _mailbox_at(root, mixed, 2, byte_offset=mixed.path.stat().st_size)

    report = run(_args(instance, "export-legacy"))
    assert report.legacy_segments == 3
    assert not (root / "legacy-transcripts").exists()
    assert not (root / "dispatch.lock").exists()
    with pytest.raises(ValueError, match="run export-legacy"):
        run(_args(instance, "purge-db"))

    run(_applied(instance, "export-legacy", "before-export.sqlite3"))
    assert len(list((root / "legacy-transcripts").glob("*.idx"))) == 3
    report = run(_args(instance, "purge-db", "--reclaim-journals"))
    assert (report.transcript_rows_to_slim, report.spam_rows_to_delete) == (3, 2)
    assert report.journals == [str(mixed.path)]
    assert report.journals_retained.keys() == {str(journal_only.path)}
    assert mixed.path.exists()
    before_size = state.stat().st_size
    run(_applied(instance, "purge-db", "before-purge.sqlite3", "--vacuum", "--reclaim-journals"))
    assert state.stat().st_size < before_size
    assert not mixed.path.exists()
    assert journal_only.path.exists()  # Export is not proof of web or mailbox consumption.
    assert (root.parent / "before-purge.sqlite3").stat().st_mode & 0o777 == 0o600
    with closing(sqlite3.connect(root.parent / "before-purge.sqlite3")) as backup:
        assert backup.execute("SELECT COUNT(*) FROM event WHERE kind = 'message_update'").fetchone() == (1,)
    with closing(Store.open_read_only(state).db) as db:
        assert db.execute("SELECT COUNT(*) FROM event WHERE kind LIKE '%_update'").fetchone()[0] == 0
    store = Store.open_read_only(state)
    with closing(store.db):
        assert [e["type"] for e in store.events("sqlite-only", after=0)] == [
            "message_end",
            "tool_execution_end",
            "agent_settled",
        ]
        assert store.events("sqlite-only", after=0)[0]["message"] == {"role": "assistant"}
        assert "result" not in store.events("sqlite-only", after=0)[1]
        assert store.events("running", after=0)[0]["message"]["content"]
        for sid, text in (
            ("sqlite-only", "SQLite history"),
            ("journal-only", "archive history"),
            ("mixed", "same message"),
        ):
            slices = native_slices(store, [sid])
            entry, *tools = [
                item
                for item in native_forward(slices[0], 0, limit=10, preview=False)["items"]
                if item["type"] in {"message_end", "tool_execution_end"}
            ]
            point = native_point(slices, entry["seq"])
            assert entry == point
            assert entry["message"]["content"][0]["text"] == text
            assert any(row.get("message") == entry["message"] for row in history(store, [sid])["items"])
            assert [tool["result"] for tool in tools] == (["output"] if sid == "sqlite-only" else [])
    again = run(_applied(instance, "purge-db", "already-purged.sqlite3", "--reclaim-journals"))
    assert (again.transcript_rows_to_slim, again.spam_rows_to_delete, again.journal_bytes_to_reclaim) == (0, 0, 0)


def test_cli_dry_run_defaults_to_no_writes(instance, monkeypatch, capsys):
    root, _ = instance
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "firestorm",
            "transcript",
            "export-legacy",
            "--instance-root",
            str(root),
            "--web-state",
            str(root / "state.sqlite3"),
        ],
    )
    main()
    assert json.loads(capsys.readouterr().out)["mode"] == "dry-run"
    assert not (root / "dispatch.lock").exists()


@pytest.mark.parametrize("case", ["closed-handoff", "crashed-handoff", "crashed-single"])
def test_instance_maintenance_retains_unverifiable_pi_but_processes_an_ordinary_archive(instance, case):
    root, archive = instance
    state = root / "state.sqlite3"
    pi = EventJournal(archive / "pi" / "events.jsonl", "pi")
    ordinary = EventJournal(archive / "ordinary" / "events.jsonl", "ordinary")
    crashed = case != "closed-handoff"

    def write_pi(native_id, *texts):
        path = pi.path.with_name(f"time_{native_id}.jsonl")
        lines = [{"type": "session", "id": native_id, "version": 3}]
        lines += [
            {"type": "message", "id": str(i), "message": _record(text)["message"]} for i, text in enumerate(texts)
        ]
        path.write_text("".join(json.dumps(line) + "\n" for line in lines))
        return path

    def ready(path, native_id, start_offset=0):
        return {
            "type": "runner_ready",
            "transcript": {"path": str(path), "native_session_id": native_id, "start_offset": start_offset},
        }

    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, "pi")
        _register(store, "ordinary")
        for event in (_record("ordinary body"), {"type": "runner_stopped"}):
            store.append_runner_event("ordinary", ordinary.append(event))
        if case == "crashed-single":
            executor = write_pi("exec-id", "executor body")
            transcripts = [executor]
            events = [ready(executor, "exec-id")]
        else:
            planner = write_pi("plan-id", "planner body")
            prefix = write_pi("exec-id", "planner body").stat().st_size
            executor = write_pi("exec-id", "planner body", "executor body")
            transcripts = [planner, executor]
            events = [
                ready(planner, "plan-id"),
                {
                    "type": "phase_handoff_started",
                    "transcript_end_offset": planner.stat().st_size,
                    "native_session_id": "plan-id",
                },
                ready(executor, "exec-id", start_offset=prefix),
            ]
        if not crashed:
            events.append({"type": "runner_stopped", "transcript_end_offset": executor.stat().st_size})
        for event in events:
            store.append_runner_event("pi", pi.append(event))
        store.append("pi", "job", "message_end", _record("executor body"))
        store.append("pi", "job", "message_update", {"delta": "retain this too"})
        slices = native_slices(store, ["pi"])
        assert len(slices) == len(transcripts)
        assert [s.native_session_id for s in slices if s.end_offset is None] == (["exec-id"] if crashed else [])
        before = store.events("pi", after=0)
    for journal in (pi, ordinary):
        _mailbox_at(root, journal, journal.sequence, byte_offset=journal.path.stat().st_size)
    if case == "crashed-handoff":
        # An abrupt exit can also leave a partial tail; the journal is not read for verification.
        with pi.path.open("ab") as journal_file:
            journal_file.write(b'{"type": "tool_execution_update"')
    files = {path: path.read_bytes() for path in (pi.path, *transcripts)}

    exported = run(_applied(instance, "export-legacy", "mixed-export.sqlite3"))
    purged = run(_applied(instance, "purge-db", "mixed-purge.sqlite3", "--reclaim-journals"))
    for report in (exported, purged):
        assert report.archived_checked == 1
        assert report.legacy_segments == 1
        assert report.activations_retained.keys() == {"pi"}
        expected = "unclosed Pi slice" if crashed else "multiple closed Pi slices"
        assert expected in report.activations_retained["pi"]
        assert report.transcript_rows_to_slim == 1
        assert not report.spam_rows_to_delete
    assert purged.journals == [str(ordinary.path)]
    assert not ordinary.path.exists()
    assert {path: path.read_bytes() for path in files} == files
    store = Store.open_read_only(state)
    with closing(store.db):
        assert store.events("pi", after=0) == before
        assert store.events("ordinary", after=0)[0]["message"] == {"role": "assistant"}
        assert native_slices(store, ["pi"]) == slices


def test_shared_pi_log_is_verified_per_slice_not_reexported(instance):
    root, _ = instance
    source = root / "time_pi-id.jsonl"

    def line(event):
        return json.dumps(event).encode() + b"\n"

    header = line({"type": "session", "id": "pi-id", "version": 3})
    messages = [
        line({"type": "message", "id": str(i), "message": _record(text)["message"]})
        for i, text in enumerate(("first", "second", "running"))
    ]
    original = header + b"".join(messages)
    source.write_bytes(original)
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        for sid, status in (("first", "archived"), ("second", "archived"), ("running", "running")):
            _register(store, sid, status=status)
            store.append(sid, "job", "message_end", _record(sid if sid != "second" else "first"))
        store.q.insert_transcript_segment(
            segment_id="pi", session_id="first", harness="pi", native_session_id="pi-id", path=str(source)
        )
        lo = 0
        for sid, hi in (
            ("first", len(header + messages[0])),
            ("second", len(header + messages[0] + messages[1])),
            ("running", None),
        ):
            store.q.insert_activation_transcript_slice(
                activation_id=sid, segment_id="pi", start_offset=lo, end_offset=hi
            )
            lo = hi
        store.db.commit()
    with pytest.raises(ValueError, match="activation second: native slice does not resolve"):
        run(_applied(instance, "purge-db", "mismatch.sqlite3"))
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        assert store.events("first", after=0)[0]["message"]["content"]  # Whole transaction rolled back.
        store.db.execute("UPDATE event SET body = ? WHERE session_id = 'second'", (json.dumps(_record("second")),))
        store.db.commit()
    report = run(_applied(instance, "purge-db", "match.sqlite3"))
    assert (report.pi_slices, report.legacy_segments, report.transcript_rows_to_slim) == (2, 0, 2)
    assert source.read_bytes() == original
    assert not source.with_suffix(".idx").exists()
    assert not (root / "legacy-transcripts").exists()


def _pi_slice(store, path, sid, *messages, closed=True):
    path.parent.mkdir(parents=True, exist_ok=True)
    original = b"".join(
        json.dumps(entry).encode() + b"\n"
        for entry in (
            {"type": "session", "id": "pi-id", "version": 3},
            *({"type": "message", "id": str(i), "message": msg} for i, msg in enumerate(messages)),
        )
    )
    path.write_bytes(original)
    store.q.insert_transcript_segment(
        segment_id="pi", session_id=sid, harness="pi", native_session_id="pi-id", path=str(path)
    )
    store.q.insert_activation_transcript_slice(
        activation_id=sid, segment_id="pi", start_offset=0, end_offset=len(original) if closed else None
    )
    store.db.commit()
    return original


@pytest.mark.parametrize(
    ("unsafe", "error"),
    [
        ("missing", "No such file"),
        ("symlink", "not an exact regular file"),
        ("hardlink", "not an exact closed local slice"),
        ("nonlocal", "not an exact closed local slice"),
        ("resident", "possible live runner"),
        ("zero-end-sibling", "not an exact closed local slice"),
    ],
)
def test_cannot_retain_unclosed_pi_with_unsafe_registration(instance, unsafe, error):
    root, archive = instance
    source = archive / "pi" / "time_pi-id.jsonl"
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, "pi")
        _pi_slice(store, source, "pi", closed=False)
        if unsafe == "nonlocal":
            store.db.execute("UPDATE transcript_segment SET storage_tier = 'remote'")
            store.db.commit()
        elif unsafe == "zero-end-sibling":
            sibling = source.with_name("time_plan-id.jsonl")
            sibling.write_bytes(source.read_bytes())
            store.q.insert_transcript_segment(
                segment_id="plan", session_id="pi", harness="pi", native_session_id="plan-id", path=str(sibling)
            )
            store.q.insert_activation_transcript_slice(
                activation_id="pi", segment_id="plan", start_offset=0, end_offset=0
            )
            store.db.commit()
    other = source.with_name("other.jsonl")
    if unsafe in {"missing", "resident"}:
        source.unlink()  # A resident owner must be rejected before inspecting the file.
    elif unsafe == "symlink":
        source.rename(other)
        source.symlink_to(other)
    elif unsafe == "hardlink":
        other.hardlink_to(source)
    if unsafe == "resident":
        owner = root / "driver" / "pi"
        owner.mkdir(parents=True)
        write_birth_marker(owner / "birth.json", activation_id="pi", runner_sequence=1)
    with pytest.raises(ValueError, match=f"activation pi:.*{error}"):
        run(_args(instance, "export-legacy"))


@pytest.mark.parametrize("command", ["export-legacy", "purge-db"])
@pytest.mark.parametrize(
    ("identity", "resident"),
    [
        ("different-ticks", False),
        ("matching-ticks", True),
        ("versioned-unreadable", True),
        ("legacy-newer-process", False),
        ("legacy-clock-margin", True),
        ("legacy-other-command", False),
        ("legacy-matching-command", True),
        ("legacy-empty-command", True),
        ("legacy-permission-denied", True),
    ],
)
def test_maintenance_checks_runner_identity_not_just_pid(instance, monkeypatch, command, identity, resident):
    root, _ = instance
    sid = "retired-runner"
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, sid)
        store.append(sid, "job", "message_end", _record("archived answer"))
    if command == "purge-db":
        run(_applied(instance, "export-legacy", "export.sqlite3"))

    pid = os.getpid()  # A real live PID; only the procfs evidence is synthetic.
    birth = root / "driver" / sid / "birth.json"
    birth.parent.mkdir(parents=True)
    mtimes = {"legacy-newer-process": 1089, "legacy-clock-margin": 1090}
    mtime = mtimes.get(identity, 1101)
    ticks = 100 * os.sysconf("SC_CLK_TCK")
    marker = {"activation_id": sid, "boot_id": current_boot_id(), "runner_pid": pid, "runner_sequence": 1}
    if identity in {"different-ticks", "matching-ticks", "versioned-unreadable"}:
        marker["process_start_ticks"] = ticks - int(identity == "different-ticks")
    birth.write_text(json.dumps(marker))
    os.utime(birth, (mtime, mtime))

    proc = Path(f"/proc/{pid}")
    read_bytes = Path.read_bytes

    def read_proc(path):
        if path == Path("/proc/stat"):
            return b"cpu  0 0 0\nbtime 1000\n"
        if path == proc / "stat":
            if identity in {"versioned-unreadable", "legacy-permission-denied"}:
                raise PermissionError(path)
            # Linux comm can have spaces and nested/unbalanced parentheses.
            return f"{pid} (a tricky ) comm() S {'0 ' * 18}{ticks} 123\n".encode()
        if path == proc / "cmdline":
            if identity == "legacy-permission-denied":
                raise PermissionError(path)
            if identity == "legacy-empty-command":
                return b""
            if identity in {"legacy-other-command", "versioned-unreadable"}:
                return b"/usr/bin/bazel\0build\0"
            return f"runner\0--activation-id\0{sid}\0".encode()
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", read_proc)
    if identity == "legacy-permission-denied":
        kill = os.kill

        def deny_probe(target, sig):
            if (target, sig) == (pid, 0):
                raise PermissionError(target)
            return kill(target, sig)

        monkeypatch.setattr(os, "kill", deny_probe)

    args = _args(instance, command)
    if resident:
        with pytest.raises(ValueError, match=f"activation {sid}: possible live runner:"):
            run(args)
    else:
        assert run(args).archived_checked == 1


def test_legacy_export_with_unclosed_slice_is_rejected(instance):
    root, _ = instance
    state = root / "state.sqlite3"
    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, "legacy")
        store.append("legacy", "job", "message_end", _record("keep me"))
    run(_applied(instance, "export-legacy", "export.sqlite3"))
    with closing(sqlite3.connect(state)) as db, db:
        db.execute("UPDATE activation_transcript_slice SET end_offset = NULL WHERE activation_id = 'legacy'")
    with pytest.raises(ValueError, match="activation legacy: registered transcript is not an exact closed local slice"):
        run(_args(instance, "purge-db"))


@pytest.mark.parametrize("harness", ["pi", "legacy"])
def test_queue_updates_do_not_require_native_entries(instance, harness):
    root, _ = instance
    sid = "queued"
    path = root / "activations" / sid / "pi-session" / "queue_pi-id.jsonl"
    message = _record("committed answer")
    queue = {
        "type": "queue_update",
        "runner_sequence": 27,
        "steering": ["pending steer"],
        "followUp": ["pending follow-up"],
    }
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, sid)
        if harness == "pi":
            original = _pi_slice(store, path, sid, message["message"])
        store.append(sid, "job", "message_end", message)
        store.append(sid, "job", "queue_update", queue)
        exported = run(_applied(instance, "export-legacy", "export.sqlite3"))
        purged = run(_applied(instance, "purge-db", "purge.sqlite3"))
        for report in (exported, purged):
            assert (report.pi_slices, report.legacy_segments) == (int(harness == "pi"), int(harness == "legacy"))
            assert report.spam_rows_to_delete == report.transcript_rows_to_slim == 1
        (summary,) = store.events(sid, after=0)
        assert summary["message"] == {"role": "assistant"}
        if harness == "pi":
            assert path.read_bytes() == original
            assert not path.with_suffix(".idx").exists()
        else:
            slices = native_slices(store, [sid])
            _, update = native_forward(slices[0], 0, limit=10, preview=False)["items"]
            replayed = native_point(slices, update["seq"])
            assert {key: replayed[key] for key in queue} == queue
    assert run(_args(instance, "purge-db")).spam_rows_to_delete == 0


@pytest.mark.parametrize(
    ("case", "failure"),
    [
        ("complete", None),
        ("missing-call", "native slice does not resolve tool_execution_start"),
        ("missing-result", "native slice does not resolve tool_execution_start"),
        ("outside-slice", "native slice does not resolve tool_execution_start"),
        ("wrong-tool", "native slice does not resolve tool_execution_start"),
        ("invalid-suffix", "native slice does not resolve tool_execution_start"),
        ("wrong-parent", "native slice does not resolve tool_execution_start"),
        ("unrelated-end", "native slice does not resolve tool_execution_end"),
        ("unrelated-update", "no native representation for tool_execution_update"),
        ("top-level-start", "native slice does not resolve tool_execution_start"),
        ("top-level-end", "native slice does not resolve tool_execution_end"),
        ("top-level-update", "no native representation for tool_execution_update"),
    ],
)
def test_native_slice_covers_codemode_subcalls(instance, case, failure):
    root, _ = instance
    sid, parent = "with-codemode", "call_outer|ctc_outer"
    tool = "bash" if case == "wrong-tool" else "codemode"
    args = {"code": "await tools.bash({command: 'pwd'});"}
    result = {"content": [{"type": "text", "text": "codemode output"}]}
    call_message = {
        "role": "assistant",
        "content": [{"type": "toolCall", "id": parent, "name": tool, "arguments": args}],
    }
    result_message = {"role": "toolResult", "toolCallId": parent, "toolName": tool, **result}
    journal = EventJournal(root / "activations" / sid / "events.jsonl", sid)
    child = {"toolCallId": f"{parent}/1", "toolName": "bash"}  # Older RPC records lacked parentToolCallId.
    grandchild = {"toolCallId": f"{parent}/1/2", "toolName": "read", "parentToolCallId": f"{parent}/1"}
    if case == "invalid-suffix":
        child["toolCallId"] = f"{parent}/0"
    elif case == "wrong-parent":
        child["parentToolCallId"] = "call_other"
    outer = {"toolCallId": parent, "toolName": tool}
    start = {"type": "tool_execution_start", **outer, "args": args}
    end = {"type": "tool_execution_end", **outer, "result": result}
    if case == "top-level-start":
        start["args"] = {"code": "different"}
    elif case == "top-level-end":
        end["result"] = {"content": [{"type": "text", "text": "different"}]}
    if case not in {"missing-call", "missing-result", "outside-slice"}:
        journal.append(start)
    journal.append({"type": "tool_execution_start", **child, "args": {"command": "pwd"}})
    journal.append({"type": "tool_execution_start", **grandchild, "args": {"path": "README.md"}})
    unrelated = {**child, "toolCallId": "call_other/1"}
    update = {"type": "tool_execution_update", "partialResult": {"content": [{"type": "text", "text": "progress"}]}}
    journal.append({**update, **{"top-level-update": outer, "unrelated-update": unrelated}.get(case, grandchild)})
    for nested in (grandchild, unrelated if case == "unrelated-end" else child):
        journal.append({"type": "tool_execution_end", **nested, "result": {"content": []}})
    if case not in {"missing-call", "missing-result", "outside-slice"}:
        journal.append(end)

    path = root / "native_pi-id.jsonl"
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, sid)
        messages = [call_message, result_message]
        if case == "missing-call":
            messages.remove(call_message)
        elif case == "missing-result":
            messages.remove(result_message)
        original = _pi_slice(store, path, sid, *messages)
        if case == "outside-slice":
            # The call is in the same file but before this activation's slice.
            store.db.execute(
                "UPDATE activation_transcript_slice SET start_offset = ? WHERE activation_id = ?",
                (len(b"".join(original.splitlines(keepends=True)[:2])), sid),
            )
            store.db.commit()
    for command in ("export-legacy", "purge-db"):
        if failure:
            with pytest.raises(ValueError, match=f"activation {sid}: {failure}"):
                run(_args(instance, command))
        else:
            report = run(_args(instance, command))
            assert (report.archived_checked, report.pi_slices, report.legacy_segments) == (1, 1, 0)
    assert path.read_bytes() == original
    assert not (root / "legacy-transcripts").exists()


@pytest.mark.parametrize("second", ["attached", "different-ref", "duplicate", "two-identical", "wrong-echo", "exact"])
def test_native_slice_proves_each_delivery_before_reclaim(instance, second):
    root, _ = instance
    state = root / "state.sqlite3"
    sid, text = "with-input", "review this"
    journal = EventJournal(root / "activations" / sid / "events.jsonl", sid)

    def refs_for(digest):
        artifact = digest * 64 + ".txt"
        return [
            {
                "name": "review.txt",
                "id": artifact,
                "url": f"/api/artifacts/{artifact}",
                "sha256": digest * 64,
                "mime_type": "text/plain",
                "size": 10,
            }
        ]

    refs = refs_for("a")
    attached = prompt_with_attachment_refs(text + "\n\nwrapped file", text, refs)
    different = prompt_with_attachment_refs(text + "\n\nwrapped file", text, refs_for("b"))
    other = {"different-ref": [different], "exact": [attached], "wrong-echo": [attached], "two-identical": [text]}.get(
        second, []
    )
    expected_refs = [] if second in {"duplicate", "two-identical"} else refs
    path = journal.path.parent / "pi-session" / "fixture.jsonl"
    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, sid)
        _pi_slice(store, path, sid, *({"role": "user", "content": prompt} for prompt in [text, *other]))
        for index, (kind, attachments) in enumerate(
            (
                ("activation_prompt", []),
                ("owner_message", expected_refs),
            )
        ):
            command_id = f"input-{index}"
            journal.append(
                {
                    "type": "owner_message" if second == "attached" else kind,
                    "role": "user",
                    "command_id": command_id,
                    "message": text,
                    "attachments": attachments,
                }
            )
            journal.append(
                {
                    "type": "command_result",
                    "command_id": command_id,
                    "status": "rejected" if second == "attached" and index else "accepted",
                }
            )
        if second in {"exact", "wrong-echo"}:
            journal.append(
                {
                    "type": "message_end",
                    "message": {"role": "user", "content": text},
                    "attachments": refs if second == "exact" else refs_for("b"),
                }
            )
        tail = journal.append({"type": "runner_stopped"})["sequence"]
        dispatch = DispatchStore(root / "dispatch.sqlite3", migrate=False)
        with closing(dispatch.db):
            mailbox = dispatch.watches.mailbox
            MailboxHost(mailbox, store, root).replay()
            assert mailbox.cursor(sid) == store.console_session(sid)["runner_cursor"] == tail
            assert mailbox.cursor(f"file:{sid}") == journal.path.stat().st_size

    args = _applied(instance, "purge-db", "before.sqlite3", "--reclaim-journals")
    if second in {"exact", "two-identical"}:
        assert run(args).journals == [str(journal.path)]
        assert not journal.path.exists()
    else:
        unresolved = "message_end" if second == "wrong-echo" else "owner_message"
        with pytest.raises(ValueError, match=f"native slice does not resolve {unresolved}"):
            run(args)
        assert journal.path.exists()
        store = Store.open_read_only(state)
        with closing(store.db):
            last = [e for e in store.events(sid, after=0) if e["type"] == "owner_message"][-1]
            assert last["message"] == text
            assert last["attachments"] == expected_refs


@pytest.mark.parametrize(
    ("kind", "submitted", "variant", "reclaim"),
    [
        ("owner_message", "", "image", True),
        ("activation_prompt", " \t", "image", True),
        ("owner_message", " \t", "mixed", True),
        ("owner_message", "", "wrong-ref", False),
        ("owner_message", "", "duplicate", False),
        ("owner_message", "please review", "image", False),
        ("owner_message", "", "mixed-with-placeholder", False),
    ],
)
def test_native_slice_matches_attachment_only_prompts(instance, kind, submitted, variant, reclaim):
    root, _ = instance
    state = root / "state.sqlite3"
    sid = "attachment-only"
    journal = EventJournal(root / "activations" / sid / "events.jsonl", sid)
    path = journal.path.parent / "pi-session" / "fixture.jsonl"

    def ref(digit, mime, name):
        digest = digit * 64
        artifact = digest + name[-4:]
        return {
            "id": artifact,
            "sha256": digest,
            "name": name,
            "mime_type": mime,
            "size": 5,
            "url": f"/api/artifacts/{artifact}",
        }

    refs = [ref("a", "image/png", "image.png")]
    visible = expanded = "See attached images."
    if variant.startswith("mixed"):
        refs.append(ref("c", "text/plain", "notes.txt"))
        if variant == "mixed":
            visible, expanded = "", 'Attached files:\n\n<attached_file name="notes.txt">\nnotes\n</attached_file>'
    native_refs = [ref("b", "image/png", "image.png")] if variant == "wrong-ref" else refs
    wrapped = prompt_with_attachment_refs(expanded, visible, native_refs)
    content = [{"type": "text", "text": wrapped}, {"type": "image", "data": "aW1hZ2U=", "mimeType": "image/png"}]
    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, sid)
        original = _pi_slice(store, path, sid, {"role": "user", "content": content})
        journal.append({"type": kind, "message": submitted, "attachments": refs, "role": "user", "command_id": "first"})
        if variant == "duplicate":
            # An explicit prompt with the same visible text still needs its own Pi entry.
            journal.append(
                {
                    "type": "activation_prompt",
                    "message": visible,
                    "attachments": refs,
                    "role": "user",
                    "command_id": "second",
                }
            )
        tail = journal.append({"type": "runner_stopped"})["sequence"]
        dispatch = DispatchStore(root / "dispatch.sqlite3", migrate=False)
        with closing(dispatch.db):
            mailbox = dispatch.watches.mailbox
            MailboxHost(mailbox, store, root).replay()
            assert mailbox.cursor(sid) == store.console_session(sid)["runner_cursor"] == tail
            assert mailbox.cursor(f"file:{sid}") == journal.path.stat().st_size

        args = _applied(instance, "purge-db", "before.sqlite3", "--reclaim-journals")
        if reclaim:
            assert run(args).journals == [str(journal.path)]
            assert not journal.path.exists()
            assert "message" not in store.events(sid, after=0)[0]
        else:
            unresolved = "activation_prompt" if variant == "duplicate" else kind
            with pytest.raises(ValueError, match=f"native slice does not resolve {unresolved}"):
                run(args)
            assert journal.path.exists()
            assert store.events(sid, after=0)[0]["message"] == submitted
            assert store.events(sid, after=0)[0]["attachments"] == refs
        assert path.read_bytes() == original


def test_export_pre_registry_with_saved_pi_file(instance):
    root, _ = instance
    state = root / "state.sqlite3"
    sid = "old-host"
    journal = EventJournal(root / "activations" / sid / "events.jsonl", sid)
    pi_file = journal.path.parent / "pi-session" / "old.jsonl"
    pi_file.parent.mkdir()
    original = b'{"type":"session","id":"old-pi","version":3}\n'
    pi_file.write_bytes(original)
    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, sid)
        for event in ({"type": "runner_ready"}, _record("before registration"), {"type": "runner_stopped"}):
            store.append_runner_event(sid, journal.append(event))
    _mailbox_at(root, journal, 3, byte_offset=journal.path.stat().st_size)
    assert run(_applied(instance, "export-legacy", "export.sqlite3")).legacy_segments == 1
    assert run(_applied(instance, "purge-db", "purge.sqlite3", "--reclaim-journals")).journals == [str(journal.path)]
    assert pi_file.read_bytes() == original
    assert not pi_file.with_suffix(".idx").exists()
    assert run(_args(instance, "export-legacy")).legacy_segments == 1


@pytest.mark.parametrize("command", ["export-legacy", "purge-db"])
@pytest.mark.parametrize(
    "evidence", [None, "startup-receipts", "pi-file", "row", "metadata-row", "spam", "journal", "native-receipt"]
)
def test_lifecycle_without_pi_slice_requires_other_transcript_evidence(instance, command, evidence):
    root, archive = instance
    sid = "startup-crash"
    live = root / "activations" / sid
    lifecycle = EventJournal(live / "lifecycle.jsonl", sid)
    lifecycle.append({"type": "runner_stopped"})
    original = lifecycle.path.read_bytes()
    (live / "pi-session").mkdir()
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, sid)
        if evidence == "pi-file":
            pi_dir = archive / sid / "pi-session"
            pi_dir.mkdir(parents=True)
            (pi_dir / "orphan.jsonl").touch()
        elif evidence == "row":
            store.append(sid, "job", "message_end", _record("ambiguous"))
        elif evidence == "metadata-row":
            store.append(sid, "job", "message_start", {"message": {"role": "assistant"}})
        elif evidence == "spam":
            store.append(sid, "job", "queue_update", {"steering": [], "followUp": []})
        elif evidence == "journal":
            EventJournal(archive / sid / "events.jsonl", sid).append({"type": "runner_stopped"})
        elif evidence == "native-receipt":
            store.append(sid, "job", "runner_ready", {"transcript": {"path": "missing.jsonl"}})
        elif evidence == "startup-receipts":
            store.append(sid, "job", "runner_ready", {})
            store.append(sid, "job", "runner_stopped", {})
    args = _applied(instance, command, "backup.sqlite3")
    if evidence in (None, "startup-receipts"):
        report = run(args)
        assert report.archived_checked == report.legacy_segments == report.pi_slices == 0
    else:
        with pytest.raises(ValueError, match="native Pi transcript evidence exists without a registered Pi slice"):
            run(args)
    assert lifecycle.path.read_bytes() == original
    assert not (root / "legacy-transcripts").exists()


@pytest.mark.parametrize("receipt", ["sqlite", "archive", "lifecycle"])
def test_export_refuses_actual_missing_pi_slice(instance, receipt):
    root, archive = instance
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, "missing")
        store.append("missing", "job", "message_end", _record("ambiguous"))
        ready = {"type": "runner_ready", "transcript": {"path": "missing.jsonl"}}
        if receipt == "sqlite":
            store.append("missing", "job", "runner_ready", ready)
        else:
            name = "events.jsonl" if receipt == "archive" else "lifecycle.jsonl"
            EventJournal(archive / "missing" / name, "missing").append(ready)
    with pytest.raises(ValueError, match="native Pi transcript evidence exists without a registered Pi slice"):
        run(_applied(instance, "export-legacy", "refused.sqlite3"))
    assert not (root / "legacy-transcripts").exists()


def test_purge_keeps_grade_turn_lifecycle_marker_but_verifies_full_legacy_args(instance):
    root, _ = instance
    state = root / "state.sqlite3"
    store = Store(state, migrate=False)
    sid = "grader"
    full = {
        "type": "tool_execution_start",
        "toolCallId": "t",
        "toolName": "firestorm_supervise",
        "args": {"action": "grade_turn", "grade": "verified_wait"},
    }
    with closing(store.db):
        _register(store, sid)
        _pi_slice(
            store,
            root / "grade_pi-id.jsonl",
            sid,
            {
                "role": "assistant",
                "content": [{"type": "toolCall", "id": "t", "name": full["toolName"], "arguments": full["args"]}],
            },
        )
        marker = _pi_lifecycle(full)
        assert marker["args"] == {"action": "grade_turn"}
        store.append(sid, "job", full["type"], marker)
        legacy = store.append(sid, "job", full["type"], {**full, "args": {**full["args"], "grade": "different"}})
        with pytest.raises(ValueError, match="native slice does not resolve tool_execution_start"):
            run(_applied(instance, "purge-db", "bad-grade.sqlite3"))
        store.db.execute("UPDATE event SET body = ? WHERE seq = ?", (json.dumps(full), legacy["seq"]))
        store.db.commit()
        assert run(_applied(instance, "purge-db", "good-grade.sqlite3")).transcript_rows_to_slim == 1
        assert [event["args"] for event in store.events(sid, after=0)] == [marker["args"]] * 2
    assert run(_args(instance, "purge-db")).transcript_rows_to_slim == 0


@pytest.mark.parametrize("location", ["sqlite", "archive", "native-with-draft"])
def test_interrupted_update_is_exported_or_retained(instance, location):
    root, archive = instance
    store = Store(root / "state.sqlite3", migrate=False)
    sid = "interrupted"
    draft = {"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "unfinished answer"}}
    with closing(store.db):
        _register(store, sid)
        if location == "archive":
            journal = EventJournal(archive / sid / "events.jsonl", sid)
            journal.append(draft)
            journal.append({"type": "runner_stopped"})
        else:
            store.append(sid, "job", "message_update", draft)
        if location == "native-with-draft":
            _pi_slice(store, root / "native_pi-id.jsonl", sid, {"role": "assistant", "content": "another turn"})
            with pytest.raises(ValueError, match="no native representation for message_update"):
                run(_applied(instance, "purge-db", "partial.sqlite3"))
            assert store.events(sid, after=0)[0]["assistantMessageEvent"] == draft["assistantMessageEvent"]
            return
        with pytest.raises(ValueError, match="run export-legacy"):
            run(_applied(instance, "purge-db", "no-export.sqlite3"))
        assert run(_applied(instance, "export-legacy", "export.sqlite3")).legacy_segments == 1
        report = run(_applied(instance, "purge-db", "purge.sqlite3", "--reclaim-journals"))
        assert report.spam_rows_to_delete == (location == "sqlite")
        assert store.events(sid, after=0) == []
        slices = native_slices(store, [sid])
        (record,) = native_forward(slices[0], 0, limit=10, preview=False)["items"]
        assert native_point(slices, record["seq"])["assistantMessageEvent"] == draft["assistantMessageEvent"]
        if location == "archive":
            assert journal.path.exists() and str(journal.path) in report.journals_retained
        assert run(_args(instance, "purge-db")).spam_rows_to_delete == 0


@pytest.mark.parametrize("kind", ["message_end", "compaction_end"])
def test_legacy_fork_checkpoint_resolves_same_pi_prefix_after_purge(instance, kind):
    root, _ = instance
    sid = "checkpoint"
    directory = root / "activations" / sid / "pi-session"
    directory.mkdir(parents=True)
    path = directory / "old_pi-id.jsonl"
    message = {"role": "assistant", "content": [{"type": "text", "text": "settled reply"}], "timestamp": 1}
    result = {"summary": "settled history", "firstKeptEntryId": "reply", "tokensBefore": 20}
    header = {"type": "session", "id": "pi-id", "cwd": str(directory), "version": 3}
    reply = {"type": "message", "id": "reply", "message": message}
    marker = (
        reply if kind == "message_end" else {"type": "compaction", "id": "compacted", "parentId": "reply", **result}
    )
    prefix = [reply] if kind == "message_end" else [reply, marker]
    after = {
        "type": "message",
        "id": "ahead",
        "parentId": marker["id"],
        "message": {"role": "user", "content": "too new"},
    }
    original = b"".join(json.dumps(row).encode() + b"\n" for row in [header, *prefix, after])
    path.write_bytes(original)
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, sid, task_ref="goal:job")
        store.append(sid, "job", "runner_ready", {"pi": {"sessionId": "pi-id"}})
        cutoff = store.append(sid, "job", kind, {"message": message} if kind == "message_end" else {"result": result})[
            "seq"
        ]

        def fork():
            events = store.fork_snapshot("job", cutoff)["events"]
            return _fork_transcript(directory, events, new_session_id="child", cwd=root / "child")[1]

        assert fork() == prefix
        run(_applied(instance, "export-legacy", "export.sqlite3"))
        run(_applied(instance, "purge-db", "purge.sqlite3"))
        body = store.fork_snapshot("job", cutoff)["events"][-1]["body"]
        assert body["fork_cutoff_digest"] and set(body) <= {"type", "message", "fork_cutoff_digest"}
        assert "content" not in body.get("message", {})
        assert path.read_bytes() == original and fork() == prefix
        # Identical native candidates are still ambiguous, even with a digest.
        with path.open("ab") as stream:
            stream.write(json.dumps({**marker, "id": "duplicate"}).encode() + b"\n")
        with pytest.raises(ValueError, match="unavailable or ambiguous"):
            fork()


def test_purge_retains_pipeline_test_intervals(instance):
    root, _ = instance
    store = Store(root / "state.sqlite3", migrate=False)
    sid = "telemetry"
    start = datetime(2026, 1, 1, tzinfo=UTC)
    with closing(store.db):
        _register(store, sid)
        for index, fields in enumerate(
            (
                {"args": {"command": "bazel test //pkg:target"}},
                {"input": {"command": "pytest"}},
                {"args": {"command": "bazel build //pkg:target"}, "input": {"command": "pytest"}},
                {"args": {"command": "bazel test //pkg:target"}, "is_test_command": False},
                {"args": {"command": "wrapped"}, "is_test_command": True},
            )
        ):
            at = start + timedelta(seconds=30 * index)
            store.append(
                sid,
                "job",
                "tool_execution_start",
                {
                    "toolName": "bash",
                    "toolCallId": str(index),
                    "recorded_at": at.isoformat(),
                    **fields,
                },
            )
            store.append(
                sid,
                "job",
                "tool_execution_end",
                {
                    "toolName": "bash",
                    "toolCallId": str(index),
                    "recorded_at": (at + timedelta(seconds=20)).isoformat(),
                },
            )

        def intervals():
            end = start + timedelta(minutes=3)
            result = []
            _tests(store, sid, result, start, end)
            return result, _account(result, start, end)["mend_test_s"]

        before = intervals()
        assert before[1] == 60
        run(_applied(instance, "export-legacy", "export.sqlite3"))
        run(_applied(instance, "purge-db", "purge.sqlite3"))
        assert intervals() == before
        starts = [event for event in store.events(sid, after=0) if event["type"] == "tool_execution_start"]
        assert [event["is_test_command"] for event in starts] == [True, True, False, False, True]
        assert all("args" not in event and "input" not in event for event in starts)


def test_lookout_transcript_preserves_legacy_prompt_text_and_result(instance):
    root, _ = instance
    store = Store(root / "state.sqlite3", migrate=False)
    sid = "lookout"
    with closing(store.db):
        _register(store, sid)
        prompt_seq = store.append(sid, "job", "activation_prompt", {"message": "activation_prompt text"})["seq"]
        verdict_seq = store.append(
            sid, "job", "qualification_verdict_recorded", {"verdict": "pass", "summary": "ready"}
        )["seq"]
        for kind in ("owner_message", "firestorm_notice"):
            store.append(sid, "job", kind, {"message": kind + " text"})
        store.append(
            sid,
            "job",
            "tool_execution_end",
            {
                "toolName": "bash",
                "isError": True,
                "result": {"content": [{"type": "text", "text": "tool output"}]},
            },
        )

        outcomes = [
            {"kind": "pr_review_recorded", "verdict": "approve", "summary": "ship"},
            {"kind": "repair_recorded", "outcome": "pull_request", "summary": "fixed"},
            {"kind": "worker_outcome_recorded", "outcome": "done"},
            {"kind": "agent_settled"},
            {"kind": "runner_stopped"},
        ]
        for row in outcomes:
            store.append(sid, "job", row["kind"], {k: v for k, v in row.items() if k != "kind"})

        async def transcript(after=0, limit=2):
            lookout = build_lookout(lambda: SimpleNamespace(store=store))
            items = []
            while True:
                page = await lookout._tool_manager.call_tool(
                    "transcript", {"session_id": sid, "after": after, "limit": limit}
                )
                assert len(page["items"]) <= limit
                items.extend({k: v for k, v in item.items() if k not in {"seq", "at"}} for item in page["items"])
                if not page["more"]:
                    return items, page["next_after"]
                assert page["next_after"] != after
                after = page["next_after"]

        before, _ = asyncio.run(transcript())
        assert before == [
            {"kind": "activation_prompt", "text": "activation_prompt text"},
            {"kind": "qualification_verdict_recorded", "verdict": "pass", "summary": "ready"},
            {"kind": "owner_message", "text": "owner_message text"},
            {"kind": "firestorm_notice", "text": "firestorm_notice text"},
            {"kind": "tool_result", "tool": "bash", "failed": True, "output": "tool output"},
            *outcomes,
        ]
        run(_applied(instance, "export-legacy", "export.sqlite3"))
        assert asyncio.run(transcript(limit=1))[0] == before
        run(_applied(instance, "purge-db", "purge.sqlite3"))
        assert asyncio.run(transcript(limit=3))[0] == before
        assert asyncio.run(transcript(after=prompt_seq))[0] == before[1:]
        assert asyncio.run(transcript(after=verdict_seq))[0] == before[2:]
        latest, cursor = asyncio.run(transcript(after=None, limit=7))
        assert latest == before[-7:]
        store.append(sid, "job", "repair_recorded", {"outcome": "pull_request", "summary": "later"})
        assert asyncio.run(transcript(after=cursor))[0] == [
            {"kind": "repair_recorded", "outcome": "pull_request", "summary": "later"},
        ]


def test_lookout_pages_archive_only_messages_between_sqlite_events(instance):
    root, archive = instance
    store = Store(root / "state.sqlite3", migrate=False)
    sid = "mixed-feed"
    journal = EventJournal(archive / sid / "events.jsonl", sid)
    with closing(store.db):
        _register(store, sid)
        store.append_runner_event(sid, journal.append(_record("mirrored")))
        journal.append(_record("archive only"))
        receipt = store.append(sid, "job", "qualification_verdict_recorded", {"summary": "ready"})["seq"]
        journal.append({"type": "runner_stopped"})
        run(_applied(instance, "export-legacy", "export.sqlite3"))
        run(_applied(instance, "purge-db", "purge.sqlite3"))

        async def check():
            lookout = build_lookout(lambda: SimpleNamespace(store=store))
            cursor = 0
            for field, value in (("text", "mirrored"), ("text", "archive only"), ("summary", "ready")):
                page = await lookout._tool_manager.call_tool(
                    "transcript", {"session_id": sid, "after": cursor, "limit": 1}
                )
                (item,) = page["items"]
                assert item[field] == value
                cursor = page["next_after"]
                assert page["more"] == (cursor != receipt)
            latest = await lookout._tool_manager.call_tool("transcript", {"session_id": sid, "after": None, "limit": 2})
            assert [item["kind"] for item in latest["items"]] == ["agent", "qualification_verdict_recorded"]
            assert latest["next_after"] == receipt

        asyncio.run(check())


def test_owner_locks_and_exact_journal_byte_cursor(instance):
    root, _ = instance
    state = root / "state.sqlite3"
    journal = EventJournal(root / "activations" / "legacy" / "events.jsonl", "legacy")
    store = Store(state, migrate=False)
    with closing(store.db):
        _register(store, "legacy")
        store.append_runner_event("legacy", journal.append(_record("body")))
        store.append_runner_event("legacy", journal.append({"type": "runner_stopped"}))
    run(_applied(instance, "export-legacy", "export.sqlite3"))
    for lock in (web_owner_path(state), root / "dispatch.lock"):
        with (
            owner_lock(lock, shared=lock == web_owner_path(state)),
            pytest.raises(RuntimeError, match="owner still holds"),
        ):
            run(_applied(instance, "purge-db", "blocked.sqlite3", "--reclaim-journals"))
        assert not (root.parent / "blocked.sqlite3").exists()
    _mailbox_at(root, journal, 2, byte_offset=journal.path.stat().st_size - 1)
    report = run(_applied(instance, "purge-db", "behind.sqlite3", "--reclaim-journals"))
    assert "byte cursor" in report.journals_retained[str(journal.path)]
    assert journal.path.is_file()

    # Same byte and sequence watermarks are not enough for a different archive.
    lines = journal.path.read_bytes().splitlines(keepends=True)
    recorded_at = json.loads(lines[-1])["recorded_at"].encode()
    lines[-1] = lines[-1].replace(recorded_at, b"x" * len(recorded_at))
    journal.path.write_bytes(b"".join(lines))
    _mailbox_at(root, journal, 2, byte_offset=journal.path.stat().st_size)
    report = run(_args(instance, "purge-db", "--reclaim-journals"))
    assert "replay receipts" in report.journals_retained[str(journal.path)]


@pytest.mark.parametrize("unsafe", ["partial", "identity", "duplicate", "symlink", "export-changed"])
def test_ambiguous_history_never_purged(instance, unsafe):
    root, archive = instance
    store = Store(root / "state.sqlite3", migrate=False)
    with closing(store.db):
        _register(store, "legacy")
        store.append("legacy", "job", "message_end", _record("keep me"))
        store.append("legacy", "job", "message_update", {})
    run(_applied(instance, "export-legacy", "export.sqlite3"))
    journal = archive / "legacy" / "events.jsonl"
    journal.parent.mkdir()
    if unsafe == "partial":
        journal.write_bytes(b'{"type":"message_end"}')
    elif unsafe == "identity":
        journal.write_bytes(b'{"type":"runner_stopped","activation_id":"different","sequence":1}\n')
    elif unsafe == "duplicate":
        EventJournal(journal, "legacy")
        EventJournal(root / "activations" / "legacy" / "events.jsonl", "legacy")
    elif unsafe == "symlink":
        unrelated = archive / "unrelated"
        unrelated.write_text("not a runner journal")
        journal.symlink_to(unrelated)
    else:
        exported = root / "legacy-transcripts" / f"{legacy_id('legacy')}.jsonl"
        exported.write_bytes(exported.read_bytes().replace(b"keep me", b"damaged"))
    with pytest.raises(ValueError, match="activation legacy:"):
        run(_applied(instance, "purge-db", "blocked.sqlite3", "--reclaim-journals"))
    with closing(sqlite3.connect(root / "state.sqlite3")) as db:
        assert db.execute("SELECT kind FROM event ORDER BY seq").fetchall() == [("message_end",), ("message_update",)]
    if unsafe != "export-changed":
        assert journal.exists()
