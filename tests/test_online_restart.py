"""The online-restart check must detect session loss even if a PID is reused."""

import fcntl
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from firestorm.ops import online_restart, release
from firestorm.ops.online_restart import verify_survival


@pytest.mark.parametrize("fail", [False, True])
def test_release_switches_all_launcher_paths_and_rolls_back_a_failed_web_start(tmp_path, monkeypatch, fail):
    previous, candidate = tmp_path / "r1", tmp_path / "r2"
    env = tmp_path / "storm.env"
    rollback = tmp_path / "release-rollback.json"
    original = (
        f"FIRESTORM_INSTANCE_ROOT={tmp_path}\nFIRESTORM_CONFIG={tmp_path / 'dispatch.json'}\n"
        f"FIRESTORM_TMUX_SOCKET={tmp_path / 'tmux.sock'}\nAPPLICATION_NOTE={previous}\n"
        + "".join(f"FIRESTORM_{key}_BIN={previous / name}\n" for key, name in release.LAUNCHERS.items())
    )
    env.write_text(original)
    env.chmod(0o600)
    actions = []

    def control(*args, **_kwargs):
        if args[0] == "stop":
            assert rollback.is_file() and rollback.stat().st_mode & 0o777 == 0o600
            assert args[1:] == ("firestorm-dispatch@storm.service", "firestorm-web@storm.service")
            actions.append(("stop", release.release_selection(env.read_text())))
        return SimpleNamespace(returncode=1)

    def starts(_instance, component, selected, _url, _timeout):
        content = env.read_text()
        assert selected == release.release_selection(content)
        assert f"APPLICATION_NOTE={previous}\n" in content
        assert env.stat().st_mode & 0o777 == 0o600
        actions.append((component, selected))
        if fail and component == "web" and selected == candidate:
            raise RuntimeError("broken candidate")

    monkeypatch.setattr(release, "preflight", lambda selected: actions.append(("preflight", selected)))
    monkeypatch.setattr(release, "systemctl", control)
    monkeypatch.setattr(release, "starts", starts)
    monkeypatch.setattr(release, "protected_processes", lambda *_: {42: (42, 99)})
    probe = "http://127.0.0.1:8766/"
    if fail:
        with pytest.raises(RuntimeError, match="broken candidate"):
            release.activate("storm", env, candidate, probe, 1)
        assert actions == [
            ("preflight", candidate),
            ("stop", previous),
            ("web", candidate),
            ("stop", candidate),
            ("web", previous),
            ("dispatch", previous),
        ]
        assert env.read_text() == original
    else:
        release.activate("storm", env, candidate, probe, 1)
        assert actions == [("preflight", candidate), ("stop", previous), ("web", candidate), ("dispatch", candidate)]
    assert not rollback.exists()


@pytest.mark.parametrize(("lock_held", "status"), [(True, 75), (False, 1)])
def test_release_cli_reserves_tempfail_for_lock_contention(tmp_path, monkeypatch, capsys, lock_held, status):
    env = tmp_path / "storm.env"
    env.write_text(
        f"FIRESTORM_INSTANCE_ROOT={tmp_path}\nFIRESTORM_CONFIG={tmp_path / 'dispatch.json'}\n"
        f"FIRESTORM_TMUX_SOCKET={tmp_path / 'tmux.sock'}\n"
        + "".join(f"FIRESTORM_{key}_BIN={tmp_path / 'r1' / name}\n" for key, name in release.LAUNCHERS.items())
    )
    monkeypatch.setattr(
        sys, "argv", ["activate_release", "storm", str(tmp_path / "r2"), "--url=http://localhost/", f"--env-file={env}"]
    )

    def preflight(_release):
        assert not lock_held
        raise BlockingIOError("Resource temporarily unavailable in preflight")

    monkeypatch.setattr(release, "preflight", preflight)
    with (tmp_path / "release.lock").open("a") as lock:
        if lock_held:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(SystemExit) as exc:
            release.main()
    assert exc.value.code == status
    assert ("release.lock" if lock_held else "in preflight") in capsys.readouterr().err


def test_online_restart_reconnects_durable_websocket_feeds(monkeypatch):
    packets = [
        {"type": "notifications", "items": []},
        {
            "type": "sessions",
            "job_id": "job a",
            "sessions": [{"id": "worker/1", "status": "running", "last_event_seq": 8}],
        },
        {"session_id": "worker/1", "seq": 8},
    ]
    urls = []

    class Socket:
        def __init__(self, packet):
            self.packet = packet

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def recv(self, *, timeout):
            assert timeout == 2
            return json.dumps(self.packet)

    def connect(url, *, open_timeout):
        urls.append(url)
        assert open_timeout == 2
        return Socket(packets.pop(0))

    monkeypatch.setattr(online_restart, "connect", connect)
    online_restart.websocket_healthy("http://127.0.0.1:8765/", ("job a",))
    assert urls == [
        "ws://127.0.0.1:8765/ws/notifications",
        "ws://127.0.0.1:8765/ws/jobs/job%20a/sessions",
        "ws://127.0.0.1:8765/ws/sessions/worker%2F1?after=7",
    ]


@pytest.mark.parametrize(
    "bad_event",
    [
        {"session_id": "another-worker", "seq": 8},
        {"session_id": "worker", "seq": 7},
    ],
)
def test_online_restart_rejects_broken_chat_replay(monkeypatch, bad_event):
    packets = [
        {"type": "notifications", "items": []},
        {
            "type": "sessions",
            "job_id": "job-a",
            "sessions": [{"id": "worker", "status": "running", "last_event_seq": 8}],
        },
        bad_event,
    ]

    class Socket:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def recv(self, *, timeout):
            assert timeout == 2
            return json.dumps(packets.pop(0))

    monkeypatch.setattr(online_restart, "connect", lambda *_args, **_kwargs: Socket())
    with pytest.raises(RuntimeError, match="chat tail did not replay"):
        online_restart.websocket_healthy("https://example.test/", ("job-a",))


def test_online_restart_tracks_pi_below_runner(monkeypatch):
    """A pane's grandchild Pi process must be part of the survival check."""
    monkeypatch.setattr(online_restart.subprocess, "check_output", lambda *_args, **_kwargs: "100\n")
    children = {100: "101", 101: "102", 102: "103", 103: ""}
    births = {100: 10, 101: 11, 102: 12, 103: 13}

    def fake_read_text(path):
        pid = int(path.parts[2])
        if path.name == "comm":
            return "pi" if pid == 102 else "runner"
        if path.name == "children":
            return children[pid]
        assert path.name == "stat"
        return f"{pid} (process) S " + "0 " * 18 + str(births[pid])

    monkeypatch.setattr(Path, "read_text", fake_read_text)
    before = online_restart.protected_processes(Path("/instance/tmux.sock"))
    assert before == {100: (100, 10), 101: (101, 11), 102: (102, 12)}

    children[101] = ""
    after = online_restart.protected_processes(Path("/instance/tmux.sock"))
    with pytest.raises(RuntimeError, match="102"):
        verify_survival(before, after, ({}, {}), ({}, {}))


def test_online_restart_ignores_bazel_server_sibling_of_pi(monkeypatch):
    monkeypatch.setattr(online_restart.subprocess, "check_output", lambda *_args, **_kwargs: "100\n")
    children = {100: "101", 101: "102 104", 102: "103", 103: "", 104: ""}
    comm = {100: "python3", 101: "bwrap", 102: "bwrap", 103: "pi", 104: "java"}

    def fake_read_text(path):
        pid = int(path.parts[2])
        if path.name == "comm":
            return comm[pid]
        if path.name == "children":
            return children[pid]
        assert path.name == "stat"
        return f"{pid} (process) S " + "0 " * 18 + str(pid + 1000)

    monkeypatch.setattr(Path, "read_text", fake_read_text)
    before = online_restart.protected_processes(Path("/instance/tmux.sock"))
    assert set(before) == {100, 101, 102, 103}
    children[101] = "102"
    after = online_restart.protected_processes(Path("/instance/tmux.sock"))
    verify_survival(before, after, ({}, {}), ({}, {}))
    children[102] = ""
    with pytest.raises(RuntimeError, match="103"):
        verify_survival(before, online_restart.protected_processes(Path("/instance/tmux.sock")), ({}, {}), ({}, {}))


def test_online_restart_allows_only_a_durable_clean_runner_exit(tmp_path):
    activation_id = "worker-1"
    session = f"firestorm-{activation_id}"
    markers = tmp_path / "driver" / activation_id
    private = tmp_path / "activations" / activation_id
    markers.mkdir(parents=True)
    private.mkdir(parents=True)
    (markers / "birth.json").write_text(json.dumps({"activation_id": activation_id, "runner_pid": 101}))
    exit_path = markers / "exit.json"
    exit_path.write_text(
        json.dumps(
            {
                "activation_id": activation_id,
                "runner_pid": 101,
                "pi_returncode": 0,
                "journal_sequence": 42,
                "stop_command_id": "stop:worker-1",
            }
        )
    )
    (private / "events.jsonl").write_text(
        json.dumps({"type": "runner_stopped", "sequence": 42, "stop_command_id": "stop:worker-1"}) + "\n"
    )
    before = {100: (100, 10), 101: (101, 11), 102: (102, 12)}
    owners = {100: session, 101: session, 102: session}
    clean = online_restart.clean_exited_sessions(tmp_path, owners, {})
    assert clean == {session}
    verify_survival(before, {}, ({}, {}), ({}, {}), before_owners=owners, clean_exits=clean)

    exit_path.unlink()
    clean = online_restart.clean_exited_sessions(tmp_path, owners, {})
    assert clean == set()
    with pytest.raises(RuntimeError, match="process changed"):
        verify_survival(before, {}, ({}, {}), ({}, {}), before_owners=owners, clean_exits=clean)


def test_online_restart_accepts_durable_progress():
    verify_survival(
        {10: (10, 100), 11: (11, 101)},
        {10: (10, 100), 11: (11, 101), 12: (12, 102)},
        ({"worker": 33}, {"job-a": 2727, "other": 12}),
        ({"worker": 34}, {"job-a": 2728, "other": 12}),
    )


@pytest.mark.parametrize(
    "after_processes,after_cursors",
    [
        ({10: (10, 100)}, ({"worker": 33}, {"job-a": 2727, "other": 12})),
        ({10: (10, 100), 11: (11, 999)}, ({"worker": 33}, {"job-a": 2727, "other": 12})),
        ({10: (10, 100), 11: (11, 101)}, ({"worker": 32}, {"job-a": 2727, "other": 12})),
        ({10: (10, 100), 11: (11, 101)}, ({"worker": 33}, {"job-a": 2726, "other": 12})),
        ({10: (10, 100), 11: (11, 101)}, ({"worker": 33}, {"job-a": 2727, "other": 11})),
    ],
)
def test_online_restart_rejects_lost_process_or_cursor(after_processes, after_cursors):
    with pytest.raises(RuntimeError):
        verify_survival(
            {10: (10, 100), 11: (11, 101)},
            after_processes,
            ({"worker": 33}, {"job-a": 2727, "other": 12}),
            after_cursors,
        )
