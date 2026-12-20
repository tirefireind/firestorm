"""Verify that web/dispatch can restart while tmux runners and Pi stay online."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from contextlib import closing
from pathlib import Path
from urllib.parse import quote, urlsplit
from urllib.request import urlopen

from firestorm._health_queries import Queries as HealthQueries
from firestorm._queries import Queries as ConsoleQueries
from websockets.sync.client import connect

from firestorm.connections import Database, read_only
from firestorm.runtime.journal import last_complete_line, runner_journal_path


def process_identity(pid: int) -> tuple[int, int]:
    """Include Linux start time so PID reuse cannot masquerade as survival."""
    stat = Path(f"/proc/{pid}/stat").read_text()
    return pid, int(stat.rsplit(") ", 1)[1].split()[19])


def protected_processes(socket: Path, owners: dict[int, str] | None = None) -> dict[int, tuple[int, int]]:
    output = subprocess.check_output(
        [
            "tmux",
            "-S",
            str(socket),
            "list-panes",
            "-a",
            "-F",
            "#{pane_pid}" if owners is None else "#{session_name} #{pane_pid}",
        ],
        text=True,
    )
    pending = (
        [(int(line), "") for line in output.splitlines() if line.strip()]
        if owners is None
        else [(int(line.rsplit(" ", 1)[1]), line.rsplit(" ", 1)[0]) for line in output.splitlines() if line.strip()]
    )
    pids: set[int] = set()
    while pending:
        pid, session = pending.pop()
        if pid in pids:
            continue
        pids.add(pid)
        if owners is not None:
            owners[pid] = session
        # Protect the runner, sandbox wrappers, and Pi. Bazel servers can be
        # siblings of Pi under bwrap and may exit during the restart check.
        comm = Path(f"/proc/{pid}/comm").read_text().strip()
        if comm == "pi":
            continue
        children = Path(f"/proc/{pid}/task/{pid}/children").read_text()
        for child in children.split():
            if comm == "bwrap":
                try:
                    child_comm = Path(f"/proc/{child}/comm").read_text().strip()
                except FileNotFoundError:
                    continue
                if child_comm not in {"bwrap", "pi"}:
                    continue
            pending.append((int(child), session))
    return {pid: process_identity(pid) for pid in sorted(pids)}


def clean_exited_sessions(instance_root: Path, before_owners: dict[int, str], after_owners: dict[int, str]) -> set[str]:
    """Exclude only panes with an exact durable clean-stop receipt."""
    exited = set(before_owners.values()) - set(after_owners.values())
    clean = set()
    for session in exited:
        if not session.startswith("firestorm-") or session == "firestorm-hold":
            continue
        activation_id = session.removeprefix("firestorm-")
        private = instance_root / "activations" / activation_id
        markers = instance_root / "driver" / activation_id
        birth_path = markers / "birth.json"
        exit_path = markers / "exit.json"
        if not birth_path.is_file():
            birth_path = private / "birth.json"
        if not exit_path.is_file():
            exit_path = private / "exit.json"
        journal = runner_journal_path(private)
        if not birth_path.is_file() or not exit_path.is_file() or not journal.is_file():
            continue
        try:
            birth, stopped = json.loads(birth_path.read_text()), json.loads(exit_path.read_text())
            with journal.open("rb") as stream:
                last = json.loads(last_complete_line(stream, journal.stat().st_size) or b"{}")
        except (OSError, ValueError, IndexError):
            continue
        runner_pid = birth.get("runner_pid")
        if (
            runner_pid in before_owners
            and before_owners[runner_pid] == session
            and stopped.get("activation_id") == activation_id
            and stopped.get("runner_pid") == runner_pid
            and stopped.get("pi_returncode") == 0
            and last.get("activation_id") == activation_id
            and last.get("type") == "runner_stopped"
            and last.get("sequence") == stopped.get("journal_sequence")
            and last.get("stop_command_id") == stopped.get("stop_command_id")
            and stopped.get("stop_command_id")
        ):
            clean.add(session)
    return clean


def sqlite_health(path: Path, *, database: Database, quick_check: bool = False) -> None:
    with closing(read_only(path, database=database)) as db:
        health = HealthQueries(db)
        health.schema_version()
        if quick_check and health.quick_check().quick_check != "ok":
            raise RuntimeError(f"SQLite quick_check failed: {path}")


def cursors(
    web_state: Path, dispatch_state: Path, *, quick_check: bool = False
) -> tuple[dict[str, int], dict[str, int]]:
    sqlite_health(web_state, database="web", quick_check=quick_check)
    sqlite_health(dispatch_state, database="dispatch", quick_check=quick_check)
    with closing(read_only(web_state, database="web")) as db:
        web = {row.id: row.runner_cursor for row in ConsoleQueries(db).session_cursors().fetchall()}
    return web, {}


def service_pid(instance: str, component: str) -> int:
    unit = f"firestorm-{component}@{instance}.service"
    state, pid = subprocess.check_output(
        ["systemctl", "--user", "show", unit, "-p", "ActiveState", "-p", "MainPID", "--value"], text=True
    ).splitlines()
    if state != "active" or int(pid) <= 0:
        raise RuntimeError(f"{unit} is not active: {state}, PID {pid}")
    return int(pid)


def http_healthy(url: str) -> None:
    with urlopen(url, timeout=2) as response:
        if response.status != 200:
            raise RuntimeError(f"HTTP {response.status}: {url}")


def websocket_url(url: str, path: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"invalid web health URL: {url}")
    scheme = "wss" if parsed.scheme == "https" else "ws"
    return f"{scheme}://{parsed.netloc}{path}"


def websocket_healthy(url: str, job_ids: tuple[str, ...]) -> None:
    """Exercise the browser's durable feeds after a web process replacement."""
    with connect(websocket_url(url, "/ws/notifications"), open_timeout=2) as socket:
        packet = json.loads(socket.recv(timeout=2))
        if packet.get("type") != "notifications" or not isinstance(packet.get("items"), list):
            raise RuntimeError("notification WebSocket did not return its durable inbox")
    for job_id in job_ids:
        path = "/ws/jobs/" + quote(job_id, safe="") + "/sessions"
        with connect(websocket_url(url, path), open_timeout=2) as socket:
            packet = json.loads(socket.recv(timeout=2))
            if packet.get("type") != "sessions" or packet.get("job_id") != job_id:
                raise RuntimeError(f"session WebSocket did not return job {job_id}")
            sessions = packet.get("sessions")
            if not isinstance(sessions, list):
                raise RuntimeError(f"session WebSocket returned no session list for {job_id}")
        active = next(
            (
                session
                for session in sessions
                if session.get("status") in {"running", "unknown"} and session.get("last_event_seq", 0) > 0
            ),
            None,
        )
        if active is None:
            continue
        expected_sequence = active["last_event_seq"]
        path = "/ws/sessions/" + quote(active["id"], safe="") + f"?after={expected_sequence - 1}"
        with connect(websocket_url(url, path), open_timeout=2) as socket:
            event = json.loads(socket.recv(timeout=2))
            if event.get("session_id") != active["id"] or event.get("seq") != expected_sequence:
                raise RuntimeError(f"chat tail did not replay session {active['id']}")


def wait_healthy(instance: str, component: str, url: str, timeout: float) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            pid = service_pid(instance, component)
            http_healthy(url)
            return pid
        except (OSError, RuntimeError, ValueError, IndexError):
            time.sleep(0.25)
    raise RuntimeError(f"firestorm-{component}@{instance} did not become healthy in {timeout:g}s")


def verify_survival(
    before: dict[int, tuple[int, int]],
    after: dict[int, tuple[int, int]],
    before_cursors: tuple[dict[str, int], dict[str, int]],
    after_cursors: tuple[dict[str, int], dict[str, int]],
    *,
    before_owners: dict[int, str] | None = None,
    clean_exits: set[str] | None = None,
) -> None:
    missing = [
        pid
        for pid, identity in before.items()
        if after.get(pid) != identity
        and (before_owners is None or clean_exits is None or before_owners.get(pid) not in clean_exits)
    ]
    if missing:
        raise RuntimeError(f"tmux runner or child process changed during restart: {missing}")
    old_web, old_dispatch = before_cursors
    new_web, new_dispatch = after_cursors
    regressed = [session for session, cursor in old_web.items() if new_web.get(session, -1) < cursor]
    dispatch_regressed = [key for key, cursor in old_dispatch.items() if new_dispatch.get(key, -1) < cursor]
    if regressed or dispatch_regressed:
        raise RuntimeError(f"durable cursor regressed: sessions={regressed}, dispatch={dispatch_regressed}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--instance", required=True)
    parser.add_argument("--config", required=True, type=Path, help="dispatch JSON configuration")
    parser.add_argument("--url", required=True, help="web health URL")
    parser.add_argument("--component", choices=("web", "dispatch", "both"), default="both")
    parser.add_argument("--job", action="append", default=[], help="job IDs whose WebSocket feeds should be checked")
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--quick-check", action="store_true", help="also scan both databases for integrity errors")
    args = parser.parse_args()
    config = json.loads(args.config.read_text())
    root = Path(config["instance_root"])
    socket = root / "tmux/tmux.sock"
    web_state = Path(config["web_state"])
    dispatch_state = root / "dispatch.sqlite3"
    job_ids = tuple(args.job)
    before_owners: dict[int, str] = {}
    before_processes = protected_processes(socket, before_owners)
    if len(before_processes) < 3:
        raise RuntimeError("expected a hold pane and an active runner with a Pi child")
    before_cursors = cursors(web_state, dispatch_state, quick_check=args.quick_check)
    http_healthy(args.url)
    websocket_healthy(args.url, job_ids)
    components = ("web", "dispatch") if args.component == "both" else (args.component,)
    observed_units = ("web", "dispatch")
    for component in components:
        old_pids = {unit: service_pid(args.instance, unit) for unit in observed_units}
        old_pid = old_pids[component]
        subprocess.run(["systemctl", "--user", "restart", f"firestorm-{component}@{args.instance}.service"], check=True)
        new_pid = wait_healthy(args.instance, component, args.url, args.timeout)
        if new_pid == old_pid or any(
            service_pid(args.instance, unit) != pid for unit, pid in old_pids.items() if unit != component
        ):
            raise RuntimeError(f"unexpected service PID transition after {component} restart")
        after_owners: dict[int, str] = {}
        after_processes = protected_processes(socket, after_owners)
        after_cursors = cursors(web_state, dispatch_state, quick_check=args.quick_check)
        clean_exits = clean_exited_sessions(root, before_owners, after_owners)
        verify_survival(
            before_processes,
            after_processes,
            before_cursors,
            after_cursors,
            before_owners=before_owners,
            clean_exits=clean_exits,
        )
        websocket_healthy(args.url, job_ids)
        if service_pid(args.instance, component) != new_pid or any(
            service_pid(args.instance, unit) != pid for unit, pid in old_pids.items() if unit != component
        ):
            raise RuntimeError(f"service PID changed again while verifying {component} restart")
        print(
            json.dumps(
                {
                    "restarted": component,
                    "old_pid": old_pid,
                    "new_pid": new_pid,
                    "protected_processes": sorted(before_processes),
                    "clean_exits": sorted(clean_exits),
                    "web_sessions": len(after_cursors[0]),
                }
            )
        )
        before_processes, before_cursors, before_owners = after_processes, after_cursors, after_owners


if __name__ == "__main__":
    main()
