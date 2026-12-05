"""Reversibly suspend the local processes of one runner, retaining its live Pi session."""

from __future__ import annotations

import json
import os
import select
import signal
import time
from pathlib import Path
from typing import Any

from firestorm.runtime.boot_identity import current_boot_id
from firestorm.runtime.pidfd import open_pidfd, signal_pidfd

_PAUSE_FILE = "storm-suspension.json"


def _state(root: Path) -> dict[str, Any] | None:
    try:
        data = json.loads((root / _PAUSE_FILE).read_text())
    except FileNotFoundError:
        return None
    return data if data["boot"] == current_boot_id() else None


def suspension_clock(root: Path) -> tuple[bool, float]:
    """Return whether an activation is suspended and the time spent suspended so far."""
    state = _state(root)
    if state is None:
        return False, 0
    began = state["began"]
    return began is not None, state["elapsed"] + (max(0, time.monotonic() - began) if began is not None else 0)


def _write(root: Path, state: dict[str, Any]) -> None:
    path = root / _PAUSE_FILE
    temporary = path.with_name(f".{_PAUSE_FILE}.{os.getpid()}")
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(state, stream, separators=(",", ":"))
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _process(pid: int) -> tuple[str, int, int] | None:
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split()
    except FileNotFoundError:
        return None
    return (fields[0], int(fields[1]), int(fields[19])) if fields and fields[0] not in {"Z", "X"} else None


def _children(pid: int) -> set[int]:
    children = set()
    for task in Path(f"/proc/{pid}/task").glob("*/children"):
        try:
            children.update(int(child) for child in task.read_text().split())
        except FileNotFoundError:
            continue
    return children


def _exited(descriptor: int) -> bool:
    poll = select.poll()
    poll.register(descriptor, select.POLLIN)
    return bool(poll.poll(0))


def _suspend_child(pid: int, parent: int, parent_fd: int, root: Path, state: dict[str, Any]) -> bool:
    try:
        descriptor = open_pidfd(pid)
    except ProcessLookupError:
        return True
    try:
        observed = _process(pid)
        if observed is None or observed[1] != parent or _exited(parent_fd):
            return True
        if observed[0] not in {"T", "t"}:
            identity = [pid, observed[2]]
            if identity not in state["held"]:
                state["held"].append(identity)
                # Record ownership before signaling so a restarted dispatcher can release it.
                _write(root, state)
            signal_pidfd(descriptor, signal.SIGSTOP)
            deadline = time.monotonic() + 0.25
            while time.monotonic() < deadline:
                current = _process(pid)
                if current is None or current[2] != observed[2]:
                    return True
                if current[0] in {"T", "t"}:
                    break
                time.sleep(0.01)
            else:
                return False
        results = [_suspend_child(child, pid, descriptor, root, state) for child in sorted(_children(pid))]
        return all(results)
    except ProcessLookupError:
        return True
    finally:
        os.close(descriptor)


def suspend_activation(root: Path, runner_pid: int, runner_fd: int) -> bool:
    """Suspend Pi and its local tools, leaving the runner available for journal reads."""
    observed = _process(runner_pid)
    if observed is None or _exited(runner_fd):
        return True
    state = _state(root)
    if state is None:
        state = {"boot": current_boot_id(), "elapsed": 0, "runner": None, "began": None, "held": []}
    identity = [runner_pid, observed[2]]
    if state["began"] is None:
        state.update(began=time.monotonic(), runner=identity, held=[])
        _write(root, state)
    elif state["runner"] != identity:
        return False
    children = _children(runner_pid)
    if not children:
        # A just-born runner may still be opening Pi.
        return False
    results = [_suspend_child(child, runner_pid, runner_fd, root, state) for child in sorted(children)]
    return all(results)


def resume_activation(root: Path) -> bool:
    """Release only the process births recorded by this activation's suspension."""
    state = _state(root)
    if state is None or state["began"] is None:
        return True
    for pid, started in reversed(state["held"]):
        try:
            descriptor = open_pidfd(pid)
        except ProcessLookupError:
            continue
        try:
            observed = _process(pid)
            if observed and observed[2] == started:
                signal_pidfd(descriptor, signal.SIGCONT)
        except ProcessLookupError:
            pass
        finally:
            os.close(descriptor)
    state.update(elapsed=state["elapsed"] + max(0, time.monotonic() - state["began"]), began=None, held=[])
    _write(root, state)
    return True
