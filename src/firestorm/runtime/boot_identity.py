"""Durable boot identity for a runner; never contains Pi transcript data."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

_BOOT_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_CLOCK_SKEW_SECONDS = 10.0


def current_boot_id() -> str:
    try:
        value = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError as exc:
        raise RuntimeError("host boot identity is unavailable") from exc
    if not _BOOT_ID.fullmatch(value):
        raise RuntimeError("host boot identity is invalid")
    return value


def runner_pid_absent(pid: int) -> bool:
    """Require a definitive ESRCH before treating a same-boot runner as gone."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except (OSError, OverflowError, ValueError):
        return False
    return False


def _process_start_ticks(pid: int) -> int | None:
    try:
        raw = Path(f"/proc/{pid}/stat").read_bytes()
        # comm (field 2) can contain spaces, parentheses and non-UTF-8 bytes.
        _, closing, fields = raw.rpartition(b")")
        if closing:
            ticks = int(fields.split()[19])  # starttime (field 22); suffix starts at field 3.
            return ticks if ticks > 0 else None
    except (OSError, IndexError, ValueError):
        pass
    return None


def _process_start_epoch(ticks: int) -> float | None:
    try:
        hz = os.sysconf("SC_CLK_TCK")
        if hz > 0:
            for line in Path("/proc/stat").read_bytes().splitlines():
                name, _, value = line.partition(b" ")
                if name == b"btime":
                    boot_epoch = int(value)
                    return boot_epoch + ticks / hz if boot_epoch > 0 else None
    except (OSError, ValueError, OverflowError):
        pass
    return None


def birth_marker_pid_absent(marker: dict[str, Any], *, birth_path: Path | None = None) -> bool:
    """Prove a validated same-boot marker's runner is gone, or return False."""
    pid = marker["runner_pid"]
    if runner_pid_absent(pid):
        return True

    ticks = _process_start_ticks(pid)
    if "process_start_ticks" in marker:
        return ticks is not None and ticks != marker["process_start_ticks"]

    if birth_path is not None and ticks is not None:
        start = _process_start_epoch(ticks)
        if start is not None:
            try:
                # Legacy markers were written after startup. Allow for clock skew
                # and the second resolution of Linux's boot wall-clock timestamp.
                if start > birth_path.stat().st_mtime + _CLOCK_SKEW_SECONDS:
                    return True
            except OSError:
                pass

    # ActivationManager passes --activation-id to runner_main, where it is
    # required. Only a readable, non-empty argument vector is negative evidence.
    try:
        cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return False
    return (
        cmdline.endswith(b"\0") and bool(cmdline.strip(b"\0")) and marker["activation_id"] not in os.fsdecode(cmdline)
    )


def write_birth_marker(path: Path, *, activation_id: str, runner_sequence: int, replace_stopped: bool = False) -> None:
    pid = os.getpid()
    boot_id = current_boot_id()
    marker = {
        "activation_id": activation_id,
        "boot_id": boot_id,
        "runner_pid": pid,
        "runner_sequence": runner_sequence,
    }
    if (ticks := _process_start_ticks(pid)) is not None:
        marker["process_start_ticks"] = ticks
    encoded = json.dumps(marker, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    if replace_stopped and path.exists():
        prior = read_birth_marker(path, activation_id)
        if prior is None:
            raise RuntimeError("existing runner birth marker is invalid")
        if prior["boot_id"] == boot_id and not birth_marker_pid_absent(prior, birth_path=path):
            raise RuntimeError("prior runner process is still alive")
    target = path.with_name(f".birth.{pid}.json") if replace_stopped else path
    fd = os.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        remaining = memoryview(encoded)
        while remaining:
            remaining = remaining[os.write(fd, remaining) :]
        os.fsync(fd)
    finally:
        os.close(fd)
    if replace_stopped:
        os.replace(target, path)
    parent_fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(parent_fd)
    finally:
        os.close(parent_fd)


def read_birth_marker(path: Path, activation_id: str) -> dict[str, Any] | None:
    try:
        if path.stat().st_size > 4096:
            return None
        marker = json.loads(path.read_text())
    except (OSError, ValueError, TypeError):
        return None
    if (
        not isinstance(marker, dict)
        or marker.get("activation_id") != activation_id
        or not isinstance(marker.get("boot_id"), str)
        or not _BOOT_ID.fullmatch(marker["boot_id"])
        or type(marker.get("runner_pid")) is not int
        or marker["runner_pid"] < 1
        or type(marker.get("runner_sequence")) is not int
        or marker["runner_sequence"] < 1
        or (
            "process_start_ticks" in marker
            and (type(marker["process_start_ticks"]) is not int or marker["process_start_ticks"] < 1)
        )
    ):
        return None
    return marker
