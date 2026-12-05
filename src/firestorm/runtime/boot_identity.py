"""Durable boot identity for a runner; never contains Pi transcript data."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

_BOOT_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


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
    except (PermissionError, OverflowError, ValueError):
        return False
    return False


def write_birth_marker(path: Path, *, activation_id: str, runner_sequence: int, replace_stopped: bool = False) -> None:
    marker = {
        "activation_id": activation_id,
        "boot_id": current_boot_id(),
        "runner_pid": os.getpid(),
        "runner_sequence": runner_sequence,
    }
    encoded = json.dumps(marker, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    if replace_stopped and path.exists():
        prior = read_birth_marker(path, activation_id)
        if not prior:
            raise RuntimeError("existing runner birth marker is invalid")
        try:
            os.kill(prior["runner_pid"], 0)
        except ProcessLookupError:
            pass
        else:
            raise RuntimeError("prior runner process is still alive")
    target = path.with_name(f".birth.{os.getpid()}.json") if replace_stopped else path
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
    ):
        return None
    return marker
