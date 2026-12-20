"""Keep offline storage maintenance out of resident console and dispatcher ownership."""

from __future__ import annotations

import fcntl
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def owner_lock(path: Path, *, shared: bool = False) -> Iterator[None]:
    """An advisory lock held for the lifetime of an owner, not a PID file."""
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
    try:
        try:
            fcntl.flock(fd, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"Firestorm owner still holds {path}") from exc
        yield
    finally:
        os.close(fd)


def web_owner_path(state: Path) -> Path:
    state = state.resolve()
    return state.with_name(state.name + ".owner.lock")
