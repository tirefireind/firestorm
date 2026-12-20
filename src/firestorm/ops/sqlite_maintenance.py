"""Filesystem and SQLite safeguards shared by offline maintenance commands."""

import os
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path

from firestorm._health_queries import Queries as HealthQueries


def absolute_path(path: Path) -> Path:
    # Bazel's binary runs from runfiles, not the caller's workspace.
    cwd = Path(os.environ.get("BUILD_WORKING_DIRECTORY", Path.cwd()))
    return Path(os.path.abspath(cwd / path.expanduser()))


def sync_path(path: Path, *, directory: bool = False) -> None:
    fd = os.open(path, os.O_RDONLY | (os.O_DIRECTORY if directory else 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def quick_check(db: sqlite3.Connection) -> None:
    if HealthQueries(db).quick_check().quick_check != "ok":
        raise ValueError("SQLite quick_check failed")


def backup_database(db: sqlite3.Connection, path: Path) -> None:
    # Reserve the name before sqlite opens it; never overwrite a prior backup.
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    try:
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = path.with_name(path.name + suffix)
            if os.path.lexists(sidecar):
                raise ValueError(f"backup destination has an existing SQLite sidecar: {sidecar}")
        with closing(sqlite3.connect(path)) as target:
            db.backup(target)
            quick_check(target)
        sync_path(path)
        sync_path(path.parent, directory=True)
    except BaseException:
        path.unlink()
        raise


def database_bytes(state: Path) -> int:
    try:
        wal_bytes = state.with_name(state.name + "-wal").stat().st_size
    except FileNotFoundError:
        wal_bytes = 0
    return state.stat().st_size + wal_bytes


def require_space(path: Path, needed: int, operation: str) -> None:
    if shutil.disk_usage(path).free < needed:
        raise ValueError(f"{operation} needs at least {needed} free bytes on {path}")


def space_for_vacuum(state: Path) -> None:
    # SQLite can need up to twice the original DB size in free space.
    require_space(state.parent, 2 * database_bytes(state), "VACUUM")
