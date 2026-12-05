"""Find the bounded driver records for new and legacy activation layouts."""

from __future__ import annotations

from pathlib import Path


def driver_directory(runner_root: Path, activation_id: str) -> Path:
    current = runner_root.parent / "driver" / activation_id
    if current.is_symlink():
        raise ValueError("driver directory must not be a symlink")
    if current.exists():
        if not current.is_dir():
            raise ValueError("driver directory is not a directory")
        return current
    return runner_root / activation_id
