"""Paths and filename components used by runner and Pi activations."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import TextIO

CHECKOUT_PIN = "checkout-pin.json"
ROOM_CONTEXT_FILE = "room-context.jsonl"
ACTIVATION_BAZEL_CACHE_DIR = "bazel-cache"
CANONICAL_WORKSPACE = Path("/workspace")

def checkout_identity(path: Path) -> list[str | int]:
    stat = path.stat()
    return [str(path.resolve()), stat.st_dev, stat.st_ino]


def read_checkout_pin(stream: TextIO) -> str | None:
    """The runner and Pi use the same host-published pin; missing/invalid content is not ready."""
    stream.seek(0)
    try:
        line = json.load(stream)
    except ValueError:
        return None
    return line if isinstance(line, str) and line.startswith("Checkout: ") else None


def write_checkout_pin(stream: TextIO, line: str | None) -> None:
    """Persist a ready or quarantined pin under its exclusive lock without replacing its bind inode."""
    stream.seek(0)
    stream.truncate()
    json.dump(line, stream)
    stream.flush()
    os.fsync(stream.fileno())


# Pi's CLI session ID grammar, bounded to fit a filename component.
_PI_SESSION_ID = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]{0,126}[A-Za-z0-9])?")


def valid_pi_session_id(value: object) -> bool:
    """Accept only IDs safe to use in Pi's CLI and transcript filenames/globs."""
    return isinstance(value, str) and _PI_SESSION_ID.fullmatch(value) is not None


def worker_pi_transcript(session_dir: Path, session_id: str) -> Path:
    """Select one regular saved transcript for this exact Pi ID."""
    if not valid_pi_session_id(session_id):
        raise ValueError("invalid worker Pi session ID")
    files = [path for path in session_dir.glob(f"*_{session_id}.jsonl") if path.stem.partition("_")[2] == session_id]
    if len(files) > 1:
        raise ValueError("previous worker Pi transcript is ambiguous")
    if not files or files[0].is_symlink() or not files[0].is_file():
        raise ValueError("previous worker Pi transcript is unavailable")
    return files[0].resolve()


def saved_transcript_cwd(transcript: Path, session_id: str) -> str | None:
    """Validate an exact resume without changing any indexed byte offsets."""
    with transcript.open("rb") as source:
        try:
            header = json.loads(source.readline())
        except ValueError:
            raise ValueError("saved Pi transcript has an invalid header") from None
    if not isinstance(header, dict) or header.get("type") != "session" or header.get("id") != session_id:
        raise ValueError("saved Pi transcript header does not match the selected session ID")
    # Pi migrates older versions in place on open. An exact resume must not do that.
    if header.get("version") != 3:
        raise ValueError("saved Pi transcript is not in append-only Pi session format (version 3)")
    cwd = header.get("cwd")
    return cwd if isinstance(cwd, str) else None


def session_files(session_dir: Path) -> Path:
    """Files kept beside a transcript, for as long as it: attachments too large for a prompt, read from here.

    Every activation that resumes the transcript, and a fork that copies it, finds them at the path it names."""
    return session_dir.parent / "files"


def control_cwd(session_dir: Path) -> Path:
    """Private cwd shared by read-only activations that use the same Pi session directory."""
    return session_dir.parent / "control-cwd"


def driver_directory(runner_root: Path, activation_id: str) -> Path:
    current = runner_root.parent / "driver" / activation_id
    if current.is_symlink():
        raise ValueError("driver directory must not be a symlink")
    if current.exists():
        if not current.is_dir():
            raise ValueError("driver directory is not a directory")
        return current
    return runner_root / activation_id
