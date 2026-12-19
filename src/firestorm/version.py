"""The console's version: what the pages it serves are made from, so a page left open can tell it is stale.

It is a digest of the package's own files (its code, templates, scripts, styles and queries), not of the process: a
restart on the same code keeps it, and a deploy that changes anything a page could depend on changes it."""

from __future__ import annotations

import hashlib
from importlib.resources import files
from importlib.resources.abc import Traversable


def content_version(root: Traversable) -> str:
    """A short digest of every file under `root` but compiled bytecode, by path and content."""
    found: list[tuple[str, bytes]] = []
    pending = [(root, "")]
    while pending:
        directory, prefix = pending.pop()
        for entry in directory.iterdir():
            if entry.name == "__pycache__" or entry.name.endswith(".pyc"):
                continue
            path = f"{prefix}{entry.name}"
            if entry.is_dir():
                pending.append((entry, f"{path}/"))
            else:
                found.append((path, entry.read_bytes()))
    digest = hashlib.sha256()
    for path, content in sorted(found):
        digest.update(f"{path}\0{len(content)}\0".encode())
        digest.update(content)
    return digest.hexdigest()[:12]


#: This console's version, as every page and its notifications feed report it.
SERVER_VERSION = content_version(files("firestorm"))
