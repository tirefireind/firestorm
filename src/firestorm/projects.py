"""A project is a checkout on the Firestorm host. What an agent needs to work in it is read from
that checkout: the repository and its forge from `origin`, the branch work is trusted on from
origin's default. Who agents act as is the instance's, the same in every project.

Agents never work in the checkout itself; a watch clones from its origin into a clone of its own.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any

_URL = re.compile(r"^(?P<scheme>ssh|git|https?)://(?:[^@/]+@)?(?P<host>[^/:]+)(?::(?P<port>\d+))?/(?P<path>.+)$")
_SCP = re.compile(r"^(?:[^@/]+@)?(?P<host>[^:/]+):(?P<path>[^/].*)$")
_NAME = re.compile(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+")


def forge_of(origin: str) -> tuple[str, str]:
    """The forge's web address and the `owner/repo` an origin URL names. An ssh origin's forge is
    served over https on the same host; an http(s) origin is its own forge, port and all."""
    if found := _URL.match(origin):
        port = f":{found['port']}" if found["port"] else ""
        forge = (
            f"{found['scheme']}://{found['host']}{port}"
            if found["scheme"].startswith("http")
            else f"https://{found['host']}"
        )
    elif found := _SCP.match(origin):
        forge = f"https://{found['host']}"
    else:
        raise ValueError(f"origin {origin} is not a URL Firestorm can read a forge from")
    name = found["path"].strip("/").removesuffix(".git")
    if not _NAME.fullmatch(name):
        raise ValueError(f"origin {origin} does not name an owner/repo")
    return forge, name


def _git(root: Path | str, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, timeout=10, check=False)
    return done.stdout.strip() if done.returncode == 0 else ""


def validate_stormfile_path(stormfile_path: str | None) -> str:
    """Validate an optional repository-relative Stormfile file or directory path."""
    if stormfile_path is None:
        return ""
    raw = str(stormfile_path).strip()
    if not raw:
        return ""
    candidate = Path(raw)
    if candidate.is_absolute() or ".." in candidate.parts:
        raise ValueError("stormfile_path must be a relative path inside the repository")
    return candidate.as_posix()


def describe(path: str, *, stormfile_path: str = "") -> dict[str, Any]:
    """The project the checkout at `path` (or any directory inside it) is, read from it now."""
    given = Path(path).expanduser()
    if not given.is_absolute():
        raise ValueError(f"{path} is not an absolute path on the Firestorm host")
    if not given.is_dir():
        raise ValueError(f"there is no directory {given} on the Firestorm host")
    root = _git(given, "rev-parse", "--show-toplevel")
    if not root:
        raise ValueError(f"{given} is not a git checkout")
    origin = _git(root, "config", "--get", "remote.origin.url")
    if not origin:
        raise ValueError(f"the checkout at {root} has no origin remote to work against")
    forge, name = forge_of(origin)
    # Origin's default branch, as the checkout last heard it. A working branch is never policy.
    trusted = _git(root, "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD").removeprefix(
        "origin/"
    ) or "trunk"
    rel_stormfile = validate_stormfile_path(stormfile_path)
    source = Path(root) / rel_stormfile
    return {
        "path": root,
        "name": name,
        "forge": forge,
        "clone": origin,
        "trusted_ref": trusted,
        "stormfile_path": rel_stormfile,
        "has_stormfile": bool(rel_stormfile) and (source.is_file() or source.is_dir()),
    }
