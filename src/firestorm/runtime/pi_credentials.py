"""Opaque snapshots of Pi's host-side auth cache, never credential values."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

# A confirmed absent provider can be compared to a later addition. None
# denotes an unknown value, not absence.
ABSENT = ""
Stamp = tuple[int, ...] | None


def auth_path(bound: Path | None = None) -> Path:
    if bound is not None:
        if not bound.is_absolute() or bound.name != "auth.json":
            raise ValueError("Pi credential cache must be an absolute auth.json path")
        return bound
    directory = os.environ.get("PI_CODING_AGENT_DIR")
    return (Path(directory).absolute() if directory else Path.home() / ".pi/agent") / "auth.json"


def credential_stamp(path: Path) -> Stamp:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return ()
    except OSError:
        return None
    # Include inode for atomic replacement, and ctime for permission changes and
    # writes that preserve mtime/size. Atime is not a change signal.
    return stat.st_dev, stat.st_ino, stat.st_mtime_ns, stat.st_ctime_ns, stat.st_size


class CredentialCache:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._stamp: Stamp = None
        self._digests: dict[str, str] | None = None

    def fingerprint(self, provider: str) -> str | None:
        """Return the current provider digest, never a stale snapshot."""
        return self._read_fingerprint(provider, credential_stamp(self.path))

    def settlement_baseline(self, provider: str) -> str | None:
        stamp = credential_stamp(self.path)
        current = self._read_fingerprint(provider, stamp)
        if current is not None:
            return current
        # Keep the last trustworthy value across a broken write or unlink. If
        # there was no observation yet, confirmed absence (unlike invalid JSON
        # or a permission error) lets first-time credential creation recover.
        previous = self._last_fingerprint(provider)
        return ABSENT if stamp == () and previous is None else previous

    def _read_fingerprint(self, provider: str, stamp: Stamp) -> str | None:
        if not stamp:
            return None
        if stamp != self._stamp:
            try:
                entries = json.loads(self.path.read_bytes())
                if not isinstance(entries, dict) or any(not isinstance(entry, dict) for entry in entries.values()):
                    return None
                digests = {
                    name: hashlib.sha256(
                        json.dumps(entry, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
                    ).hexdigest()
                    for name, entry in entries.items()
                }
            except (OSError, ValueError, RecursionError):
                return None
            if credential_stamp(self.path) != stamp:
                return None
            self._stamp, self._digests = stamp, digests
        return self._last_fingerprint(provider)

    def _last_fingerprint(self, provider: str) -> str | None:
        return self._digests.get(provider, ABSENT) if self._digests is not None else None
