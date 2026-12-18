"""Measure a goal's tracked ledgers at a commit.

A ledger definition names a file in the repository and how to read it: every tracked ledger is a
list of rows being burned down toward zero. Measuring reads the file as committed at one SHA, with no checkout, and turns it into rows
with a pure Starlark reader: a packaged one from `@firestorm//repo:ledgers.star`, or one the
coordinator wrote. The count is the number of rows; the digest is the SHA-256 of the sorted rows,
one LF after each. Two measurements' difference is a multiset delta, which is how a merge is
credited with what it retired.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import tomllib
from collections import Counter
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path, PurePosixPath
from typing import Any

import starlark as sl

from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS


def library(label: str) -> str:
    if not label.startswith("@firestorm//") or ":" not in label:
        raise LedgerError(f"no flow library {label}")
    pkg, name = label.removeprefix("@firestorm//").split(":", 1)
    path = files("firestorm_starlark").joinpath("flows", "star", *filter(None, pkg.split("/")), name)
    if not path.is_file():
        raise LedgerError(f"no flow library {label}")
    return path.read_text()


FORMATS = ("text", "json", "toml")
READERS = ("sinbin", "lines", "table", "entries")
#: Kinds older definitions named. Every tracked ledger is now a burndown list; a definition may omit its
#: kind, and one stored with any of these still reads.
CLASSES = ("additive", "debt", "declaration")


class LedgerError(ValueError):
    pass


@dataclass(frozen=True)
class Ledger:
    name: str
    path: str
    format: str
    reader: str  # a packaged reader's name, or "custom"
    options: dict[str, Any]
    kind: str  # one of CLASSES
    done: str = ""  # what reaching the goal means, in words
    source: str = ""  # the custom reader: Starlark defining `rows(content)`

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> "Ledger":
        ledger = cls(
            name=data["name"],
            path=data["path"],
            format=data.get("format", "text"),
            reader=data["reader"],
            options=dict(data.get("options") or {}),
            kind=data.get("kind", "debt"),
            done=data.get("done", ""),
            source=data.get("source", ""),
        )
        ledger.check()
        return ledger

    def check(self) -> None:
        if not self.name or len(self.name) > 64 or not all(c.isalnum() or c in "-_" for c in self.name):
            raise LedgerError("a ledger's name is 1-64 letters, digits, - and _")
        if not self.path or self.path.startswith("/") or ".." in Path(self.path).parts:
            raise LedgerError("a ledger's path is relative to the repository root")
        if self.format not in FORMATS or self.kind not in CLASSES:
            raise LedgerError(f"a ledger's format is one of {FORMATS} and its kind one of {CLASSES}")
        if self.reader == "custom":
            if not self.source.strip() or len(self.source) > 8192:
                raise LedgerError("a custom reader is Starlark defining rows(content), at most 8 KiB")
            if self.options:
                raise LedgerError("a custom reader takes no options; write them into its source")
        elif self.reader not in READERS:
            raise LedgerError(f"a ledger's reader is one of {READERS} or custom")

    def to_json(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "path": self.path,
            "format": self.format,
            "reader": self.reader,
            "options": self.options,
            "kind": self.kind,
            "done": self.done,
            "source": self.source,
        }


def read(repository: Path, commit: str, path: str, fmt: str) -> Any | None:
    """The file as committed, parsed by format; None only when verified absent in the commit tree."""
    norm = str(PurePosixPath(path))
    if norm.startswith("/") or ".." in PurePosixPath(norm).parts or norm == "." or commit.startswith("-"):
        raise LedgerError("invalid committed file reference")

    def git(*args: str) -> bytes:
        try:
            return subprocess.run(
                ["git", "-C", str(repository), *args], capture_output=True, timeout=120, check=True
            ).stdout
        except subprocess.CalledProcessError as exc:
            raise LedgerError(
                f"git could not read {norm} at {commit[:12]}: {exc.stderr.decode(errors='replace').strip()[:200]}"
            ) from exc
        except (OSError, subprocess.TimeoutExpired, ValueError) as exc:
            raise LedgerError(f"git could not read {norm} at {commit[:12]}: {exc}") from exc

    entry = git("--literal-pathspecs", "ls-tree", "--full-tree", "-z", commit, "--", norm)
    if not entry:
        return None
    meta, _, found = entry.removesuffix(b"\0").partition(b"\t")
    mode, kind, oid = meta.split()
    if found != norm.encode() or mode not in (b"100644", b"100755") or kind != b"blob":
        raise LedgerError(f"{norm} at {commit[:12]} is not a regular file")
    try:
        text = git("cat-file", "blob", oid.decode("ascii")).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise LedgerError(f"{norm} at {commit[:12]} is not UTF-8") from exc
    try:
        if fmt == "json":
            return json.loads(text)
        if fmt == "toml":
            # TOML dates and times become their ISO strings, so the content crosses as JSON.
            return json.loads(json.dumps(tomllib.loads(text), default=str))
    except ValueError as exc:
        raise LedgerError(f"invalid {fmt} ledger {norm} at {commit[:12]}: {exc}") from exc
    return text


def rows(ledger: Ledger, content: Any) -> list[str]:
    """The ledger's rows from its content, by its reader, each as its canonical key."""
    module = sl.Module()
    if ledger.reader == "custom":
        ast = sl.parse(f"ledger-{ledger.name}.star", ledger.source, dialect=STARLARK_DIALECT)
        sl.eval(module, ast, STARLARK_GLOBALS)
        frozen, entry, options = module.freeze(), "rows", {}
    else:
        label = "@firestorm//repo:ledgers.star"
        ast = sl.parse(label, library(label), dialect=STARLARK_DIALECT)
        sl.eval(module, ast, STARLARK_GLOBALS)
        frozen, entry, options = module.freeze(), ledger.reader, ledger.options
    try:
        found = frozen.call(entry, content, **options)
    except Exception as exc:  # noqa: BLE001 -- whatever the reader raised, the ledger could not be read
        lines = [line.strip() for line in str(exc).splitlines() if line.strip()]
        said = next(
            (line.removeprefix("error:").strip() for line in lines if line.startswith("error:")),
            lines[-1] if lines else type(exc).__name__,
        )
        raise LedgerError(f"ledger {ledger.name}'s reader failed: {said[:300]}") from exc
    if not isinstance(found, list):
        raise LedgerError(f"ledger {ledger.name}'s reader must return a list of rows")
    return [row if isinstance(row, str) else json.dumps(row, sort_keys=True) for row in found]


def digest(found: list[str]) -> str:
    return hashlib.sha256("".join(row + "\n" for row in sorted(found)).encode()).hexdigest()


def measure(repository: Path, commit: str, ledger: Ledger) -> dict[str, Any]:
    """The ledger at one commit: its rows, their count and digest, or that the file is absent."""
    content = read(repository, commit, ledger.path, ledger.format)
    if content is None:
        return {"ledger": ledger.name, "commit": commit, "present": False, "count": 0, "digest": digest([]), "rows": []}
    found = rows(ledger, content)
    return {
        "ledger": ledger.name,
        "commit": commit,
        "present": True,
        "count": len(found),
        "digest": digest(found),
        "rows": sorted(found),
    }


def delta(before: list[str], after: list[str]) -> dict[str, dict[str, int]]:
    """What changed between two measurements, as multisets: rows removed and rows added."""
    old, new = Counter(before), Counter(after)
    return {"removed": dict(sorted((old - new).items())), "added": dict(sorted((new - old).items()))}
