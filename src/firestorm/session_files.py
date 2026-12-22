"""A session's files, read back for the console: a path the agent named, resolved where the agent would have found it.

The agent works in a directory its runner recorded when it started (runner_started's pi_cwd, or its cwd for older
runners); a relative path it names is relative to that. Only files under the session's own roots can be read: Pi's
directory, its workspace while it still holds it, and the files kept beside its transcript (an activation's files
directory, once there is one). Paths are resolved, symlinks and all, before that check, so neither "../" nor a link
can reach past them. For a canonical mount, translate the guest path to the held host checkout before resolving it.

A workspace can outlive the session's hold on it. A reusable review slot (a checkout's `slots/<n>`) is checked out
afresh for the next review before that review's runner is seen, so a slot is read only while the driver's ledger
shows this session holding it (`holds`). Any other workspace is the session's until a runner of another storm or
chat starts there.
"""

from __future__ import annotations

import mimetypes
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

from firestorm import session_transcript
from firestorm.runtime.paths import CANONICAL_WORKSPACE

if TYPE_CHECKING:
    from firestorm.store import Store

#: How much of a text file the viewer is sent; past it, the file's start and a note that it goes on.
MAX_PREVIEW_BYTES = 1 << 20
#: How many entries of a directory the viewer lists.
MAX_LISTING = 200
#: Images a browser draws as images. SVG is not among them: it can carry script, so it is shown as text.
IMAGE_TYPES = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".gif": "image/gif",
    ".webp": "image/webp",
}
#: Text the viewer formats: Markdown rendered, code highlighted by language (code_highlight.js's names).
MARKDOWN = {".md", ".markdown"}
LANGUAGES = {
    ".py": "python",
    ".pyi": "python",
    ".bzl": "starlark",
    ".star": "starlark",
    ".bazel": "starlark",
    ".js": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".jsx": "javascript",
    ".ts": "typescript",
    ".tsx": "typescript",
    ".json": "json",
    ".sh": "bash",
    ".bash": "bash",
    ".zsh": "bash",
}
LANGUAGE_FILES = {"BUILD": "starlark", "WORKSPACE": "starlark", "Stormfile": "starlark", "Tillerfile": "starlark"}


class FileRefused(ValueError):
    """The path names nothing the console may read for this session."""


#: Whether a session holds a workspace now, by the driver's ledger: (session id, workspace path) -> bool.
Holds = Callable[[str, str], bool]


def _reusable_slot(workspace: str) -> bool:
    """A review checkout's numbered slot, which the next review is checked out into (plugins/git.py)."""
    return Path(workspace).parent.name == "slots"


def _session_path(store: Store, session_id: str, named: Path, holds: Holds | None) -> tuple[Path, list[Path]]:
    """Translate from the runner's namespace and return the host roots that may contain the path."""
    row = store.q.session_working_directory(session_id=session_id)
    workspace = row.cwd if row and isinstance(row.cwd, str) and row.cwd else None
    own = row.pi_cwd if row and isinstance(row.pi_cwd, str) and row.pi_cwd else workspace
    canonical = own == str(CANONICAL_WORKSPACE) and own != workspace
    if canonical:
        own = workspace  # A guest cwd is never itself an authorized host root.
    session = store.console_session(session_id) or {}
    if workspace and (
        not (holds and holds(session_id, workspace))
        if _reusable_slot(workspace)
        else store.q.working_directory_handed_on(cwd=workspace, since=row.seq, job_id=session.get("job_id", ""))
    ):
        handed_on = Path(workspace).resolve()
        workspace = None
        if own and Path(own).resolve() == handed_on:
            own = None
    if canonical and (not named.is_absolute() or named.is_relative_to(CANONICAL_WORKSPACE)):
        if not workspace or not Path(workspace).is_dir():
            raise FileRefused("this session has no workspace to read from")
        root = Path(workspace).resolve()
        relative = named.relative_to(CANONICAL_WORKSPACE) if named.is_absolute() else named
        return root / relative, [root]

    roots = [Path(root) for root in dict.fromkeys(root for root in (own, workspace) if root)]
    for slice_ in session_transcript.native_slices(store, [session_id])[-1:]:
        roots.append(Path(slice_.path).parent.parent / "files")
    roots = [root.resolve() for root in roots if root.is_dir()]
    if not roots:
        raise FileRefused("this session has no working directory to read from")
    return (named if named.is_absolute() else roots[0] / named), roots


def resolve(store: Store, session_id: str, path: str, holds: Holds | None = None) -> Path:
    """The file a path names, as the session's agent would have found it: refused unless under one of its roots."""
    if not isinstance(path, str) or not path or "\0" in path or len(path) > 4096:
        raise FileRefused("name a file by its path")
    # Linux treats multiple leading slashes like one, including in the guest.
    named = Path("/" + path.lstrip("/") if path.startswith("/") else path)
    candidate, roots = _session_path(store, session_id, named, holds)
    try:
        resolved = candidate.resolve(strict=True)
    except (OSError, RuntimeError) as exc:
        raise FileRefused(f"{path} does not exist") from exc
    if not any(resolved == root or resolved.is_relative_to(root) for root in roots):
        raise FileRefused(f"{path} is outside this session's files")
    return resolved


def _utf8(data: bytes, *, cut: bool) -> str | None:
    """The bytes as UTF-8 text, or None for binary. A cut can split a character: up to its first three bytes go."""
    for trim in range(4 if cut else 1):
        try:
            return data[: len(data) - trim].decode("utf-8")
        except UnicodeDecodeError:
            continue
    return None


def language(path: Path) -> str | None:
    return LANGUAGE_FILES.get(path.name) or LANGUAGES.get(path.suffix.lower())


def describe(path: Path, shown: str) -> dict[str, Any]:
    """What the viewer draws of a file: its kind, and for text, its start (as UTF-8) and whether it goes on."""
    stat = path.stat()
    view: dict[str, Any] = {"path": shown, "name": path.name or shown, "size": stat.st_size}
    if path.is_dir():
        entries = sorted(path.iterdir(), key=lambda entry: (not entry.is_dir(), entry.name))
        listed = [entry.name + ("/" if entry.is_dir() else "") for entry in entries[:MAX_LISTING]]
        return {**view, "kind": "directory", "entries": listed, "truncated": len(entries) > MAX_LISTING}
    if not path.is_file():
        raise FileRefused(f"{shown} is not a file")
    if path.suffix.lower() in IMAGE_TYPES:
        return {**view, "kind": "image", "mime_type": IMAGE_TYPES[path.suffix.lower()]}
    with path.open("rb") as stream:
        data = stream.read(MAX_PREVIEW_BYTES + 1)
    truncated = len(data) > MAX_PREVIEW_BYTES
    data = data[:MAX_PREVIEW_BYTES]
    text = _utf8(data, cut=truncated)
    if text is None or "\0" in text:
        guessed = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        return {**view, "kind": "binary", "mime_type": guessed}
    kind = "markdown" if path.suffix.lower() in MARKDOWN else "code" if language(path) else "text"
    return {**view, "kind": kind, "language": language(path), "text": text, "truncated": truncated}
