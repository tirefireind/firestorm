"""The console's slash suggestions. Skill files are metadata, never code."""

from __future__ import annotations

import os
import re
import stat
from contextlib import contextmanager
from itertools import islice
from pathlib import Path
from typing import BinaryIO, Iterator, Literal, TypedDict

import yaml
from yaml.nodes import MappingNode, ScalarNode


class Command(TypedDict):
    name: str
    insert: str
    kind: Literal["command", "skill"]
    description: str


_MAX_HEADER = 8192
_MAX_SKILL_DIRS = 256
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
_RUNNER_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}")
_YAML_STRING = "tag:yaml.org,2002:str"


def _entry(name: str, kind: Literal["command", "skill"], description: str) -> Command:
    # YAML escapes can produce control characters or lone surrogates. Keep metadata one-line and JSON-safe.
    text = "".join(char for char in " ".join(description.split()) if char.isprintable())
    return {"name": name, "insert": name + " ", "kind": kind, "description": text[:160]}


def _frontmatter(stream: BinaryIO) -> dict[str, str]:
    opening = stream.readline(8)  # Allow a UTF-8 BOM and CRLF.
    if opening.removeprefix(b"\xef\xbb\xbf") not in (b"---\n", b"---\r\n"):
        return {}
    remaining = _MAX_HEADER - len(opening)
    lines = []
    while remaining > 0:
        line = stream.readline(remaining)
        if not line:
            return {}
        remaining -= len(line)
        if line in (b"---\n", b"---\r\n", b"...\n", b"...\r\n") or (remaining and line in (b"---", b"...")):
            break
        lines.append(line)
    else:
        return {}
    # Compose nodes instead of constructing YAML objects (including merged or aliased mappings).
    node = yaml.compose(b"".join(lines).decode("utf-8"), Loader=yaml.SafeLoader)
    fields: dict[str, str] = {}
    if isinstance(node, MappingNode):
        for key, value in node.value:
            if isinstance(key, ScalarNode) and key.tag == _YAML_STRING and key.value in {"name", "description"}:
                if key.value in fields or not isinstance(value, ScalarNode) or value.tag != _YAML_STRING:
                    return {}
                fields[key.value] = value.value.strip()
    return fields


@contextmanager
def _directory(path: str | Path, parent: int | None = None) -> Iterator[int]:
    fd = os.open(path, _DIR_FLAGS, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def _skill(parent: int, dirname: str) -> Command | None:
    try:
        with _directory(dirname, parent) as directory:
            fd = os.open("SKILL.md", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
            try:
                if not stat.S_ISREG(os.fstat(fd).st_mode):
                    return None
                with os.fdopen(fd, "rb", closefd=False) as stream:
                    fields = _frontmatter(stream)
            finally:
                os.close(fd)
    except (OSError, UnicodeError, yaml.YAMLError, RecursionError):
        return None
    name, description = fields.get("name", ""), fields.get("description", "")
    if _NAME.fullmatch(name) and description:
        return _entry(f"/skill:{name}", "skill", description)
    return None


def _skills(root: Path, config: str) -> Iterator[Command]:
    try:
        # Resolve each untrusted component relative to an open directory and never follow symlinks.
        with _directory(root) as base, _directory(config, base) as cfg, _directory("skills", cfg) as skills:
            with os.scandir(skills) as children:
                names = sorted(
                    child.name for child in islice(children, _MAX_SKILL_DIRS) if not child.name.startswith(".")
                )
            for dirname in names:
                command = _skill(skills, dirname)
                if command:
                    yield command
    except OSError:
        return


def discover_commands(checkout: Path | None, *, supervisor: bool = False) -> list[Command]:
    commands = [
        _entry("/compact", "command", "Compact the conversation context."),
        _entry("/clear", "command", "Start with a clean conversation context."),
        _entry("/model", "command", "Select a model."),
        _entry("/status", "command", "Show the current session status."),
        _entry("/help", "command", "Show available commands and help."),
    ]
    if supervisor:
        commands.extend(
            [
                _entry("/goal", "command", "Restate this prime’s goal and start a fresh session."),
                _entry("/subgoal", "command", "Add a numbered subgoal, or list, remove <n>, or clear subgoals."),
            ]
        )
    if checkout is not None:
        commands.extend(_skills(checkout, ".pi"))
        commands.extend(_skills(checkout, ".claude"))
    commands.extend(_skills(Path.home() / ".pi", "agent"))
    return commands


def runner_commands(response: dict) -> list[Command]:
    """Project Pi's get_commands response into a bounded, path-free control reply."""
    data = response.get("data")
    if not response.get("success") or not isinstance(data, dict) or not isinstance(data.get("commands"), list):
        return []
    commands = []
    for raw in data["commands"][:64]:
        if not isinstance(raw, dict):
            continue
        name, source, description = raw.get("name"), raw.get("source"), raw.get("description")
        if not isinstance(name, str) or not _RUNNER_NAME.fullmatch(name) or name == "firestorm-notice":
            continue  # This extension command is reserved for the driver's notice transport.
        if source == "skill" and not name.startswith("skill:"):
            name = f"skill:{name}"
        commands.append(
            _entry(
                f"/{name}",
                "skill" if source == "skill" else "command",
                description[:512] if isinstance(description, str) else "",
            )
        )
    return commands
