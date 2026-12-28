"""Bind named Pi resources without enabling discovery.

The operator controls the instance manifest and executable extension directory.
Skills, their named companion files, and Markdown prompts may come from an
agent's checkout. Only selected entrypoints are loaded. Pi receives activation-private
snapshots, never paths into either discovery tree.
"""

from __future__ import annotations

import json
import os
import stat
import tempfile
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

_LIMIT = 64 * 1024
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
_EXTENSION_SUFFIXES = {".js", ".mjs", ".ts"}
_RESOURCE_PREFIX = "pi-resources-"
_Kind = Literal["skill", "companion", "prompt-template", "extension"]


@dataclass(frozen=True)
class SkillBinding:
    entry: Path
    companions: tuple[Path, ...] = ()  # Checkout-relative paths, like the entrypoint.


@dataclass(frozen=True)
class HeadPiResources:
    skills: tuple[SkillBinding, ...] = ()
    prompt_templates: tuple[Path, ...] = ()
    extensions: tuple[Path, ...] = ()


def _read(root: Path, path: Path) -> bytes | None:
    """Open below a pinned directory without following symlinks or hardlinks."""
    with ExitStack() as opened:
        try:
            parent = os.open(root, _DIRECTORY)
            opened.callback(os.close, parent)
            for part in path.parts[:-1]:
                parent = os.open(part, _DIRECTORY, dir_fd=parent)
                opened.callback(os.close, parent)
            fd = os.open(path.name, _FILE, dir_fd=parent)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise ValueError(f"Cannot open bound Pi resource {path} without following symlinks") from exc
        opened.callback(os.close, fd)
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError(f"Bound Pi resource {path} must be a regular, singly linked file")
        with os.fdopen(fd, "rb", closefd=False) as stream:
            data = stream.read(_LIMIT + 1)
        if len(data) > _LIMIT:
            raise ValueError(f"Bound Pi resource {path} exceeds 64 KiB")
        return data


def _allowed_file(path: Path, kind: _Kind) -> bool:
    if kind == "companion":
        return True  # Data only; companions are not passed to any Pi loader.
    if kind == "skill":
        return path.name == "SKILL.md"
    return path.suffix in (_EXTENSION_SUFFIXES if kind == "extension" else {".md"})


def _paths(raw: object, kind: _Kind) -> tuple[Path, ...]:
    if not isinstance(raw, list) or len(raw) > 16 or not all(isinstance(item, str) for item in raw):
        raise ValueError("A Pi resource binding must list at most 16 relative file paths per kind")
    paths = tuple(dict.fromkeys(Path(item) for item in raw))
    if any(
        path.is_absolute()
        or not path.name
        or ".." in path.parts
        or ".git" in path.parts
        or "\0" in str(path)
        or not _allowed_file(path, kind)
        for path in paths
    ):
        raise ValueError(f"Bind exact relative {kind} files, not directories or paths outside their source root")
    return paths


def _skills(raw: object) -> tuple[SkillBinding, ...]:
    if not isinstance(raw, list) or len(raw) > 16:
        raise ValueError("A Pi resource binding may select at most 16 skills")
    bindings = {}
    companions_total = set()
    for item in raw:
        if isinstance(item, str):
            item = {"entry": item}
        if not isinstance(item, dict) or item.keys() - {"entry", "companions"}:
            raise ValueError("Select a skill's SKILL.md entry and optional companions")
        (entry,) = _paths([item.get("entry")], "skill")
        if entry in bindings:
            raise ValueError(f"Bound Pi skill has a duplicate entry: {entry}")
        companions = _paths(item.get("companions", []), "companion")
        companions_total.update(companions)
        bindings[entry] = SkillBinding(entry, companions)
    if len(companions_total) > 64:
        raise ValueError("A Pi resource binding may select at most 64 skill companion files")
    return tuple(bindings.values())


def head_pi_resources(instance: Path, repo_key: str) -> HeadPiResources | None:
    """Read only this repository's binding from host configuration, on each launch."""
    document = _read(instance, Path("pi-resources.json"))
    if document is None:
        return None
    bindings = json.loads(document)
    if not isinstance(bindings, dict):
        raise ValueError("pi-resources.json must map repository URLs to resource bindings")
    selected = bindings.get(repo_key, {})
    if not isinstance(selected, dict) or selected.keys() - {"skills", "prompt_templates", "extensions"}:
        raise ValueError("A Pi resource binding may contain only skills, prompt_templates, and extensions")
    resources = HeadPiResources(
        skills=_skills(selected.get("skills", [])),
        prompt_templates=_paths(selected.get("prompt_templates", []), "prompt-template"),
        extensions=_paths(selected.get("extensions", []), "extension"),
    )
    return resources if resources.skills or resources.prompt_templates or resources.extensions else None


def stage_head_pi_resources(
    resources: HeadPiResources,
    cwd: Path,
    activation_root: Path,
    *,
    instance_root: Path,
) -> tuple[Path | None, list[str]]:
    """Stage only named regular files and return runner args plus their read-only mount."""
    trusted = instance_root / "pi-extensions"
    if resources.extensions and (
        trusted.resolve().is_relative_to(cwd.resolve()) or cwd.resolve().is_relative_to(trusted.resolve())
    ):
        raise ValueError("The trusted Pi extension directory must be separate from the checkout")
    files: dict[tuple[str, Path], bytes] = {}
    entrypoints: list[tuple[str, Path]] = []

    def snapshot(kind: str, source: Path, relative: Path, *, companion: bool = False) -> bool:
        key = (kind, relative)
        if key not in files:
            contents = _read(source, relative)
            if contents is None:
                return False
            files[key] = contents
        if not companion:
            files[key].decode("utf-8")  # Pi expects text entrypoints; companion data can be binary.
        return True

    # Validate again at the activation boundary: callers may construct a binding directly.
    skills = _skills(
        [
            {"entry": str(binding.entry), "companions": list(map(str, binding.companions))}
            for binding in resources.skills
        ]
    )
    for binding in skills:
        if not snapshot("skill", cwd, binding.entry):
            continue  # A selected skill might not exist on this branch.
        entrypoints.append(("skill", binding.entry))
        for relative in binding.companions:
            # Project one checkout-relative tree. Pi resolves references from the
            # staged SKILL.md's parent, not from the checkout or the session cwd.
            if not snapshot("skill", cwd, relative, companion=True):
                raise ValueError(f"Bound Pi skill companion is missing: {relative} (for {binding.entry})")
    for kind, paths, source in (
        ("prompt-template", resources.prompt_templates, cwd),
        ("extension", resources.extensions, trusted),
    ):
        for relative in _paths(list(map(str, paths)), kind):
            if snapshot(kind, source, relative):
                entrypoints.append((kind, relative))
            elif kind == "extension":
                raise ValueError(f"Bound trusted Pi extension is missing: {relative}")
    if not files:
        return None, []
    root = Path(tempfile.mkdtemp(dir=activation_root.resolve(), prefix=_RESOURCE_PREFIX))
    for (kind, relative), contents in files.items():
        target = root / kind / relative
        target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        target.write_bytes(contents)
    args = []
    for kind, relative in entrypoints:
        target = root / kind / relative
        if kind == "extension":
            # The sandbox still recognizes exactly one *installed* Firestorm extension in
            # the generic Pi arguments. Pass these separately as staged operator code.
            args.extend(("--head-extension", str(target)))
        else:
            args.extend((f"--pi-arg=--{kind}", f"--pi-arg={target}"))
    return root, args


def valid_staged_extension(path: Path, activation_root: Path, readable_paths: tuple[Path, ...]) -> bool:
    if not path.is_absolute() or not _allowed_file(path, "extension") or path.resolve() != path:
        return False
    root = activation_root.resolve()
    return (
        any(
            mount.parent == root
            and mount.name.startswith(_RESOURCE_PREFIX)
            and path.is_relative_to(mount / "extension")
            for mount in readable_paths
        )
        and path.is_file()
    )
