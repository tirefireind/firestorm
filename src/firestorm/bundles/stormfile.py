"""Evaluating a Stormfile: the project's flows, read top to bottom, down to plain data.

A Stormfile and every rule library it loads are evaluated with the prelude first (`prelude.star`:
`attr`, `flow_rule`, `flowset`, `apply`) and the constructors below. Every constructor is pure: it
returns data stamped with a `kind`, and nothing is resolved here. A secret is a reference to one,
a prompt a path to one. A Stormfile holds no goal: that is what a job invoking one of its templates
brings. The Stormfile's single `apply([...])` hands back the flowsets.

Labels are Bazel's. `//projects/firestorm/defs:<file>` is Firestorm's own rule library, shipped
with it; any other `//package:file` is resolved against the Stormfile's workspace root (the nearest
directory holding MODULE.bazel, WORKSPACE or .git), and `:file` beside the Stormfile.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any

import starlark as sl

#: Firestorm's own rule library, as Stormfiles load it, and where it ships.
DEFS_LABEL = "//projects/firestorm/defs"
DEFS = files("firestorm").joinpath("defs")
PRELUDE = files("firestorm").joinpath("bundles", "prelude.star").read_text()
LEGACY_PRELUDE = files("firestorm").joinpath("bundles", "legacy_prelude.star").read_text()
STARLARK_DIALECT = sl.Dialect.extended()
STARLARK_GLOBALS = sl.Globals.extended_by([sl.LibraryExtension.StructType, sl.LibraryExtension.Json])
_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")
_SYMBOL = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
HOST_ONLY_ENV = frozenset({"OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_TOKEN"})


class StormfileError(ValueError):
    """A Stormfile that cannot be evaluated, with Starlark's own account of where and why."""


def _duration(scale: int):
    def duration(n: int | float) -> dict[str, Any]:
        if not isinstance(n, (int, float)) or n < 0:
            raise ValueError("a duration is a non-negative number")
        return {"kind": "duration", "seconds": int(n * scale)}

    return duration


def _secret(source: str):
    def secret(ref: str) -> dict[str, Any]:
        if not isinstance(ref, str) or not ref.strip():
            raise ValueError(f"a {source} secret names what to read")
        return {"kind": "secret", "source": source, "ref": ref}

    return secret


def _require(value: Any, kind: str, what: str) -> Any:
    if not (isinstance(value, dict) and value.get("kind") == kind):
        raise ValueError(f"{what} must be a {kind}")
    return value


def _secret_or_none(value: Any, what: str) -> Any:
    return None if value is None else _require(value, "secret", what)


def git_repo(name: str, forge: str, repo: str, clone: str, trusted_ref: str = "trunk") -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError(f"git_repo {name}: repo is owner/name")
    return {
        "kind": "git_repo",
        "name": name,
        "forge": forge.rstrip("/"),
        "repo": repo,
        "clone": clone,
        "trusted_ref": trusted_ref,
    }


def host_mount(path: str, read_only: bool = True) -> dict[str, Any]:
    if not Path(path).is_absolute():
        raise ValueError(f"host_mount {path}: the path is absolute on the host")
    return {"kind": "host_mount", "path": path, "read_only": read_only}


def forge_identity(login: str, token: Any, name: str | None = None, email: str | None = None) -> dict[str, Any]:
    return {
        "kind": "forge_identity",
        "login": login,
        "token": _require(token, "secret", "a forge token"),
        "name": name,
        "email": email,
    }


MODEL_TIERS = ("classical", "fast", "workhorse", "apex")


def model_ref(
    ref: str,
    thinking: str | None = None,
    parameters: dict[str, Any] | None = None,
    tier: str | None = None,
) -> dict[str, Any]:
    if "/" not in ref:
        raise ValueError(f"ModelRef {ref}: name the provider and the model, provider/model")
    if tier is not None and tier not in MODEL_TIERS:
        raise ValueError(f"ModelRef {ref}: tier must be one of {MODEL_TIERS}")
    provider, model = ref.split("/", 1)
    return {
        "kind": "model",
        "provider": provider,
        "model": model,
        "thinking": thinking,
        "parameters": dict(parameters or {}),
        **({"tier": tier} if tier is not None else {}),
    }


def actor_bundle(
    name: str,
    role: str,
    model: Any,
    template: Any,
    skill: Any = None,
    env: dict[str, Any] | None = None,
    budget: Any = None,
    timeouts: dict[str, Any] | None = None,
    skills: list[Any] | None = None,
) -> dict[str, Any]:
    if skills is not None and not isinstance(skills, list):
        raise ValueError(f"actor_bundle {name}: skills must be a list of SkillRef values")
    explicit = [_require(value, "skill", "an explicit skill") for value in skills or []]
    for value in explicit:
        path = Path(value["path"])
        if not path.parts or path.is_absolute() or ".." in path.parts:
            raise ValueError(f"actor_bundle {name}: a skill path must be relative to its repository")
    environment = {key: _require(value, "secret", f"env {key}") for key, value in (env or {}).items()}
    for key, secret in environment.items():
        if key in HOST_ONLY_ENV or (secret["source"] == "env" and secret["ref"] in HOST_ONLY_ENV):
            raise ValueError(f"actor_bundle {name}: {key} would forward host-only 1Password credentials")
    return {
        "kind": "actor_bundle",
        "name": name,
        "role": role,
        "model": _require(model, "model", "a model"),
        "template": _require(template, "prompt", "a template"),
        "skill": None if skill is None else _require(skill, "skill", "a skill"),
        "env": environment,
        "budget": budget,
        "timeouts": dict(timeouts or {}),
        **({"skills": explicit} if explicit else {}),
    }


def _target_name(target: Any) -> str:
    return _require(target, "flow", "a trigger's target")["name"]


def _source_repo(repo: Any) -> dict[str, str]:
    repo = _require(repo, "git_repo", "a source repository")
    return {"repo": repo["name"], "project": repo["repo"], "forge": repo["forge"]}


def valid_key(value: Any) -> bool:
    return isinstance(value, str) and _KEY.fullmatch(value) is not None


def prompt_ref(path: str) -> dict[str, Any]:
    if not isinstance(path, str) or not Path(path).parts or Path(path).is_absolute() or ".." in Path(path).parts:
        raise ValueError("a PromptRef path must be relative to the Stormfile or the packaged templates")
    return {"kind": "prompt", "path": path}


def function_parts(reference: Any, *, legacy: bool = False) -> tuple[str, str]:
    """Return the stored module label and exported symbol of a bundle reference."""
    if isinstance(reference, Mapping) and reference.get("kind") in ("function", "machine_ref"):
        label, name = reference.get("label"), reference.get("name")
    elif legacy and isinstance(reference, str):
        label, _, name = reference.rpartition(".")
    else:
        raise ValueError(f"expected a Starlark module reference, got {reference!r}")
    if not isinstance(label, str) or not label or not isinstance(name, str) or not _SYMBOL.fullmatch(name):
        raise ValueError(f"expected a module label and public Starlark symbol, got {reference!r}")
    return label, name


def _reference(kind: str):
    def reference(label: str, name: str) -> dict[str, Any]:
        value = {"kind": kind, "label": label, "name": name}
        function_parts(value)
        if not label.startswith((":", "//")):
            raise ValueError("a Starlark module label is //package:file or :file")
        return value

    return reference


BUILTINS: dict[str, Any] = {
    "minutes": _duration(60),
    "hours": _duration(3600),
    "days": _duration(86400),
    "env_secret": _secret("env"),
    "onepassword": _secret("1password"),
    "git_repo": git_repo,
    "host_mount": host_mount,
    "forge_identity": forge_identity,
    "ModelRef": model_ref,
    "PromptRef": prompt_ref,
    "FunctionRef": _reference("function"),
    "MachineRef": _reference("machine_ref"),
    "valid_key": valid_key,
    "SkillRef": lambda repo, path: {
        "kind": "skill",
        "repo": _require(repo, "git_repo", "a skill's repo")["name"],
        "path": path,
    },
    "budget": lambda elapsed=None: {"kind": "budget", "elapsed": elapsed},
    "allocation": lambda tokens, **buckets: {"kind": "allocation", "tokens": tokens, "buckets": buckets},
    "actor_bundle": actor_bundle,
    # Constructors for data returned by resource functions.
    "checkout": lambda **spec: {"kind": "checkout", **spec},
    "tempdir": lambda: {"kind": "tempdir"},
    "ledger_home": lambda name: {"kind": "ledger_home", "name": name},
    "trigger": lambda target, source, on: {
        "kind": "trigger",
        "target": _target_name(target),
        "source": source,
        "on": on if isinstance(on, list) else [on],
    },
    "timer": lambda every: {"kind": "timer", "every": _require(every, "duration", "a timer's interval")},
    "webhook": lambda repo, events: {"kind": "webhook", **_source_repo(repo), "events": list(events)},
    "forgejo_pulls": lambda repo, identity, active_within=None, exclude_labels=(): {
        "kind": "forgejo_pulls",
        **_source_repo(repo),
        "identity": _require(identity, "forge_identity", "a source identity")["login"],
        "credential": identity["token"],
        "active_within": active_within,
        "exclude_labels": list(exclude_labels),
    },
    "midden_flakes": lambda repo, url, token: {
        "kind": "midden_flakes",
        **_source_repo(repo),
        "url": url,
        "token": _require(token, "secret", "a midden token"),
    },
    "sinbin_entries": lambda repo, path: {"kind": "sinbin_entries", **_source_repo(repo), "path": path},
    "chit_frontier": lambda mount: {"kind": "chit_frontier", "mount": _require(mount, "host_mount", "a chit tree")},
    "tattle_plan": lambda path, mount=None: {
        "kind": "tattle_plan",
        "path": path,
        **({"mount": _require(mount, "host_mount", "a tattle plan mount")} if mount is not None else {}),
    },
    "view": lambda name, source, every, doc="": {
        "kind": "view",
        "name": name,
        "source": source,
        "every": every,
        "doc": doc,
    },
}


@dataclass(frozen=True)
class Evaluation:
    #: The flowsets the Stormfile applied, as data.
    flowsets: list[dict[str, Any]]
    #: Every module evaluated, by label, with its source: the Stormfile under its file name.
    modules: dict[str, str]
    #: Where the Stormfile is: GoalRefs and Stormfile-local PromptRefs resolve beside it.
    directory: Path


def workspace_root(path: Path) -> Path:
    for parent in [path.parent, *path.parent.parents]:
        if any((parent / marker).exists() for marker in ("MODULE.bazel", "WORKSPACE", ".git")):
            return parent
    return path.parent


def resolve_label(label: str, stormfile: Path) -> Traversable:
    if label.startswith(f"{DEFS_LABEL}:"):
        base, name = DEFS, label.split(":", 1)[1]
    elif label.startswith("//") and ":" in label:
        package, name = label[2:].split(":", 1)
        if Path(package).is_absolute() or ".." in Path(package).parts:
            raise StormfileError(f"cannot load {label}")
        base = workspace_root(stormfile) / package
    elif label.startswith(":"):
        base, name = stormfile.parent, label[1:]
    else:
        raise StormfileError(f"cannot load {label}: a label is //package:file or :file")
    if not name or Path(name).is_absolute() or ".." in Path(name).parts:
        raise StormfileError(f"cannot load {label}")
    path = base.joinpath(*Path(name).parts)
    if not path.is_file():
        raise StormfileError(f"cannot load {label}: there is no {path}")
    return path


_NAMESPACES = (
    "duration = struct(minutes = minutes, hours = hours, days = days)\n"
    "source = struct(forgejo_pulls = forgejo_pulls, midden_flakes = midden_flakes, "
    "sinbin_entries = sinbin_entries, chit_frontier = chit_frontier, tattle_plan = tattle_plan)\n"
    "storm = struct(repo = git_repo, mount = host_mount, identity = forge_identity, model = ModelRef, "
    "prompt = PromptRef, skill = SkillRef, budget = budget, allocation = allocation, actor = actor_bundle, "
    "record = storm.record, machine = storm.machine, wrap = storm.wrap, machine_ref = MachineRef, "
    "rule = flow_rule, action = action, function = FunctionRef, trigger = trigger, timer = timer, "
    "webhook = webhook, view = view, "
    "flowset = flowset, apply = apply, env_secret = env_secret, onepassword = onepassword)\n"
)


def machine_prelude() -> str:
    return files("firestorm").joinpath("bundles", "machine_prelude.star").read_text()


def new_module(apply: Any, prelude: str = PRELUDE, chart_prelude: str | None = None) -> Any:
    """A module a Stormfile or one of its libraries is evaluated in: constructors, prelude, and namespaces."""
    made = sl.Module()
    for name, constructor in BUILTINS.items():
        made.add_callable(name, constructor)
    made.add_callable("_apply", apply)
    sl.eval(made, sl.parse("prelude.star", prelude, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    chart = machine_prelude() if chart_prelude is None else chart_prelude
    sl.eval(made, sl.parse("machine_prelude.star", chart, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    sl.eval(made, sl.parse("namespaces.star", _NAMESPACES, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    return made


def library_loader(
    sources: dict[str, str], *, prelude: str = PRELUDE, chart_prelude: str | None = None
) -> Any:
    """A loader over a bundle's own record of its modules (source by label), each evaluated as when the bundle
    was built. Its apply() does nothing, so even the Stormfile can be loaded for a function it defines."""
    frozen: dict[str, Any] = {}
    chart_prelude = machine_prelude() if chart_prelude is None else chart_prelude

    def load(label: str) -> Any:
        if label not in frozen:
            if label not in sources:
                raise StormfileError(f"the bundle holds no module {label}")
            loaded = new_module(lambda _flowsets: None, prelude, chart_prelude)
            sl.eval(loaded, sl.parse(label, sources[label], dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
            frozen[label] = loaded.freeze()
        return frozen[label]

    loader = sl.FileLoader(load)
    return loader


def _references(node: Any) -> Iterator[tuple[str, str, str]]:
    if isinstance(node, list):
        for item in node:
            yield from _references(item)
    elif isinstance(node, dict):
        if node.keys() == {"kind", "label", "name"} and node["kind"] in ("function", "machine_ref"):
            label, name = function_parts(node)
            yield label, name, node["kind"]
        else:
            for value in node.values():
                yield from _references(value)


def _validate_references(flowset: dict[str, Any], loader: Any) -> None:
    for label, name, kind in sorted(set(_references(flowset))):
        source = (
            f"load({json.dumps(label)}, _referenced = {json.dumps(name)})\n"
            'type(_referenced) if type(_referenced) != "struct" else '
            '("machine_ref" if hasattr(_referenced, "entry") and hasattr(_referenced, "args") else "struct")'
        )
        ast = sl.parse("reference_check.star", source, dialect=STARLARK_DIALECT)
        if sl.eval(sl.Module(), ast, STARLARK_GLOBALS, loader) != kind:
            raise StormfileError(f"{label} {name} must be a {kind}")


def evaluate(stormfile: Path) -> Evaluation:
    """Evaluate a Stormfile and everything it loads, down to the flowsets its apply() names."""
    stormfile = stormfile.resolve()
    chart_prelude = machine_prelude()
    modules: dict[str, str] = {}
    frozen: dict[str, Any] = {}
    applied: list[list[dict[str, Any]]] = []

    def module(root: bool) -> Any:
        def apply(flowsets: list[dict[str, Any]]) -> None:
            if not root:
                raise ValueError("apply() belongs in the Stormfile, not in a library it loads")
            if applied:
                raise ValueError("a Stormfile calls apply() once")
            applied.append(flowsets)

        return new_module(apply, PRELUDE, chart_prelude)

    def load(label: str) -> Any:
        if label not in frozen:
            text = resolve_label(label, stormfile).read_text()
            modules[label] = text
            loaded = module(root=False)
            sl.eval(loaded, sl.parse(label, text, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
            frozen[label] = loaded.freeze()
        return frozen[label]

    loader = sl.FileLoader(load)
    text = stormfile.read_text()
    modules[stormfile.name] = text
    try:
        sl.eval(
            module(root=True), sl.parse(stormfile.name, text, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader
        )
        if not applied:
            raise StormfileError(f"{stormfile.name} applies nothing: end it with apply([flowset(...)])")
        flowsets = applied[0]
        if not isinstance(flowsets, list) or any(_kind(flowset) != "flowset" for flowset in flowsets):
            raise StormfileError("apply() takes a list of flowset(...)")
        for flowset in flowsets:
            _validate_references(flowset, loader)
    except sl.StarlarkError as exc:
        raise StormfileError(str(exc)) from exc
    return Evaluation(flowsets=flowsets, modules=modules, directory=stormfile.parent)


def _kind(value: Any) -> str | None:
    return value.get("kind") if isinstance(value, dict) else None
