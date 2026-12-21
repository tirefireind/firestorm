"""Evaluating a Stormfile: the project's flows, read top to bottom, down to plain data.

A Stormfile and every rule library it loads are evaluated with the prelude first (`prelude.star`:
`attr`, `storm.rule`, `apply`) and the constructors below. Every constructor is pure: it
returns data stamped with a `kind`, and nothing is resolved here. A secret is a reference to one,
a prompt a path to one. A Stormfile holds no goal: that is what a job invoking one of its templates
brings. The Stormfile's single `apply([...])` returns the storm declarations.

A directory of Stormfiles is evaluated in filename order with a shared loader. Each entrypoint
calls apply() independently; the resulting flowsets are bundled together.

Load Firestorm's shipped library with `@firestorm//defs:<file>`. The reader also accepts
its historical `//projects/firestorm/defs:<file>` spelling. Other `//package:file` labels and
repository-relative paths resolve against the workspace root; `:file` resolves beside the Stormfile.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from importlib.resources import files
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any

import starlark as sl

from firestorm.bundles import params
from firestorm.plugins import vectors
from firestorm.plugins.agent import MODEL_TIERS as MODEL_TIERS
from firestorm.plugins.agent import actor_bundle as actor_bundle
from firestorm.plugins.agent import model_ref as model_ref
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.values import require, source_repo, valid_key
from firestorm.watch.timer import TimerSource

#: Firestorm's rule library has one canonical spelling; old pins retain their recorded labels.
DEFS_LABEL = "@firestorm//defs"
REPOSITORY_DEFS_LABEL = "//projects/firestorm/defs"
DEFS = files("firestorm_starlark").joinpath("defs")
PRELUDE = files("firestorm_starlark").joinpath("bundles", "prelude.star").read_text()
STARLARK_DIALECT = sl.Dialect.extended()
STARLARK_GLOBALS = sl.Globals.extended_by([sl.LibraryExtension.StructType, sl.LibraryExtension.Json])
_SYMBOL = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
WEBHOOK_SOURCE_KIND = "ingress_webhook"


_VECTOR_OPERATIONS = {
    "norm": vectors.norm,
    "dot": vectors.dot,
    "cosine": vectors.cosine,
    "cosine_distance": vectors.cosine_distance,
    "pairwise_cosine": vectors.pairwise_cosine,
}
_VECTOR_NAMESPACE = "vector = struct(" + ", ".join(f"{name} = _vector_{name}" for name in _VECTOR_OPERATIONS) + ")"


def new_starlark_module() -> sl.Module:
    """Install Firestorm's stdlib alongside STARLARK_GLOBALS in every evaluation context.

    starlark-pyo3 exposes only built-in extensions on Globals; native callables
    must be installed on a Module before the resolver sees the user's source.
    """
    module = sl.Module()
    for name, operation in _VECTOR_OPERATIONS.items():
        module.add_callable(f"_vector_{name}", operation)
    sl.eval(module, sl.parse("vector.star", _VECTOR_NAMESPACE, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    return module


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
        if source == "env" and ref == "FIRESTORM_LANDING_TOKEN":
            raise ValueError("the landing credential cannot be referenced by a Stormfile")
        return {"kind": "secret", "source": source, "ref": ref}

    return secret


def _secret_or_none(value: Any, what: str) -> Any:
    return None if value is None else require(value, "secret", what)


def param(
    name: str, kind: str, default: Any, min: Any = None, max: Any = None, allowed: Any = None, doc: str = ""
) -> dict[str, Any]:
    if not valid_key(name):
        raise ValueError("a parameter name uses 1 to 80 letters, digits, dots, underscores or hyphens")
    schema = params.declare(name, kind, default, min, max, allowed, doc)
    return {"kind": params.MARKER, "schema": schema, "default": default if kind == "model" else schema["default"]}


def _target_name(target: Any) -> str:
    return require(target, "flow", "a trigger's target")["name"]


def _webhook_source(name: str, path: str, secret_ref: Any, verify: str) -> dict[str, Any]:
    if not valid_key(name):
        raise ValueError("a webhook source needs a valid name")
    if not isinstance(path, str) or not re.fullmatch(
        rf"/api/webhooks/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+/{re.escape(name)}",
        path,
    ):
        raise ValueError("a webhook source path must be /api/webhooks/<owner>/<repo>/<name>")
    if verify not in ("hmac_sha256", "bearer"):
        raise ValueError("a webhook source must verify hmac_sha256 or bearer")
    return {
        "kind": WEBHOOK_SOURCE_KIND,
        "name": name,
        "path": path,
        "verify": verify,
        "secret_ref": require(secret_ref, "secret", "a webhook credential"),
    }


def prompt_ref(path: str) -> dict[str, Any]:
    if not isinstance(path, str) or not Path(path).parts or Path(path).is_absolute() or ".." in Path(path).parts:
        raise ValueError("a PromptRef path must be relative to the Stormfile or the packaged templates")
    return {"kind": "prompt", "path": path}


def function_parts(reference: Any, *, legacy: bool = False) -> tuple[str, str]:
    """Return the stored module label and exported symbol of a bundle reference."""
    if isinstance(reference, Mapping) and reference.get("kind") in ("function", "machine_ref", "graph_ref"):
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
        if not label.startswith((":", "//", f"{DEFS_LABEL}:")):
            raise ValueError(f"a Starlark module label is //package:file, :file, or {DEFS_LABEL}:file")
        return value

    return reference


def _timer_source(name: str, every: Any, payload: Any, policy: str = "coalesce", max_catch_up: int = 10) -> dict[str, Any]:
    duration = require(every, "duration", "a timer source's interval")
    timer = TimerSource(name, duration.get("seconds"), payload, policy, max_catch_up)
    return {
        "kind": TimerSource.kind,
        "name": timer.name,
        "every": duration,
        # Keep event data opaque to manifest resolution (including nested `kind` fields).
        "payload_json": timer.payload_json,
        "policy": timer.policy,
        "max_catch_up": timer.max_catch_up,
    }


BUILTINS: dict[str, Any] = {
    "minutes": _duration(60),
    "hours": _duration(3600),
    "days": _duration(86400),
    "env_secret": _secret("env"),
    "onepassword": _secret("1password"),
    **PLUGINS.facts,
    "PromptRef": prompt_ref,
    "FunctionRef": _reference("function"),
    "MachineRef": _reference("machine_ref"),
    "GraphRef": _reference("graph_ref"),
    "valid_key": valid_key,
    "SkillRef": lambda repo, path: {
        "kind": "skill",
        "repo": require(repo, "git_repo", "a skill's repo")["name"],
        "path": path,
    },
    "budget": lambda elapsed=None: {"kind": "budget", "elapsed": elapsed},
    "allocation": lambda tokens, **buckets: {"kind": "allocation", "tokens": tokens, "buckets": buckets},
    "trigger": lambda target, source, on=None: {
        "kind": "trigger",
        "target": _target_name(target),
        "source": source,
        "on": [] if on is None else on if isinstance(on, list) else [on],
    },
    "_timer_source": _timer_source,
    "timer": lambda every: {"kind": "timer", "every": require(every, "duration", "a timer's interval")},
    "webhook": lambda repo, events: {"kind": "webhook", **source_repo(repo), "events": list(events)},
    "webhook_source": _webhook_source,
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
    #: Declarations actually made via storm.param(), by name.
    params: dict[str, dict[str, Any]] = field(default_factory=dict)


def workspace_root(path: Path, *, fallback: Path | None = None) -> Path:
    for parent in path.parents:
        if any((parent / marker).exists() for marker in ("MODULE.bazel", "WORKSPACE", ".git")):
            return parent
    return fallback or path.parent


def is_stormfile_name(name: str) -> bool:
    """Whether a regular file with this name is a directory entrypoint."""
    return name == "Stormfile" or (name.endswith(".star") and not name.startswith("_"))


def discover_stormfiles(path: Path) -> list[Path]:
    """A single file or a directory's top-level entrypoints, sorted by filename."""
    if path.is_file():
        return [path]
    if not path.is_dir():
        return []
    return sorted(
        entry
        for entry in path.iterdir()
        if is_stormfile_name(entry.name) and not entry.is_symlink() and entry.is_file()
    )


def resolve_label(
    label: str, stormfile: Path, *, repo_root: Path | None = None, workspace: Path | None = None
) -> Traversable:
    if label.startswith((f"{DEFS_LABEL}:", f"{REPOSITORY_DEFS_LABEL}:")):
        base, name = DEFS, label.split(":", 1)[1]
    elif label.startswith("//") and ":" in label:
        package, name = label[2:].split(":", 1)
        if Path(package).is_absolute() or ".." in Path(package).parts:
            raise StormfileError(f"cannot load {label}")
        base = (workspace or workspace_root(stormfile)) / package
    elif label.startswith(":"):
        base, name = stormfile.parent, label[1:]
    elif not label.startswith(("//", "@")):
        base, name = repo_root or workspace or workspace_root(stormfile), label
    else:
        raise StormfileError(f"cannot load {label}: expected a repo-relative path or a Starlark load label")
    if not name or Path(name).is_absolute() or ".." in Path(name).parts:
        raise StormfileError(f"cannot load {label}")
    path = base.joinpath(*Path(name).parts)
    if (
        repo_root is not None
        and isinstance(path, Path)
        and base is not DEFS
        and not path.resolve().is_relative_to(repo_root)
    ):
        raise StormfileError(f"cannot load {label}: it resolves outside the repository")
    if not path.is_file():
        raise StormfileError(f"cannot load {label}: there is no {path}")
    return path


def _namespaces(prelude: str) -> str:
    graph = (
        "graph_ref = GraphRef, provider = _provider, node = _node, select = _select, effect = _effect, "
        if "def _provider(" in prelude
        else ""
    )
    return (
        "duration = struct(minutes = minutes, hours = hours, days = days)\n"
        "source = struct(timer = _timer_source, "
        "forgejo_pulls = forgejo_pulls, midden_flakes = midden_flakes, "
        "sinbin_entries = sinbin_entries, chit_frontier = chit_frontier, tattle_plan = tattle_plan, "
        "webhook = webhook_source)\n"
        "storm = struct(repo = git_repo, current_repo = _current_repo, mount = host_mount, identity = forge_identity, "
        "model = ModelRef, param = _param, prompt = PromptRef, skill = SkillRef, budget = budget, allocation = allocation, "
        "actor = actor_bundle, record = _record, machine = _machine, wrap = _wrap, "
        f"machine_ref = MachineRef, {graph}rule = flow_rule, action = action, function = FunctionRef, trigger = trigger, "
        "timer = timer, webhook = webhook, view = view, "
        "flowset = flowset, apply = apply, env_secret = env_secret, onepassword = onepassword)\n"
    )


# Exact pre-layer interpreter inputs from the #1404 replay baseline, not a loadable
# authoring library. Missing manifest layers and embedded JSON null both pin this ABI.
_PRELAYER_PRELUDE, _PRELAYER_NAMESPACES, _PRELAYER_ALIASES = re.split(
    r"\n# Saved (?:namespace bindings|constructor aliases)\n",
    files("firestorm_starlark").joinpath("host/prelayer_prelude.txt").read_text(),
)


def new_module(
    apply: Any,
    prelude: str | None = PRELUDE,
    chart_prelude: str | None = None,
    *,
    current_repo: dict[str, Any] | None = None,
    declare_param: Any = param,
) -> Any:
    """A module a Stormfile or one of its libraries is evaluated in: constructors, prelude, and namespaces."""
    made = new_starlark_module()
    for name, constructor in BUILTINS.items():
        made.add_callable(name, constructor)

    def _current_repo() -> dict[str, Any]:
        if current_repo is None:
            raise ValueError("storm.current_repo() is only available inside a project Stormfile")
        return dict(current_repo)

    made.add_callable("_current_repo", _current_repo)
    made.add_callable("_param", declare_param)
    made.add_callable("_apply", apply)
    definitions = _PRELAYER_PRELUDE if prelude is None else prelude
    sl.eval(
        made,
        sl.parse("prelude.star", definitions, dialect=STARLARK_DIALECT),
        STARLARK_GLOBALS,
    )
    if chart_prelude is not None:
        # Old applied bundles and decision definitions saved two independent layers.
        sl.eval(made, sl.parse("machine_prelude.star", chart_prelude, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    namespaces = _PRELAYER_NAMESPACES if prelude is None else _namespaces(definitions)
    sl.eval(made, sl.parse("namespaces.star", namespaces, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    if prelude is None:
        sl.eval(made, sl.parse("legacy_constructors", _PRELAYER_ALIASES, dialect=STARLARK_DIALECT), STARLARK_GLOBALS)
    return made


def library_loader(sources: dict[str, str], *, prelude: str | None = PRELUDE, chart_prelude: str | None = None) -> Any:
    """A loader over a bundle's own record of its modules (source by label), each evaluated as when the bundle
    was built. Its apply() does nothing, so even the Stormfile can be loaded for a function it defines."""
    frozen: dict[str, Any] = {}

    def load(label: str) -> Any:
        if label not in frozen:
            if label not in sources:
                raise StormfileError(f"the bundle holds no module {label}")
            loaded = new_module(lambda _flowsets: None, prelude, chart_prelude)
            # Do not have a native loader retain a callback that closes over the same loader.
            sl.eval(loaded, sl.parse(label, sources[label], dialect=STARLARK_DIALECT), STARLARK_GLOBALS, sl.FileLoader(load))
            frozen[label] = loaded.freeze()
        return frozen[label]

    return sl.FileLoader(load)


def reference_slots(
    node: Any, path: tuple[str | int, ...] = ()
) -> Iterator[tuple[tuple[str | int, ...], str, str, str]]:
    """Each serialized policy pin, with its exact path (including repeated references)."""
    if isinstance(node, list):
        for index, item in enumerate(node):
            yield from reference_slots(item, (*path, index))
    elif isinstance(node, dict):
        if node.keys() == {"kind", "label", "name"} and node["kind"] in ("function", "machine_ref", "graph_ref"):
            label, name = function_parts(node)
            yield path, label, name, node["kind"]
        else:
            for key, value in sorted(node.items()):
                yield from reference_slots(value, (*path, key))


def reference_kind(label: str, name: str, loader: Any) -> str:
    """Classify the evaluated export, independently of how it was declared."""
    source = (
        f"load({json.dumps(label)}, _referenced = {json.dumps(name)})\n"
        'type(_referenced) if type(_referenced) != "struct" else '
        '("graph_ref" if getattr(_referenced, "kind", "") == "rule_graph" else '
        '("machine_ref" if hasattr(_referenced, "entry") and hasattr(_referenced, "args") else "struct"))'
    )
    ast = sl.parse("reference_check.star", source, dialect=STARLARK_DIALECT)
    return sl.eval(new_starlark_module(), ast, STARLARK_GLOBALS, loader)


def _validate_references(flowset: dict[str, Any], loader: Any) -> None:
    for label, name, kind in sorted({(label, name, kind) for _, label, name, kind in reference_slots(flowset)}):
        if reference_kind(label, name, loader) != kind:
            raise StormfileError(f"{label} {name} must be a {kind}")


def _evaluate_entry(
    entry: Path, text: str, loader: Any, current_repo: dict[str, Any] | None, declare_param: Any,
) -> list[dict[str, Any]]:
    applied: list[list[dict[str, Any]]] = []

    def apply(flowsets: list[dict[str, Any]]) -> None:
        if applied:
            raise ValueError("a Stormfile calls apply() once")
        applied.append(flowsets)

    module = new_module(apply, current_repo=current_repo, declare_param=declare_param)
    sl.eval(module, sl.parse(entry.name, text, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
    if not applied:
        raise StormfileError(f"{entry.name} applies nothing: end it with apply([flowset(...)])")
    flowsets = applied[0]
    if not isinstance(flowsets, list) or any(_kind(flowset) != "flowset" for flowset in flowsets):
        raise StormfileError(f"{entry.name}: apply() takes a list of flowset(...)")
    for flowset in flowsets:
        _validate_references(flowset, loader)
    return flowsets


def evaluate(
    stormfile: Path, *, current_repo: dict[str, Any] | None = None, repo_root: Path | None = None
) -> Evaluation:
    """Evaluate one Stormfile or a directory of entrypoints into a single bundle graph."""
    stormfile = stormfile.resolve()
    if repo_root is not None:
        repo_root = repo_root.resolve()
        if not stormfile.is_relative_to(repo_root):
            raise StormfileError(f"{stormfile} resolves outside the repository")
    is_directory = stormfile.is_dir()
    directory = stormfile if is_directory else stormfile.parent
    # For single files, keep the original workspace lookup for //package:file labels.
    if is_directory:
        workspace = repo_root or workspace_root(directory / "Stormfile", fallback=directory.parent)
    else:
        workspace = workspace_root(stormfile)
    entries = discover_stormfiles(stormfile) if is_directory else [stormfile]
    modules: dict[str, str] = {}
    frozen: dict[str, Any] = {}
    flowsets: list[dict[str, Any]] = []
    declared: dict[tuple[str, str], Path] = {}
    declarations: dict[str, dict[str, Any]] = {}

    def no_apply(_flowsets: Any) -> None:
        raise ValueError("apply() belongs in the Stormfile, not in a library it loads")

    def declare_param(*args: Any, **kwargs: Any) -> dict[str, Any]:
        declared = param(*args, **kwargs)
        name = declared["schema"]["name"]
        if name in declarations:
            raise ValueError(f"parameter {name} is declared twice; reuse the original declaration")
        declarations[name] = declared
        return declared

    def load(label: str) -> Any:
        if label not in frozen:
            text = resolve_label(label, entries[0], repo_root=repo_root, workspace=workspace).read_text()
            modules[label] = text
            loaded = new_module(no_apply, current_repo=current_repo, declare_param=declare_param)
            sl.eval(loaded, sl.parse(label, text, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
            frozen[label] = loaded.freeze()
        return frozen[label]

    loader = sl.FileLoader(load)
    try:
        for entry in entries:
            text = entry.read_text()
            applied = _evaluate_entry(entry, text, loader, current_repo, declare_param)
            for flowset in applied:
                names = [("flowset", flowset["name"])] + [("flow target", flow["name"]) for flow in flowset["flows"]]
                for kind, name in names:
                    first = declared.setdefault((kind, name), entry)
                    if first != entry:
                        raise StormfileError(f"duplicate {kind} name {name!r} in {first.name} and {entry.name}")
            label = entry.relative_to(workspace).as_posix() if is_directory else entry.name
            modules.setdefault(label, text)
            flowsets.extend(applied)
    except sl.StarlarkError as exc:
        raise StormfileError(str(exc)) from exc
    return Evaluation(flowsets=flowsets, modules=modules, directory=directory, params=declarations)


def _kind(value: Any) -> str | None:
    return value.get("kind") if isinstance(value, dict) else None
