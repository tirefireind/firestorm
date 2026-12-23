"""A built bundle: a Stormfile's deployments as one hermetic, content-addressed manifest.

Building resolves what the Stormfile only named. Every prompt and module source becomes a
layer addressed by its SHA-256. Every secret becomes a marker (`<SECRET:env:NAME>`,
`<SECRET:1password:op://...>`) the host resolves at launch, so a built bundle is safe to commit
and cache. Every actor bundle's prompt is checked against the inputs its rule declares it passes.
The manifest's id is the SHA-256 of its canonical bytes: the same Stormfile and prompts
always build the same id.

Installing writes a bundle into an instance's store and points its deployments at it after checking
its launch credentials. Ingress-only secrets are resolved at receipt time; no value is ever written.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import subprocess
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import lru_cache
from importlib.resources import files
from pathlib import Path
from threading import local
from typing import Any

import jinja2
from jinja2 import meta
from starlark import FileLoader, FrozenModule, StarlarkError

from firestorm.bundles import params
from firestorm.bundles.stormfile import (
    PRELUDE,
    WEBHOOK_SOURCE_KIND,
    Evaluation,
    StormfileError,
    evaluate,
    evaluate_frozen,
    library_loader,
    model_ref,
)
from firestorm.plugins.agent import HOST_ONLY_ENV
from firestorm.plugins.forgejo import ForgejoPulls
from firestorm.plugins.saved import adapter, target_binding

#: Where a PromptRef that is not beside the Stormfile resolves: Firestorm's packaged prompts. A
#: Traversable, as every packaged file is read: firestorm is a namespace package.
TEMPLATES = files("firestorm").joinpath("templates")
_JINJA = jinja2.Environment(autoescape=False)
_DEPLOYMENTS_KEY = "flowsets"  # Part of the digest-bearing manifest format.
REVIEW_ROSTER_ATTR = "workflow_options"  # Persisted attribute of review targets.


class BundleError(ValueError):
    """What is wrong with a Stormfile or a bundle, every problem at once."""

    def __init__(self, problems: list[str]) -> None:
        super().__init__("\n".join(problems))
        self.problems = problems


def digest(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def marker(secret: Mapping[str, Any]) -> str:
    return f"<SECRET:{secret['source']}:{secret['ref']}>"


@dataclass(frozen=True)
class Deployment:
    """Ordered traversal of a saved deployment, borrowing its declarations without rewriting them."""

    _data: dict[str, Any]

    @property
    def name(self) -> str:
        return self._data["name"]

    @property
    def targets(self) -> Sequence[dict[str, Any]]:
        return self._data["flows"]

    def target_index(self) -> dict[str, dict[str, Any]]:
        """Local reference lookup; as in the saved runtime, the last duplicate wins."""
        return {target["name"]: target for target in self.targets}

    def triggers(self, *, required: bool = False) -> Iterable[dict[str, Any]]:
        return self._data["triggers"] if required else self._data.get("triggers", ())

    def triggered_targets(
        self, matches: Callable[[dict[str, Any]], bool], *, required: bool = False
    ) -> Iterator[tuple[dict[str, Any], dict[str, Any]]]:
        """Resolve matching trigger edges locally; a matching dangling edge is an error."""
        targets = self.target_index()
        for trigger in self.triggers(required=required):
            if matches(trigger["source"]):
                yield trigger, targets[trigger["target"]]


@dataclass
class Bundle:
    manifest: dict[str, Any]
    #: Layer text by digest: every prompt and module source the manifest names.
    layers: dict[str, str] = field(default_factory=dict)

    @property
    def manifest_id(self) -> str:
        return "sha256:" + hashlib.sha256(canonical(self.manifest)).hexdigest()

    @property
    def deployments(self) -> list[dict[str, Any]]:
        return self.manifest[_DEPLOYMENTS_KEY]

    def iter_deployments(self, name: str | None = None) -> Iterator[Deployment]:
        """Visit declarations in manifest order without replacing this bundle or changing its pin."""
        for data in self.deployments:
            deployment = Deployment(data)
            if name is None or deployment.name == name:
                yield deployment

    def named_targets(self, name: str) -> Iterator[dict[str, Any]]:
        """Yield every match in stored order; callers decide whether the first or only match is valid."""
        for deployment in self.iter_deployments():
            for target in deployment.targets:
                if target["name"] == name:
                    yield target

    def deployment_view(self, deployments: Sequence[Deployment]) -> Bundle:
        """An inspection view, not the original manifest to persist or execute."""
        selected = [deployment._data for deployment in deployments]
        return Bundle({**self.manifest, _DEPLOYMENTS_KEY: selected}, self.layers)

    @classmethod
    def module_snapshot(cls, modules: Mapping[str, str], layers: dict[str, str]) -> Bundle:
        """Encode a pinned policy snapshot that has no deployments or secrets."""
        return cls({"layers": sorted(layers), "modules": dict(modules), _DEPLOYMENTS_KEY: [], "secrets": []}, layers)


def _pins(pins: Mapping[str, str]) -> dict[str, dict[str, Any]]:
    """`critic=openai/gpt-6.1-sol` or `critic.model=...`: the model an actor bundle is built with."""
    return {name.removesuffix(".model"): model_ref(ref) for name, ref in pins.items()}


def _compile_params(
    target: dict[str, Any], declarations: dict[str, Any], schemas: dict[str, Any], pinned: dict[str, Any]
) -> dict[str, Any]:
    """Extract parameter bindings but leave ordinary defaults in the target for all other consumers."""
    attrs = target["attr"]
    scalar_fields = target.get("param_attrs", {})
    bindings = []

    def limits(path: tuple[str | int, ...], kind: str) -> dict[str, Any] | None:
        if len(path) == 1 and path[0] in scalar_fields:
            return scalar_fields[path[0]]
        if kind == "model" and path[-1:] == ("model",):
            actor = None
            if len(path) == 2:
                actor = attrs[path[0]]
            elif (
                len(path) == 7
                and path[1:3] == ("fields", "reviewers")
                and path[4:]
                == (
                    "fields",
                    "actor",
                    "model",  # checked review-panel records
                )
            ):
                actor = attrs[path[0]]["fields"]["reviewers"][path[3]]["fields"]["actor"]
            if isinstance(actor, dict) and actor.get("kind") == "actor_bundle":
                if actor["name"] in pinned:
                    raise ValueError("a build-time pin cannot replace a declared model parameter")
                return {}
        if kind == "int" and path == ("allocation", "tokens") and attrs["allocation"].get("kind") == "allocation":
            buckets = attrs["allocation"]["buckets"]
            if any(type(value) is not int or value < 0 for value in buckets.values()):
                raise ValueError("tunable allocation tokens require fixed nonnegative bucket limits")
            return {"min": max(buckets.values(), default=0)}
        return None

    def walk(node: Any, path: tuple[str | int, ...] = ()) -> Any:
        if isinstance(node, list):
            return [walk(value, (*path, index)) for index, value in enumerate(node)]
        if not isinstance(node, dict):
            return node
        if node.get("kind") != params.MARKER:
            return {key: walk(value, (*path, key)) for key, value in node.items()}
        where = f"{target['name']}:{'.'.join(map(str, path))}"
        name = node.get("schema", {}).get("name")
        if declarations.get(name) != node:
            raise BundleError([f"{where}: expected a storm.param declaration"])
        try:
            schema = schemas.get(name, node["schema"])
            restrictions = limits(path, schema["kind"])
            if restrictions is None:
                raise ValueError("this field cannot use a dynamic parameter")
            schemas[name] = params.constrain(schema, restrictions)
        except ValueError as exc:
            raise BundleError([f"{where}: {name}: {exc}"]) from exc
        bindings.append({"name": name, "path": list(path)})
        return node["default"]

    compiled = {key: value for key, value in target.items() if key != "param_attrs"}
    compiled["attr"] = walk(attrs)
    if bindings:
        compiled["param_bindings"] = bindings
    return compiled


def _prompt_source(directory: Path, name: str) -> str | None:
    local, packaged = directory / name, TEMPLATES.joinpath(*Path(name).parts)
    path = local if local.is_file() else packaged
    return path.read_text() if path.is_file() else None


def _compile(
    evaluation: Evaluation,
    *,
    pins: Mapping[str, str] | None,
    prelude: str,
    read_prompt: Callable[[str], str | None] | None = None,
) -> tuple[Bundle, list[str]]:
    layers: dict[str, str] = {}
    problems: list[str] = []
    pinned = _pins(pins or {})

    def layer(text: str) -> str:
        key = digest(text)
        layers[key] = text
        return key

    def resolve(node: Any, where: str) -> Any:
        if isinstance(node, list):
            return [resolve(item, where) for item in node]
        if not isinstance(node, dict):
            return node
        kind = node.get("kind")
        if kind == params.MARKER:
            raise BundleError([f"{where}: dynamic parameters can only be used in tunable target fields"])
        if kind == "secret":
            return marker(node)
        if kind == "flow":
            where = node["name"]
        resolved = {key: resolve(value, where) for key, value in node.items()}
        if kind == "prompt":
            name = node["path"]
            text = read_prompt(name) if read_prompt is not None else _prompt_source(evaluation.directory, name)
            if text is None:
                problems.append(f"{where}: PromptRef {node['path']} is neither beside the Stormfile nor packaged")
            else:
                resolved["digest"] = layer(text)
        elif kind == "skill":
            # Read from the project's repository at its trusted branch when the bundle is applied.
            resolved["digest"] = None
        elif kind == "actor_bundle" and node["name"] in pinned:
            resolved["model"] = pinned[node["name"]]
        return resolved

    def compile_deployment(deployment: dict[str, Any], schemas: dict[str, Any]) -> dict[str, Any]:
        targets = [_compile_params(target, evaluation.params, schemas, pinned) for target in deployment["flows"]]
        return resolve({**deployment, "flows": targets}, deployment["name"])

    schemas: dict[str, Any] = {}
    deployments = [compile_deployment(deployment, schemas) for deployment in evaluation.deployments]
    from firestorm.bundles.prompt_fragments import (  # noqa: PLC0415 -- composition reads bundle layers
        packaged_fragments,
    )

    secrets = sorted({text for text in _strings(deployments) if text.startswith("<SECRET:")})
    # Effective schemas can get a bound from the field's type. Preserve which parameters
    # were explicitly bounded on both sides by the Stormfile author for the advisor.
    bounded_params = sorted(
        name for name in schemas if all(evaluation.params[name]["schema"][key] is not None for key in ("min", "max"))
    )
    manifest = {
        "version": 1,
        "modules": {label: layer(text) for label, text in sorted(evaluation.modules.items())},
        "prelude": layer(prelude),
        "prompt_fragments": {name: layer(text) for name, text in packaged_fragments().items()},
        _DEPLOYMENTS_KEY: deployments,
        "secrets": secrets,
        **({"params": schemas} if schemas else {}),
        **({"bounded_params": bounded_params} if bounded_params else {}),
    }
    manifest["layers"] = sorted(layers)
    bundle = Bundle(manifest=manifest, layers=layers)
    return bundle, problems


def build(evaluation: Evaluation, *, pins: Mapping[str, str] | None = None) -> Bundle:
    prompts: dict[str, str | None] = {}

    def read_prompt(name: str) -> str | None:
        if name not in prompts:
            prompts[name] = _prompt_source(evaluation.directory, name)
        return prompts[name]

    bundle = _build_current(evaluation, pins=pins, read_prompt=read_prompt)
    if evaluation.entries:

        def pin(text: str) -> str:
            key = digest(text)
            bundle.layers[key] = text
            return key

        # Admission inputs are not execution inputs: staged modules and assets are
        # never in the runtime module table, deployment records or secret inventory.
        bundle.manifest["authoring"] = {
            "entries": list(evaluation.entries),
            "repo": evaluation.current_repo,
            "modules": {
                label: pin(text)
                for label, text in evaluation.validation_modules.items()
                if label not in evaluation.modules
            },
            "prompts": {name: pin(text) for name, text in prompts.items() if text is not None},
            "pins": dict(pins or {}),
        }
        bundle.manifest["layers"] = sorted(bundle.layers)
    return bundle


def _build_current(
    evaluation: Evaluation,
    *,
    pins: Mapping[str, str] | None,
    read_prompt: Callable[[str], str | None],
) -> Bundle:
    bundle, problems = _compile(evaluation, pins=pins, prelude=PRELUDE, read_prompt=read_prompt)
    problems.extend(_current_problems(bundle))
    if evaluation.staged_deployments or evaluation.unattached_targets:
        from firestorm.bundles.topology import graph_problems  # noqa: PLC0415 -- analyzes staged layers

        staged_bundle, staged_problems = _compile(
            Evaluation(
                deployments=evaluation.staged_deployments,
                modules=evaluation.validation_modules,
                directory=evaluation.directory,
                params=evaluation.params,
            ),
            pins=None,
            prelude=PRELUDE,
            read_prompt=read_prompt,
        )
        problems.extend(staged_problems)
        staged_deployments = tuple(staged_bundle.iter_deployments())
        for problem in _webhook_path_problems([*bundle.iter_deployments(), *staged_deployments]):
            if problem not in problems:
                problems.append(problem)
        for deployment in staged_deployments:
            problems.extend(_trigger_problems(deployment))
            problems.extend(_topology_problems([deployment]))
            for target in deployment.targets:
                problems.extend(_auto_merge_problems(target))
                problems.extend(_contract_problems(target, staged_bundle.layers))
        problems.extend(graph_problems(staged_bundle, unattached=evaluation.unattached_targets))
    if problems:
        raise BundleError(problems)
    return bundle


def _webhook_path_problems(deployments: Iterable[Deployment]) -> list[str]:
    paths = [
        source["path"]
        for deployment in deployments
        for trigger in deployment.triggers(required=True)
        if isinstance(source := trigger.get("source"), dict)
        and source.get("kind") == WEBHOOK_SOURCE_KIND
        and isinstance(source.get("path"), str)
    ]
    return ["webhook source paths must be unique across a bundle"] if len(paths) != len(set(paths)) else []


def _current_problems(bundle: Bundle) -> list[str]:
    from firestorm.bundles.topology import graph_problems  # noqa: PLC0415 -- analyzes frozen declarations

    deployments = tuple(bundle.iter_deployments())
    problems = _webhook_path_problems(deployments)
    names = [deployment.name for deployment in deployments]
    if len(names) != len(set(names)):
        problems.append("deployment names must be unique across a bundle")
    names = [target["name"] for deployment in deployments for target in deployment.targets]
    if len(names) != len(set(names)):
        problems.append("flow target names must be unique across a bundle")
    problems.extend(_topology_problems(deployments))
    for deployment in deployments:
        problems.extend(_trigger_problems(deployment))
        for target in deployment.targets:
            problems.extend(_auto_merge_problems(target))
            problems.extend(_contract_problems(target, bundle.layers))
    problems.extend(graph_problems(bundle))
    return problems


def _frozen_layer(bundle: Bundle, key: str) -> str:
    text = bundle.layers[key]
    if digest(text) != key:
        raise ValueError(f"layer {key} does not match its digest")
    return text


def _current_authoring(bundle: Bundle) -> dict[str, Any]:
    manifest = bundle.manifest
    authoring = manifest.get("authoring")
    if not authoring or manifest.get("prelude") != digest(PRELUDE) or "machine_prelude" in manifest:
        raise BundleError(["fresh apply requires current authoring inputs; rebuild from the Stormfile"])
    if _frozen_layer(bundle, manifest["prelude"]) != PRELUDE:
        raise ValueError("invalid current prelude")
    return authoring


def _authoring_sources(bundle: Bundle, authoring: Mapping[str, Any]) -> dict[str, str]:
    runtime = bundle.manifest["modules"]
    staged = authoring["modules"]
    if runtime.keys() & staged.keys():
        raise ValueError("authoring modules cannot replace runtime modules")
    return {label: _frozen_layer(bundle, key) for label, key in (runtime | staged).items()}


def authoring_loader(bundle: Bundle) -> FileLoader:
    """Expose evaluated exports from the pinned current authoring closure, not runtime placements."""
    authoring = _current_authoring(bundle)
    modules: dict[str, FrozenModule] = {}
    evaluate_frozen(
        tuple(authoring["entries"]),
        _authoring_sources(bundle, authoring),
        authoring["repo"],
        export_modules=modules,
    )
    return FileLoader(modules.__getitem__)


def validate_current(bundle: Bundle) -> None:
    """Admit a prebuilt bundle for a fresh apply, not for read, inspection or replay."""
    try:
        authoring = _current_authoring(bundle)
        # Start by checking the actual runtime target slots, even if they differ from the source.
        if problems := _current_problems(bundle):
            raise BundleError(problems)
        sources = _authoring_sources(bundle, authoring)
        prompts = {name: _frozen_layer(bundle, key) for name, key in authoring["prompts"].items()}
        evaluation = evaluate_frozen(tuple(authoring["entries"]), sources, authoring["repo"])
        rebuilt = _build_current(evaluation, pins=authoring["pins"], read_prompt=prompts.get)
        for field in ("modules", _DEPLOYMENTS_KEY, "params", "bounded_params", "secrets"):
            if canonical(rebuilt.manifest.get(field)) != canonical(bundle.manifest.get(field)):
                raise ValueError(f"{field} does not match the frozen Stormfile; rebuild from source")
    except BundleError:
        raise
    except (KeyError, TypeError, AttributeError, ValueError, StarlarkError) as exc:
        raise BundleError([f"invalid bundle declaration: {exc}"]) from exc


def _auto_merge_problems(target: Mapping[str, Any]) -> list[str]:
    from firestorm.watch.config import (  # noqa: PLC0415 -- also used at binding time
        validate_auto_merge_bases,
        validate_auto_rebase_bases,
    )

    attrs = target["attr"]
    if target.get("adapter") == "review":
        try:
            bases = attrs.get("auto_merge_bases", [])
            validate_auto_merge_bases(bases, (attrs.get("repo") or {}).get("trusted_ref", "trunk"))
            validate_auto_rebase_bases(attrs.get("auto_rebase_bases", []), bases)
        except ValueError as exc:
            return [f"{target['name']}: {exc}"]
    return []


def _trigger_problems(deployment: Deployment) -> list[str]:
    from firestorm.bundles.binding import trigger_config  # noqa: PLC0415 -- reuse the dispatcher transport validation
    from firestorm.watch.timer import TimerSource, bind_timer  # noqa: PLC0415 -- same validation as the dispatcher

    targets = deployment.target_index()
    problems, seen = [], set()
    for trigger in deployment.triggers(required=True):
        name = trigger["target"]
        target, source = targets.get(name), trigger.get("source")
        if name in seen:
            problems.append(f"{name}: declare one trigger with all its schedules")
            continue
        seen.add(name)
        if target is None or not isinstance(source, dict):
            problems.append(f"{name}: a trigger needs an applied target and a source")
            continue
        if source.get("kind") == TimerSource.kind:
            try:
                bind_timer(target, trigger)
            except (KeyError, TypeError, ValueError) as exc:
                problems.append(f"{name}: invalid timer trigger: {exc}")
            continue
        if not target["attr"].get("repo"):
            problems.append(f"{name}: standing triggers require a target with a concrete repo")
            continue
        adapter = target.get("adapter")
        kind = source.get("kind")
        if kind == WEBHOOK_SOURCE_KIND:
            from firestorm.bundles.webhooks import bind_webhook  # noqa: PLC0415 -- same validation as delivery

            try:
                bind_webhook(target, trigger, "")
            except (KeyError, TypeError, ValueError) as exc:
                problems.append(f"{name}: invalid webhook trigger: {exc}")
            continue
        allowed_sources = target_binding(target, infer=False).standing
        if adapter is None and target.get("implementation") is not None:
            allowed_sources = (ForgejoPulls.kind,)
        pull_source = kind == ForgejoPulls.kind
        if kind not in allowed_sources:
            problems.append(f"{name}: {kind!r} is not a supported source for this rule")
            continue
        schedules = trigger.get("on")
        if (
            not isinstance(schedules, list)
            or not schedules
            or any(not _supported_schedule(source, event, pull_source) for event in schedules)
        ):
            problems.append(f"{name}: trigger schedules need positive timers or webhooks for the same pull source")
            continue
        active_within = source.get("active_within")
        if active_within is not None and not _positive_duration(active_within):
            problems.append(f"{name}: active_within must be a positive duration")
            continue
        repo, identity = target["attr"].get("repo") or {}, target["attr"].get("identity") or {}
        same_project = (source.get("project"), source.get("forge")) == (repo.get("repo"), repo.get("forge"))
        if not same_project or (pull_source and source.get("credential") != identity.get("token")):
            problems.append(f"{name}: target and trigger must use the same repository and identity")
            continue
        try:
            trigger_config(target, trigger)
        except (KeyError, TypeError, ValueError) as exc:
            problems.append(f"{name}: invalid trigger: {exc}")
    return problems


def _positive_duration(duration: Any) -> bool:
    return (
        isinstance(duration, dict)
        and duration.get("kind") == "duration"
        and type(duration.get("seconds")) is int
        and duration["seconds"] > 0
    )


def _supported_schedule(source: dict[str, Any], event: Any, pull_source: bool) -> bool:
    if not isinstance(event, dict):
        return False
    if event.get("kind") == "timer":
        return _positive_duration(event.get("every"))
    if not (pull_source and event.get("kind") == "webhook"):
        return False
    if any(event.get(field) != source.get(field) for field in ("repo", "project", "forge")):
        return False
    events = event.get("events")
    return (
        isinstance(events, list)
        and bool(events)
        and all(isinstance(name, str) and bool(name.strip()) for name in events)
    )


def _load_library(sources: tuple[tuple[str, str], ...], prelude: str | None, chart_prelude: str | None) -> Any:
    return library_loader(dict(sources), prelude=prelude, chart_prelude=chart_prelude)


_libraries = local()


def bundle_loader(bundle: Bundle, *, allow_missing_modules: bool = False) -> Any:
    """Reuse frozen libraries for the same pinned code and DSL on this thread."""
    # Per-host entrypoints can still bind Python callables. Only the library of
    # frozen imports (with a no-op apply and no host authority) is shared here.
    if not hasattr(_libraries, "load"):
        _libraries.load = lru_cache(maxsize=16)(_load_library)
    manifest = bundle.manifest
    sources = tuple(
        sorted(
            (label, bundle.layers[key])
            for label, key in manifest["modules"].items()
            if not allow_missing_modules or key in bundle.layers
        )
    )
    return _libraries.load(
        sources,
        bundle.layers[manifest["prelude"]] if "prelude" in manifest else None,
        bundle.layers[manifest["machine_prelude"]] if "machine_prelude" in manifest else None,
    )


def _mend_strategy_problems(target: Mapping[str, Any]) -> list[str]:
    if adapter(target) != "mend":
        return []
    # Catalog-only targets can name a mend adapter without carrying launch attributes.
    attrs = target.get("attr", {})
    strategy = attrs.get("strategy", "heavy")
    name = target["name"]
    problems = []
    if strategy not in ("heavy", "prewalk_light", "plan_light"):
        problems.append(f"{name}: invalid mend strategy {strategy!r}")
    if strategy in ("prewalk_light", "plan_light"):
        finisher = attrs.get("finisher")
        if not isinstance(finisher, dict) or finisher.get("kind") != "actor_bundle":
            problems.append(f"{name}: strategy {strategy} requires finisher to be an actor_bundle")
    planner = attrs.get("planner")
    if planner is not None and (not isinstance(planner, dict) or planner.get("kind") != "actor_bundle"):
        problems.append(f"{name}: planner must be an actor_bundle")
    return problems


def _contract_problems(target: Mapping[str, Any], layers: Mapping[str, str]) -> list[str]:
    """Check the launch contract and each actor's nonblank prompt and declared inputs."""
    problems = _mend_strategy_problems(target)
    inputs = target["inputs"]
    contracts = []
    host_secrets = {f"<SECRET:env:{key}>" for key in HOST_ONLY_ENV}
    for name, value in actor_contracts(target["attr"]):
        contracts.append((name, value["name"], value["template"]))
        for key, secret in value["env"].items():
            if key in HOST_ONLY_ENV or (isinstance(secret, str) and secret in host_secrets):
                problems.append(f"{target['name']}: {value['name']}'s {key} would forward host-only credentials")
    if protocol := target["attr"].get("report_protocol"):
        contracts.append((f"{REVIEW_ROSTER_ATTR}.reviewers.actor", "review report protocol", protocol))
    for name, actor, template in contracts:
        if "adapter" not in target and "." in name and name not in inputs:
            # Legacy bundles stored reviewer dictionaries without their contract.
            continue
        text = layers.get(template.get("digest") or "")
        if text is None:
            continue  # Already a problem: the template was not found.
        if not text.strip():
            problems.append(f"{target['name']}: {actor}'s template {template['path']} is blank")
            continue
        try:
            used = meta.find_undeclared_variables(_JINJA.parse(text))
        except jinja2.TemplateError as exc:
            problems.append(f"{target['name']}: {actor}'s template {template['path']}: {exc}")
            continue
        passed = set(inputs.get(name, []))
        missing = sorted(used - passed)
        if missing:
            problems.append(
                f"{target['name']}: {actor}'s template {template['path']} uses {', '.join(missing)}, "
                f"which {target['rule']} does not pass its {name}"
            )
    return problems


def actor_contracts(node: Any, path: str = "") -> Iterator[tuple[str, dict[str, Any]]]:
    """Each actor and the attr path that declares its prompt variables."""
    if isinstance(node, list):
        for item in node:
            yield from actor_contracts(item, path)
    elif isinstance(node, dict):
        if node.get("kind") == "actor_bundle":
            yield path, node
        else:
            wrapped = node.keys() == {"kind", "fields"} and node["kind"] in ("starlark_struct", "starlark_dict")
            fields = node["fields"] if wrapped else node
            for field, value in fields.items():
                yield from actor_contracts(value, f"{path}.{field}" if path else field)


def _topology_problems(deployments: Iterable[Deployment]) -> list[str]:
    """Directed edges require a named peer and explicit consent at both endpoints."""
    actors: dict[str, dict[str, Any]] = {}
    problems = []
    for deployment in deployments:
        for target in deployment.targets:
            for _, actor in actor_contracts(target["attr"]):
                name = actor["name"]
                # Reuse of the same actor bundle in several target contracts is normal.
                policy = {
                    key: actor.get(key) for key in ("accepts", "send_to", "max_queue_depth", "max_outbound_parked")
                }
                if name in actors and actors[name] != policy:
                    problems.append(f"actor {name}: conflicting mailbox declarations")
                actors[name] = policy
    for name, actor in actors.items():
        for edge, reciprocal in (("send_to", "accepts"), ("accepts", "send_to")):
            for peer in actor.get(edge) or []:
                if peer not in actors:
                    problems.append(f"actor {name}: {edge} names unknown actor {peer}")
                elif name not in (actors[peer].get(reciprocal) or []):
                    problems.append(f"actor {name}: {edge} {peer} lacks reciprocal {reciprocal} consent")
    return problems


def _strings(node: Any):
    if isinstance(node, str):
        yield node
    elif isinstance(node, list):
        for item in node:
            yield from _strings(item)
    elif isinstance(node, dict):
        for value in node.values():
            yield from _strings(value)


def build_stormfile(
    stormfile: Path,
    *,
    pins: Mapping[str, str] | None = None,
    current_repo: dict[str, Any] | None = None,
    repo_root: Path | None = None,
) -> Bundle:
    try:
        evaluation = evaluate(stormfile, current_repo=current_repo, repo_root=repo_root)
    except StormfileError as exc:
        raise BundleError([str(exc)]) from exc
    return build(evaluation, pins=pins)


def check(stormfile: Path, *, current_repo: dict[str, Any] | None = None) -> list[str]:
    """Every problem with a Stormfile: its evaluation, its references, its prompts' contracts."""
    try:
        build_stormfile(stormfile, current_repo=current_repo)
    except BundleError as exc:
        return exc.problems
    return []


def write(bundle: Bundle, directory: Path) -> Path:
    """A bundle on disk: `manifest.json` and one file per layer, named by its digest."""
    layers = directory / "layers"
    layers.mkdir(parents=True, exist_ok=True)
    for key, text in bundle.layers.items():
        _write_atomically(layers / key.removeprefix("sha256:"), text)
    _write_atomically(
        directory / "manifest.json",
        json.dumps({"manifest_id": bundle.manifest_id, **bundle.manifest}, indent=1, sort_keys=True) + "\n",
    )
    return directory


def read(directory: Path, *, allow_missing_layers: bool = False) -> Bundle:
    """Read and verify a bundle; only inspection may tolerate absent (not corrupt) layers."""
    stored = json.loads((directory / "manifest.json").read_text())
    claimed = stored.pop("manifest_id")
    layers = {}
    for key in stored["layers"]:
        try:
            layers[key] = (directory / "layers" / key.removeprefix("sha256:")).read_text()
        except FileNotFoundError:
            if not allow_missing_layers:
                raise
    bundle = Bundle(manifest=stored, layers=layers)
    problems = [f"layer {key} does not match its digest" for key, text in bundle.layers.items() if digest(text) != key]
    if bundle.manifest_id != claimed:
        problems.append(f"the manifest is {bundle.manifest_id}, not the {claimed} it claims")
    # Historical module-only pins may contain no deployment table.
    if _DEPLOYMENTS_KEY in stored:
        for deployment in bundle.iter_deployments():
            for target in deployment.targets:
                problems.extend(_mend_strategy_problems(target))
    if problems:
        raise BundleError(problems)
    return bundle


def read_pin(instance: Path, manifest_id: str, *, inspection: bool = False) -> Bundle:
    """Read an applied or recorded revision, never a replacement installed under the same path."""
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", manifest_id):
        raise BundleError(["invalid bundle manifest id"])
    bundle = read(instance / "bundles" / manifest_id.removeprefix("sha256:"), allow_missing_layers=inspection)
    if bundle.manifest_id != manifest_id:
        raise BundleError(["pinned bundle does not match its recorded revision"])
    return bundle


def op_read(ref: str) -> bool:
    """Whether 1Password can read a reference on this host. The value is discarded."""
    try:
        return subprocess.run(["op", "read", ref], capture_output=True, timeout=60, check=False).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def provisioned_secrets(instance: Path) -> set[str]:
    """The environment variables the instance's own services are given at run time (from systemd
    credentials, say), as its config.json declares them: names, never values."""
    try:
        names = json.loads((instance / "config.json").read_text()).get("provisioned_secrets", [])
    except (OSError, ValueError):
        return set()
    return {name for name in names if isinstance(name, str)}


@dataclass(frozen=True)
class DeploymentPublication:
    name: str
    targets: tuple[str, ...]
    standing_targets: tuple[str, ...]
    needs_active_pointer: bool


def deployment_publications(deployments: Iterable[Deployment]) -> tuple[DeploymentPublication, ...]:
    """Project reconcile's publication view of the supplied declarations, in order."""
    from firestorm.watch.timer import TimerSource  # noqa: PLC0415 -- use the dispatcher's source kind

    publications = []
    for deployment in deployments:
        targets = tuple(target["name"] for target in deployment.targets)
        routes = [(trigger["target"], trigger["source"]["kind"]) for trigger in deployment.triggers(required=True)]
        # A webhook-only deployment is reached by the project snapshot. Mixed deployments
        # and untriggered targets (e.g. templates) still need global publication.
        needs_pointer = (
            not routes
            or any(kind != WEBHOOK_SOURCE_KIND for _, kind in routes)
            or {target for target, _ in routes} != set(targets)
        )
        publications.append(
            DeploymentPublication(
                name=deployment.name,
                targets=targets,
                standing_targets=tuple(
                    target for target, kind in routes if kind not in {TimerSource.kind, WEBHOOK_SOURCE_KIND}
                ),
                needs_active_pointer=needs_pointer,
            )
        )
    return tuple(publications)


def install(
    bundle: Bundle,
    instance: Path,
    *,
    environ: Mapping[str, str],
    read_1password: Callable[[str], bool] | None = op_read,
    now: datetime | None = None,
    publish_deployments: set[str] | None = None,
) -> Path:
    """Store a bundle and publish the selected deployments (all by default) after checking secrets.
    Secrets used outside ingress must resolve on the host or be provisioned for its services.
    `read_1password=None` leaves 1Password references unchecked."""
    problems = []
    provisioned = provisioned_secrets(instance)
    # A webhook-only credential belongs to the web service. Reconciliation can
    # install its policy before provisioning; receive() still fails closed.
    # Count the full wire records, not just targets and triggers; other fields may use the same marker.
    references = Counter(_strings(bundle.deployments))
    ingress = set()
    for deployment in bundle.iter_deployments():
        for trigger in deployment.triggers(required=True):
            source = trigger["source"]
            if source.get("kind") == WEBHOOK_SOURCE_KIND:
                secret = source["secret_ref"]
                references[secret] -= 1
                ingress.add(secret)
    for text in bundle.manifest["secrets"]:
        if text in ingress and references[text] == 0:
            continue
        source, ref = text.removeprefix("<SECRET:").removesuffix(">").split(":", 1)
        if source == "env" and not environ.get(ref) and ref not in provisioned:
            problems.append(f"{text} does not resolve: no {ref} in the host's environment")
        elif source == "1password" and read_1password is not None and not read_1password(ref):
            problems.append(f"{text} does not resolve: 1Password cannot read it")
    if problems:
        raise BundleError(problems)
    store = instance / "bundles"
    destination = write(bundle, store / bundle.manifest_id.removeprefix("sha256:"))
    at = (now or datetime.now(UTC)).isoformat()
    for deployment in bundle.iter_deployments():
        name = deployment.name
        if publish_deployments is None or name in publish_deployments:
            activate(instance, name, bundle.manifest_id, at)
    return destination


def _pointer_manifest_id(pointer: Path) -> str:
    return json.loads(pointer.read_text())["manifest_id"]


def activate(instance: Path, deployment: str, manifest_id: str, at: str, *, expected: str | None = None) -> None:
    """Point one deployment at an installed bundle, serializing concurrent publishers."""
    active = instance / "bundles" / "active"
    active.mkdir(parents=True, exist_ok=True)
    pointer = active / f"{deployment}.json"
    with (active / ".publish.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if expected is not None and (not pointer.is_file() or _pointer_manifest_id(pointer) != expected):
            raise BundleError(["the applied bundle changed; read its current manifest before revising"])
        _write_atomically(pointer, json.dumps({"manifest_id": manifest_id, "installed_at": at}, sort_keys=True) + "\n")


def deactivate(instance: Path, deployment: str, *, expected: str) -> None:
    """Retire a publisher's pointer (including live revisions), not a replacement publisher's."""
    store = instance / "bundles"
    active = store / "active"
    if not active.is_dir():
        return
    pointer = active / f"{deployment}.json"
    with (active / ".publish.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not pointer.is_file():
            return
        current = _pointer_manifest_id(pointer)
        if current != expected:
            bundle = read(store / current.removeprefix("sha256:"))
            revisions = bundle.manifest.get("revisions", [])
            if not revisions or revisions[0]["parent"] != expected:
                return
        pointer.unlink()


def read_env_file(path: Path) -> dict[str, str]:
    """KEY=VALUE lines, as systemd's EnvironmentFile reads them; comments and blanks skipped."""
    values = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def _write_atomically(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.{os.getpid()}")
    partial.write_text(text)
    partial.replace(path)
