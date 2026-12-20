"""Evaluate pinned Starlark flows and collect their effects until the next wait."""

from __future__ import annotations

import json
import re
from contextvars import ContextVar
from typing import Any

import starlark as sl

from firestorm.bundles.manifest import Bundle, bundle_loader
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS, function_parts
from firestorm.plugins.registry import PLUGINS

_KEY = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}")

_RESTORE = """
def _restore(values, paths):
    for path in paths:
        container = values
        for part in path[:-1]:
            container = container[part]
        key = path[-1]
        container[key] = struct(**container[key])
    return values

def call(args, paths):
    return _entry(*_restore(args, paths))
"""

_HARNESS = """
def replay(values, paths, results, legacy, webhook):
    event, attrs, resources = _restore(values, paths)
    actors = {}
    publications = []
    completions = []
    webhook_effects = []

""" + PLUGINS.effects["spawn_actor"].starlark + """
    def await_all(futures):
        if [key for key in futures if key not in actors]:
            fail("await_all requires futures from spawn_actor")
        if [key for key in futures if key not in results]:
            _suspend({"actors": actors, "publications": publications, "completions": completions})
        return [results[key] for key in futures]

""" + PLUGINS.effects["post"].starlark + """
    def done(result):
        completions.append(result)

    def trigger_watch(watch, retry = []):
        webhook_effects.append({"action": "trigger_watch", "watch": watch, "retry": retry})

    def wake_pr_owner(watch, event_kind, pr = None):
        # This is an observation request, never permission to prompt from a payload.
        webhook_effects.append({"action": "wake_pr_owner", "watch": watch, "event_kind": event_kind, "pr": pr})

    actions = dict(spawn_actor = spawn_actor, await_all = await_all, done = done)
    if webhook:
        actions.update(trigger_watch = trigger_watch, wake_pr_owner = wake_pr_owner)
    item = event.get("pr", {})
    _entry(struct(
        event = event,
        args = struct(**event.get("args", {})),
        attr = attrs if legacy else struct(**attrs),
        resources = struct(**resources),
        actions = struct(**actions),
        item = struct(post = post, **item),
    ))
    plan = {"actors": actors, "publications": publications, "completions": completions}
    if webhook:
        plan["webhook_effects"] = webhook_effects
    return plan
"""


class FlowError(ValueError):
    """A pinned flow reached an invalid program or effect contract."""


def record(**fields: Any) -> dict[str, Any]:
    """Pass a Starlark record across the Python boundary without converting its maps to records."""
    return {"kind": "starlark_struct", "fields": fields}


def _packed(values: list[Any]) -> tuple[list[Any], list[list[str | int]]]:
    """Prepare a postorder set of record conversions for the bounded Starlark interpreter."""
    paths: list[list[str | int]] = []

    def visit(value: Any, path: list[str | int]) -> Any:
        if isinstance(value, (list, tuple)):
            return [visit(member, [*path, index]) for index, member in enumerate(value)]
        if not isinstance(value, dict):
            return value
        kind = value.get("kind")
        if kind in ("starlark_struct", "starlark_dict") and value.keys() == {"kind", "fields"}:
            fields = {field: visit(member, [*path, field]) for field, member in value["fields"].items()}
            if kind == "starlark_struct":
                paths.append(path)
            return fields
        return {key: visit(member, [*path, key]) for key, member in value.items()}

    return visit(values, []), paths


def _duration(value: Any, effect: str, *, minimum: int = 0) -> int:
    if isinstance(value, dict) and value.get("kind") == "duration":
        value = value.get("seconds")
    if type(value) is not int or not minimum <= value <= 30 * 86400:
        raise FlowError(f"{effect} requires a duration between {minimum} seconds and 30 days")
    return value


def _actor_request(key: str, request: dict[str, Any], *, legacy: bool) -> dict[str, Any]:
    actor, inputs = request["actor"], request["inputs"]
    if not isinstance(actor, dict) or actor.get("kind") != "actor_bundle" or not isinstance(inputs, dict):
        raise FlowError(f"actor future {key} requires an actor bundle and a map of input values")
    retry = request["retry"]
    if retry is None:
        retry = {"attempts": 2 if legacy else 1}
    if not isinstance(retry, dict) or retry.keys() - {"attempts", "initial", "cap"}:
        raise FlowError(f"actor future {key} retry accepts attempts, initial and cap")
    attempts = retry.get("attempts", 1)
    if type(attempts) is not int or not 1 <= attempts <= 32:
        raise FlowError(f"actor future {key} retry attempts must be between 1 and 32")
    initial = _duration(retry.get("initial", 0), f"actor future {key} retry initial")
    cap = _duration(retry.get("cap", initial), f"actor future {key} retry cap")
    if cap < initial:
        raise FlowError(f"actor future {key} retry cap must cover the initial delay")
    return {
        "actor": actor,
        "inputs": inputs,
        "deadline": _duration(request["deadline"], f"actor future {key} deadline", minimum=1),
        "retry": {"attempts": attempts, "initial": initial, "cap": cap},
    }


def actor_requests(actors: dict[str, Any], *, legacy: bool = False) -> dict[str, Any]:
    """Normalize future requests identically for graph offers and coroutine replay."""
    if len(actors) > 32 or any(not isinstance(key, str) or not _KEY.fullmatch(key) for key in actors):
        raise FlowError("a flow can declare at most 32 actor futures with bounded keys")
    return {key: _actor_request(key, request, legacy=legacy) for key, request in actors.items()}


class FlowHost:
    def __init__(self, bundle: Bundle, implementation: dict[str, str] | str | None = None) -> None:
        self.loader = bundle_loader(bundle)
        self.modules = bundle.manifest["modules"]
        self.implementation = implementation
        self.legacy = isinstance(implementation, str)
        self._graphs: dict[tuple[str, str], RuleGraph] = {}
        self._cache: dict[tuple[str, str], sl.FrozenModule] = {}
        self._waiting: ContextVar[dict[str, Any] | None] = ContextVar("flow_waiting", default=None)

    def _suspend(self, plan: dict[str, Any]) -> None:
        self._waiting.set(plan)
        raise RuntimeError("flow is waiting for effects")

    def _module(self, ref: dict[str, str] | str) -> sl.FrozenModule:
        try:
            parts = function_parts(ref, legacy=isinstance(ref, str))
        except ValueError as exc:
            raise FlowError(str(exc)) from exc
        label, function = parts
        if label not in self.modules:
            raise FlowError(f"flow function must come from a bundled module: {label}")
        if parts not in self._cache:
            module = sl.Module()
            module.add_callable("_suspend", self._suspend)
            source = f"load({json.dumps(label)}, _entry = {json.dumps(function)})\n" + _RESTORE + _HARNESS
            try:
                ast = sl.parse("flow_runtime.star", source, dialect=STARLARK_DIALECT)
                sl.eval(module, ast, STARLARK_GLOBALS, self.loader)
            except sl.StarlarkError as exc:
                raise FlowError(f"could not load flow function {label}.{function}: {exc}") from exc
            self._cache[parts] = module.freeze()
        return self._cache[parts]

    def graph(self, ref: dict[str, str]) -> RuleGraph:
        parts = function_parts(ref)
        if parts not in self._graphs:
            self._graphs[parts] = RuleGraph(ref, self.loader)
        return self._graphs[parts]

    def evaluate(self, ref: dict[str, str] | str, *args: Any) -> tuple[Any, list[str]]:
        """Evaluate a pure policy and return its graph path, if it has one."""
        try:
            if isinstance(ref, dict) and ref.get("kind") == "graph_ref":
                return self.graph(ref).evaluate(*_packed(list(args)))
            return self._module(ref).call("call", *_packed(list(args))), []
        except (sl.StarlarkError, ValueError) as exc:
            raise FlowError(f"could not evaluate bundled function: {exc}") from exc

    def call(self, ref: dict[str, str] | str, *args: Any) -> Any:
        """Evaluate a bundled pure function, such as a run key, resource or policy decision."""
        return self.evaluate(ref, *args)[0]

    def replay(
        self,
        event: dict[str, Any],
        attrs: dict[str, Any],
        results: dict[str, Any],
        *,
        resources: dict[str, Any] | None = None,
        webhook: bool = False,
    ) -> dict[str, Any]:
        if self.implementation is None:
            raise FlowError("flow replay requires a bundled implementation")
        module = self._module(self.implementation)
        tracking = self._waiting.set(None)
        try:
            plan = module.call("replay", *_packed([event, attrs, resources or {}]), results, self.legacy, webhook)
            suspended = False
        except sl.StarlarkError as exc:
            plan = self._waiting.get()
            if plan is None:
                raise FlowError(f"could not evaluate flow: {exc}") from exc
            suspended = True
        finally:
            self._waiting.reset(tracking)
        actors, publications, completions = plan["actors"], plan["publications"], plan["completions"]
        actors = actor_requests(actors, legacy=self.legacy)
        if len(publications) + len(completions) > 1:
            raise FlowError("a flow can finish or publish only once")
        if (publications or completions) and set(actors) - results.keys():
            raise FlowError("a flow must await its actors before finishing or publishing")
        if not publications and not completions and not suspended:
            raise FlowError("a flow must complete, publish or wait for effects")
        return {
            **plan,
            "actors": actors,
            "suspended": suspended,
        }
