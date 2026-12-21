"""Decoders for function, machine and coroutine ABIs in digest-pinned bundles.

No graph execution or fallback belongs here. A caller selects the saved ABI
before evaluation; an evaluation failure does not change that selection.
"""

from __future__ import annotations

import json
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

import starlark as sl

from firestorm.bundles.manifest import Bundle, bundle_loader, digest
from firestorm.bundles.runtime import RuleError, actor_requests, pack_records
from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS, function_parts, new_starlark_module
from firestorm.plugins.registry import PLUGINS

if TYPE_CHECKING:
    from firestorm.statechart import StateChart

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

_HARNESS = (
    """
def replay(values, paths, results, legacy, webhook):
    event, attrs, resources = _restore(values, paths)
    actors = {}
    publications = []
    completions = []
    webhook_effects = []

"""
    + PLUGINS.effects["spawn_actor"].starlark
    + """
    def await_all(futures):
        if [key for key in futures if key not in actors]:
            fail("await_all requires futures from spawn_actor")
        if [key for key in futures if key not in results]:
            _suspend({"actors": actors, "publications": publications, "completions": completions})
        return [results[key] for key in futures]

"""
    + PLUGINS.effects["post"].starlark
    + """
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
)


def opaque_payload(value: Any) -> Any:
    """Keep user payload maps out of the historical record decoder."""
    if isinstance(value, list):
        return [opaque_payload(item) for item in value]
    if isinstance(value, dict):
        fields = {key: opaque_payload(item) for key, item in value.items()}
        if value.keys() == {"kind", "fields"} and value["kind"] in ("starlark_struct", "starlark_dict"):
            return {"kind": "starlark_dict", "fields": fields}
        return fields
    return value


def verify_rule_layers(bundle: Bundle) -> None:
    """Verify executable layers before selecting an ABI, even for an in-memory bundle."""
    manifest = bundle.manifest
    layers = {
        *manifest["modules"].values(),
        *(manifest[key] for key in ("prelude", "machine_prelude") if key in manifest),
    }
    for layer in sorted(layers):
        if layer not in bundle.layers or digest(bundle.layers[layer]) != layer:
            raise RuleError(f"pinned layer {layer} does not match its digest")


class HistoricalRules:
    def __init__(self, bundle: Bundle, manifest_id: str) -> None:
        if bundle.manifest_id != manifest_id:
            raise RuleError("historical bundle does not match its recorded revision")
        verify_rule_layers(bundle)
        self._bundle = bundle
        self._loader = bundle_loader(bundle)
        self._cache: dict[tuple[str, str, bool], sl.FrozenModule] = {}
        self._waiting: ContextVar[dict[str, Any] | None] = ContextVar("historical_waiting", default=None)

    def _suspend(self, plan: dict[str, Any]) -> None:
        self._waiting.set(plan)
        raise RuntimeError("flow is waiting for effects")

    def _module(self, ref: dict[str, str] | str, *, coroutine: bool = False) -> sl.FrozenModule:
        if not isinstance(ref, str) and (not isinstance(ref, dict) or ref.get("kind") != "function"):
            raise RuleError("historical function execution requires a function reference")
        try:
            parts = function_parts(ref, legacy=isinstance(ref, str))
        except ValueError as exc:
            raise RuleError(str(exc)) from exc
        label, function = parts
        if label not in self._bundle.manifest["modules"]:
            raise RuleError(f"flow function must come from a bundled module: {label}")
        key = (*parts, coroutine)
        if key not in self._cache:
            module = new_starlark_module()
            source = f"load({json.dumps(label)}, _entry = {json.dumps(function)})\n" + _RESTORE
            if coroutine:
                module.add_callable("_suspend", self._suspend)
                source += _HARNESS
            try:
                ast = sl.parse("flow_runtime.star", source, dialect=STARLARK_DIALECT)
                sl.eval(module, ast, STARLARK_GLOBALS, self._loader)
            except sl.StarlarkError as exc:
                raise RuleError(f"could not load flow function {label}.{function}: {exc}") from exc
            self._cache[key] = module.freeze()
        return self._cache[key]

    def call(self, ref: dict[str, str] | str, *args: Any) -> Any:
        try:
            return self._module(ref).call("call", *pack_records(list(args)))
        except (sl.StarlarkError, ValueError) as exc:
            raise RuleError(f"could not evaluate historical function: {exc}") from exc

    def chart(self, ref: dict[str, str]) -> StateChart:
        from firestorm.statechart import StateChart  # noqa: PLC0415 -- the decision adapter uses the graph runtime

        if ref.get("kind") != "machine_ref":
            raise RuleError("historical chart execution requires a machine_ref")
        label, name = function_parts(ref)
        bundle = self._bundle
        manifest = bundle.manifest
        sources = {key: bundle.layers[layer] for key, layer in manifest["modules"].items()}
        if label not in sources:
            raise RuleError(f"chart must come from a bundled module: {label}")
        return StateChart.from_source(
            sources[label],
            name,
            filename=label,
            modules=sources,
            # None selects the pre-layer ABI, just as it does for bundle_loader.
            prelude=bundle.layers[manifest["prelude"]] if "prelude" in manifest else None,
            chart_prelude=bundle.layers[manifest["machine_prelude"]] if "machine_prelude" in manifest else None,
            historical=True,
        )

    def complete(
        self, ref: dict[str, str] | str, event: dict[str, Any], attrs: dict[str, Any], *, webhook: bool = False
    ) -> tuple[Any, list[dict[str, Any]]]:
        """Run an old completion-only timer or ingress implementation without gaining any authority."""
        plan = self.replay(ref, event, attrs, {}, webhook=webhook)
        if plan["actors"] or plan["publications"] or plan["suspended"] or len(plan["completions"]) != 1:
            source = "webhook" if webhook else "timer"
            raise RuleError(f"a {source} rule must complete without actor or publication effects")
        return plan["completions"][0], plan.get("webhook_effects", [])

    def replay(
        self,
        ref: dict[str, str] | str,
        event: dict[str, Any],
        attrs: dict[str, Any],
        results: dict[str, Any],
        *,
        resources: dict[str, Any] | None = None,
        webhook: bool = False,
    ) -> dict[str, Any]:
        legacy = isinstance(ref, str)
        module = self._module(ref, coroutine=True)
        tracking = self._waiting.set(None)
        try:
            plan = module.call("replay", *pack_records([event, attrs, resources or {}]), results, legacy, webhook)
            suspended = False
        except sl.StarlarkError as exc:
            plan = self._waiting.get()
            if plan is None:
                raise RuleError(f"could not evaluate flow: {exc}") from exc
            suspended = True
        finally:
            self._waiting.reset(tracking)
        actors, publications, completions = plan["actors"], plan["publications"], plan["completions"]
        actors = actor_requests(actors, default_attempts=2 if legacy else 1)
        if len(publications) + len(completions) > 1:
            raise RuleError("a flow can finish or publish only once")
        if (publications or completions) and set(actors) - results.keys():
            raise RuleError("a flow must await its actors before finishing or publishing")
        if not publications and not completions and not suspended:
            raise RuleError("a flow must complete, publish or wait for effects")
        return {
            **plan,
            "actors": actors,
            "suspended": suspended,
        }
