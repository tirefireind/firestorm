"""Evaluate native RuleGraphs using only the modules in their bundle pin."""

from __future__ import annotations

import re
from typing import Any

import starlark as sl

from firestorm.bundles.manifest import Bundle, bundle_loader
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import function_parts

_KEY = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}")


class RuleError(ValueError):
    """A pinned rule reached an invalid program or effect contract."""


def record(**fields: Any) -> dict[str, Any]:
    """Pass a Starlark record across the Python boundary without converting its maps to records."""
    return {"kind": "starlark_struct", "fields": fields}


def pack_records(values: list[Any]) -> tuple[list[Any], list[list[str | int]]]:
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
        raise RuleError(f"{effect} requires a duration between {minimum} seconds and 30 days")
    return value


def _actor_request(key: str, request: dict[str, Any], *, default_attempts: int) -> dict[str, Any]:
    actor, inputs = request["actor"], request["inputs"]
    if not isinstance(actor, dict) or actor.get("kind") != "actor_bundle" or not isinstance(inputs, dict):
        raise RuleError(f"actor future {key} requires an actor bundle and a map of input values")
    retry = request["retry"]
    if retry is None:
        retry = {"attempts": default_attempts}
    if not isinstance(retry, dict) or retry.keys() - {"attempts", "initial", "cap"}:
        raise RuleError(f"actor future {key} retry accepts attempts, initial and cap")
    attempts = retry.get("attempts", 1)
    if type(attempts) is not int or not 1 <= attempts <= 32:
        raise RuleError(f"actor future {key} retry attempts must be between 1 and 32")
    initial = _duration(retry.get("initial", 0), f"actor future {key} retry initial")
    cap = _duration(retry.get("cap", initial), f"actor future {key} retry cap")
    if cap < initial:
        raise RuleError(f"actor future {key} retry cap must cover the initial delay")
    return {
        "actor": actor,
        "inputs": inputs,
        "deadline": _duration(request["deadline"], f"actor future {key} deadline", minimum=1),
        "retry": {"attempts": attempts, "initial": initial, "cap": cap},
    }


def actor_requests(actors: dict[str, Any], *, default_attempts: int = 1) -> dict[str, Any]:
    """Normalize future requests identically for graph offers and coroutine replay."""
    if len(actors) > 32 or any(not isinstance(key, str) or not _KEY.fullmatch(key) for key in actors):
        raise RuleError("a rule can declare at most 32 actor futures with bounded keys")
    return {key: _actor_request(key, request, default_attempts=default_attempts) for key, request in actors.items()}


def is_graph(ref: Any) -> bool:
    return isinstance(ref, dict) and ref.get("kind") == "graph_ref"


class RuleRuntime:
    """A native evaluator; a broken graph is never retried as an older ABI."""

    def __init__(self, bundle: Bundle) -> None:
        self._bundle = bundle
        self._graphs: dict[tuple[str, str], RuleGraph] = {}

    def graph(self, ref: dict[str, str]) -> RuleGraph:
        if not is_graph(ref):
            raise RuleError("native execution requires a graph_ref")
        parts = function_parts(ref)
        if parts not in self._graphs:
            if parts[0] not in self._bundle.manifest["modules"]:
                raise RuleError(f"rule must come from a bundled module: {parts[0]}")
            self._graphs[parts] = RuleGraph(ref, bundle_loader(self._bundle))
        return self._graphs[parts]

    def evaluate(self, ref: dict[str, str], *args: Any) -> tuple[Any, list[str]]:
        """Evaluate host records. JSON event sources pass maps directly to the bound graph."""
        try:
            return self.graph(ref).evaluate(*pack_records(list(args)))
        except (sl.StarlarkError, ValueError) as exc:
            raise RuleError(f"could not evaluate bundled graph: {exc}") from exc

    def call(self, ref: dict[str, str], *args: Any) -> Any:
        return self.evaluate(ref, *args)[0]
