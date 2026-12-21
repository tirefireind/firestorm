"""Compile, interpret and execute pinned rule graphs. Graphs cannot create host access."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import starlark as sl

from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS, function_parts, new_starlark_module
from firestorm.plugins.protocol import Effect, EffectSignature, HostAccess, PluginRegistry
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.values import valid_key

DECLARATION_BRIDGE = """
def _describe_graph(rule):
    if rule.kind != "rule_graph":
        fail("expected a storm.rule graph")
    nodes = {}
    for name, node in rule.nodes.items():
        if node.kind == "compute":
            nodes[name] = {"kind": node.kind, "next": node.next, "handoffs": node.handoffs}
        elif node.kind == "select":
            nodes[name] = {"kind": node.kind, "argument": node.argument, "cases": node.cases}
        elif node.kind == "effect":
            nodes[name] = {"kind": node.kind, "effect": node.effect}
        else:
            fail("unknown graph node kind: " + node.kind)
    return dict(name = rule.name, entry = rule.entry, entries = rule.entries,
                decision = rule.decision, nodes = nodes, arity = len(rule.arguments))

def _check_provider(provider):
    if getattr(provider, "kind", None) == None:
        fail("expected a storm.provider")
    kinds = provider.kind if type(provider.kind) == "list" else [provider.kind]
    if not kinds or [kind for kind in kinds if kind not in ["dict", "struct", "list", "string", "int", "float", "bool"]]:
        fail("invalid provider kinds: %r" % kinds)
    if type(provider.nullable) != "bool" or (provider.record != None and
            (type(provider.record) != "function" or kinds != ["dict"])):
        fail("invalid record or nullable provider")
    return kinds

def _check_graph_shape(rule):
    if type(rule.name) != "string" or type(rule.entry) != "string" or type(rule.entries) != "list" or type(rule.decision) != "bool" or type(rule.nodes) != "dict":
        fail("expected a rule name, entry, entry list, boolean decision flag, and node dictionary")
    if [entry for entry in rule.entries if type(entry) != "string"] or [name for name in rule.nodes if type(name) != "string"]:
        fail("graph entries and node names must be strings")
    for name, node in rule.nodes.items():
        if node.kind == "compute" and (type(node.next) != "list" or type(node.handoffs) != "dict" or
                [child for child in node.next + node.handoffs.values() if type(child) != "string"] or
                [action for action in node.handoffs if type(action) != "string"]):
            fail("%s: invalid compute successors or handoffs" % name)
        if node.kind == "select" and (type(node.cases) != "dict" or
                [child for child in node.cases.values() if type(child) != "string"]):
            fail("%s: invalid selector cases" % name)
        if node.kind == "effect" and type(node.effect) != "string":
            fail("%s: an effect name must be a string" % name)

def _check_graph_providers(rule):
    if type(rule.arguments) != "list":
        fail("rule arguments must be a list of providers")
    inputs = [_check_provider(provider) for provider in rule.arguments]
    for name, node in rule.nodes.items():
        if node.kind == "compute":
            if type(node.run) != "function":
                fail("%s: a compute node requires a function" % name)
            _check_provider(node.returns)
            successors = {}
            for child in node.next:
                candidate = rule.nodes.get(child)
                if candidate == None or candidate.kind != "compute":
                    continue  # Invalid edges are reported by the topology walk.
                for other, run in successors.items():
                    if candidate.run == run:
                        fail("%s: %s and %s share a successor callable" % (name, other, child))
                successors[child] = candidate.run
        elif node.kind == "select":
            index = node.argument
            if type(index) == "int" and 0 <= index and index < len(inputs) and (
                    "string" not in inputs[index] or rule.arguments[index].record != None):
                fail("%s: a selector needs a string provider" % name)
"""

_BRIDGE = (
    DECLARATION_BRIDGE
    + """
# New constructors provide an isolated declaration. Old pins already own frozen data.
_isolated = getattr(_export, "graph_abi", None) == "isolated-declaration"
_rule = _export.snapshot() if _isolated else _export

def describe():
    return _describe_graph(_rule)

def check_current():
    if not _isolated:
        fail("expected a canonical storm.rule graph; raw graph exports are replay-only")
    _check_graph_shape(_rule)
    _check_graph_providers(_rule)

def argument_types():
    return [dict(kind = p.kind, nullable = p.nullable) for p in _rule.arguments]

def return_type(name):
    p = _rule.nodes[name].returns
    return dict(kind = p.kind, nullable = p.nullable)

def fields():
    if _rule.arguments and _rule.arguments[0].record != None:
        return dir(_rule.arguments[0].record({}))
    return None

def _validate(provider, value):
    kinds = provider.kind if type(provider.kind) == "list" else [provider.kind]
    if not (value == None and provider.nullable) and type(value) not in kinds:
        fail("expected %s provider, got %s" % (kinds, type(value)))
    return value

def compute(name, raw, record_paths):
    # Function decisions can also accept explicitly wrapped structs, like old pins did.
    for path in record_paths:
        parent = raw
        for key in path[:-1]:
            parent = parent[key]
        parent[path[-1]] = struct(**parent[path[-1]])
    args = []
    for provider, value in zip(_rule.arguments, raw):
        _validate(provider, value)
        args.append(provider.record(value) if provider.record != None else value)
    node = _rule.nodes[name]
    result = node.run(*args)
    if type(result) == "function":
        for successor in node.next:
            if _rule.nodes[successor].run == result:
                return {"next": successor}
        fail("undeclared graph transition from " + name)
    return {"value": _validate(node.returns, result)}
"""
)


@dataclass(frozen=True)
class Requirement:
    plugin: str
    signature: EffectSignature


@dataclass(frozen=True, order=True)
class Handoff:
    source: str
    action: str
    target: str
    effect: str


@dataclass(frozen=True)
class Reachability:
    """May-reach abstraction: all declared successors, without executing policy functions."""

    states: frozenset[str]
    edges: frozenset[tuple[str, str]]
    effects: Mapping[str, Requirement]
    handoffs: frozenset[Handoff] = frozenset()

    def check(self, ceiling: HostAccess) -> None:
        for effect, requirement in self.effects.items():
            try:
                requirement.signature.check_access(ceiling)
            except PermissionError as exc:
                raise PermissionError(f"{effect}: {exc}") from exc


class InvalidRuleSelector(ValueError):
    """A supplied argument did not match any case of a rule selector."""


class GraphDeclaration:
    """Topology and may-reach analysis without access to compute callables."""

    def __init__(self, spec: dict[str, Any], registry: PluginRegistry = PLUGINS) -> None:
        self.name, self.entry, self.entries = spec["name"], spec["entry"], tuple(spec["entries"])
        self.arity, self.decision = spec["arity"], spec["decision"]
        self._nodes = spec["nodes"]
        self._registry = registry
        if not self._nodes or len(self._nodes) > 64:
            raise ValueError(f"{self.name}: a graph needs between 1 and 64 nodes")
        if not self.entries or len(set(self.entries)) != len(self.entries) or self.entry not in self.entries:
            raise ValueError(f"{self.name}: invalid graph entries")
        self.analysis = self.reachable()
        if dead := self._nodes.keys() - self.analysis.states:
            raise ValueError(f"{self.name}: unreachable graph nodes: {', '.join(sorted(dead))}")

    def verify(self) -> Reachability:
        """Analyze a current declaration, regardless of whether it is bound to any host.

        The authoring constructor calls this for every graph in live and frozen sources.
        Propagate selector equalities to reject impossible branches without invoking policy
        bodies. Effect signatures are requirements, not a grant of access.
        """
        if not valid_key(self.name):
            raise ValueError("rule name must use 1 to 80 letters, digits, dots, underscores or hyphens")
        chosen: set[tuple[str, str]] = set()
        seen: set[tuple[str, tuple[tuple[int, str], ...]]] = set()

        def visit(name: str, facts: dict[int, str]) -> None:
            state = name, tuple(sorted(facts.items()))
            if state in seen:
                return
            if len(seen) >= 4096:
                raise ValueError(f"{self.name}: selector reachability exceeds 4096 abstract states")
            seen.add(state)
            node = self._nodes[name]
            if node["kind"] == "select":
                index = node["argument"]
                for case, child in node["cases"].items():
                    if index not in facts or facts[index] == case:
                        chosen.add((name, case))
                        visit(child, {**facts, index: case})
            elif node["kind"] == "compute":
                for child in node["next"] + list(node["handoffs"].values()):
                    visit(child, facts)

        for entry in self.entries:
            visit(entry, {})
        declared = {(name, case) for name in self._nodes for case in self.selector_cases(name)}
        if dead := declared - chosen:
            name, case = min(dead)
            raise ValueError(f"{self.name}: unreachable selector branch {name}[{case!r}]")
        return self.analysis

    def reachable(self, entry: str | None = None, *, cases: Mapping[int, Any] | None = None) -> Reachability:
        """Restrict a phase (or other selector) for a counterfactual without running any effects."""
        visited: set[str] = set()
        visiting: set[str] = set()
        edges: set[tuple[str, str]] = set()
        effects: dict[str, Requirement] = {}
        handoffs: set[Handoff] = set()

        def visit(name: str) -> None:
            if name in visiting:
                raise ValueError(f"{self.name}: cyclic graph at {name}")
            if name in visited:
                return
            if name not in self._nodes:
                raise ValueError(f"{self.name}: unknown graph node {name}")
            visiting.add(name)
            node = self._nodes[name]
            successors = []
            match node["kind"]:
                case "effect":
                    effect = node["effect"]
                    if effect not in self._registry.signatures:
                        raise ValueError(f"{self.name}: unknown plugin effect {effect}")
                    effects[effect] = Requirement(
                        self._registry.effect_plugins[effect], self._registry.signatures[effect]
                    )
                case "compute":
                    successors = node["next"] + list(node["handoffs"].values())
                case "select":
                    index = node["argument"]
                    if type(index) is not int or not 0 <= index < self.arity or not node["cases"]:
                        raise ValueError(f"{self.name}: invalid selector at {name}")
                    choices = node["cases"]
                    if any(type(key) is not str for key in choices):
                        raise ValueError(f"{self.name}: selector at {name} needs string cases")
                    if cases and index in cases:
                        selected = choices.get(cases[index])
                        successors = [selected] if selected is not None else []
                    else:
                        successors = list(choices.values())
            for child in successors:
                handoff = child in node.get("handoffs", {}).values()
                kind = self._nodes.get(child, {}).get("kind")
                if kind == "effect" and (not handoff or child in node["next"]):
                    raise ValueError(f"{self.name}: effect {child} requires an explicit host handoff")
                if handoff and kind != "effect":
                    raise ValueError(f"{self.name}: handoff {child} must name an effect node")
                if node["kind"] == "compute" and not handoff and kind not in (None, "compute"):
                    raise ValueError(f"{self.name}: a compute transition must name another compute node")
                edges.add((name, child))
                if handoff:
                    handoffs.update(
                        Handoff(name, action, child, self._nodes[child]["effect"])
                        for action, target in node["handoffs"].items()
                        if target == child
                    )
                visit(child)
            visiting.remove(name)
            visited.add(name)

        for root in (entry,) if entry is not None else self.entries:
            if root not in self.entries:
                raise ValueError(f"{self.name}: not a graph entry: {root}")
            if self._nodes.get(root, {}).get("kind") == "effect":
                raise ValueError(f"{self.name}: effect {root} cannot be a graph entry")
            visit(root)
        return Reachability(frozenset(visited), frozenset(edges), effects, frozenset(handoffs))

    def selector_cases(self, name: str) -> frozenset[str]:
        """Return the declared input domain at a node (empty for non-selectors)."""
        return frozenset(self._nodes[name].get("cases", {}))


class RuleGraph(GraphDeclaration):
    def __init__(self, ref: dict[str, str], loader: Any, registry: PluginRegistry = PLUGINS) -> None:
        label, name = function_parts(ref)
        module = new_starlark_module()
        source = f"load({json.dumps(label)}, _export = {json.dumps(name)})\n" + _BRIDGE
        sl.eval(module, sl.parse("rule_graph.star", source, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
        self._module = module.freeze()
        self._loader, self._label = loader, label
        self._helpers: dict[str, Any] = {}
        super().__init__(self._module.call("describe"), registry)

    def verify_current(self) -> Reachability:
        """Verify the exported snapshot before using the intrinsic authoring analysis."""
        self._module.call("check_current")
        return self.verify()

    @staticmethod
    def _provider_kinds(provider: dict[str, Any]) -> list[str]:
        kinds = provider["kind"]
        allowed = kinds if isinstance(kinds, list) else [kinds]
        return [*allowed, "NoneType"] if provider["nullable"] and "NoneType" not in allowed else allowed

    def check_inputs(self, *kinds: str) -> None:
        """Check the raw values supplied by a host, before any record constructor runs."""
        if self.arity != len(kinds):
            raise ValueError(f"the host supplies {len(kinds)}; graph declares {self.arity} arguments")
        for index, (kind, provider) in enumerate(zip(kinds, self._module.call("argument_types"), strict=True)):
            allowed = self._provider_kinds(provider)
            if kind not in allowed:
                raise ValueError(f"host supplies {kind} at argument {index}; provider accepts {allowed}")

    def invocation(
        self,
        entry: str,
        *,
        cases: Mapping[int, str] | None = None,
        required: tuple[str, str] | None = None,
        result_kinds: tuple[str, ...] | None = None,
    ) -> Reachability:
        """Analyze a host call. Every reachable compute node may settle, even with successors."""
        cases = cases or {}
        reach = self.reachable(entry, cases=cases)
        for name in sorted(reach.states):
            node = self._nodes[name]
            if node["kind"] == "select":
                index = node["argument"]
                if index not in cases:
                    raise ValueError(f"{name}: no fixed host selector value at argument {index}")
                if cases[index] not in node["cases"]:
                    raise ValueError(f"{name}: missing route for {cases[index]!r}")
            elif node["kind"] == "compute":
                if required is not None:
                    self.resolve_handoff(name, *required)
                if result_kinds is not None:
                    allowed = self._provider_kinds(self._module.call("return_type", name))
                    if not set(allowed).issubset(result_kinds):
                        raise ValueError(
                            f"{name}: return provider accepts {allowed}; host needs {' or '.join(result_kinds)}"
                        )
        return reach

    def evaluate(
        self, args: list[Any], record_paths: list[list[int | str]], *, start: str | None = None
    ) -> tuple[Any, list[str]]:
        if len(args) != self.arity:
            raise ValueError(f"{self.name}: expected {self.arity} arguments, got {len(args)}")
        name = start if start is not None else self.entry
        if name not in self.entries:
            raise ValueError(f"{self.name}: not a graph entry: {name}")
        path = []
        while True:
            path.append(name)
            node = self._nodes[name]
            if node["kind"] == "select":
                key = args[node["argument"]]
                if type(key) is not str or key not in node["cases"]:
                    raise InvalidRuleSelector(f"{self.name}: invalid selector {key!r} at {name}")
                name = node["cases"][key]
            elif node["kind"] == "compute":
                result = self._module.call("compute", name, args, record_paths)
                if "value" in result:
                    return result["value"], path
                name = result["next"]
            else:
                raise ValueError(f"{self.name}: {name} requires a host effect binding")

    def call_helper(self, symbol: str, *args: Any) -> Any:
        if symbol not in self._helpers:
            _, name = function_parts({"kind": "function", "label": self._label, "name": symbol})
            module = new_starlark_module()
            source = f"load({json.dumps(self._label)}, helper = {json.dumps(name)})\ninvoke = helper\n"
            sl.eval(
                module, sl.parse("rule_helper.star", source, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, self._loader
            )
            self._helpers[symbol] = module.freeze()
        return self._helpers[symbol].call("invoke", *args)

    def observation_fields(self) -> list[str] | None:
        return self._module.call("fields")

    def resolve_handoff(self, node: str, action: str, expected: str) -> Effect:
        """Resolve the evaluated node's handoff without checking access or invoking it."""
        target = self._nodes.get(node, {}).get("handoffs", {}).get(action)
        if self._nodes.get(target, {}).get("effect") != expected:
            raise ValueError(f"{self.name}: {node}.{action} does not bind the host's {expected} effect")
        return self._registry.effects[expected]


@dataclass(frozen=True)
class Invocation:
    entry: str
    # Alternatives are legitimate host results (not fallback values after refusal).
    # None means the host passes the value through without interpreting its kind.
    result_kind: str | tuple[str, ...] | None
    phase: str | None = None
    handoffs: Mapping[str, str] = field(default_factory=dict)
    required: tuple[str, str] | None = None

    def check(self, graph: RuleGraph) -> Reachability:
        try:
            reach = graph.invocation(
                self.entry,
                cases=None if self.phase is None else {0: self.phase},
                required=self.required,
                result_kinds=(self.result_kind,) if isinstance(self.result_kind, str) else self.result_kind,
            )
            for handoff in sorted(reach.handoffs):
                if self.handoffs.get(handoff.action) != handoff.effect:
                    raise ValueError(
                        f"{handoff.source}.{handoff.action} -> {handoff.effect} exceeds the host handoff ceiling"
                    )
        except ValueError as exc:
            raise ValueError(f"{self.phase or self.entry}: {exc}") from exc
        return reach


def check_invocations(graph: RuleGraph, calls: list[Invocation], *, host: str = "host") -> None:
    """One coverage rule for all hosts: caller entries, nodes, cases and named effects."""
    reaches = [(call, call.check(graph)) for call in calls]
    invoked = set().union(*(reach.handoffs for _, reach in reaches))
    if unused := graph.analysis.handoffs - invoked:
        handoff = min(unused)
        raise ValueError(f"{handoff.source}.{handoff.action} has no {host} invocation within the handoff ceiling")
    if not calls:
        return  # A dormant slot has no execution contract, but must be effect-free.
    if unused_entries := set(graph.entries) - {call.entry for call in calls}:
        raise ValueError(f"{min(unused_entries)}: no {host} invocation as an entry")
    states = set().union(*(reach.states for _, reach in reaches))
    if dead := graph.analysis.states - states:
        raise ValueError(f"{min(dead)}: no {host} invocation")
    for node in sorted(states):
        phases = {call.phase for call, reach in reaches if node in reach.states}
        if unused_cases := graph.selector_cases(node) - phases:
            raise ValueError(f"{node}: no {host} invocation for {min(unused_cases)!r}")
