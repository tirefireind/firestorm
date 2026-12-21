"""Trampolined Starlark state machines with AST abstract interpretation and hotspot DOT rendering.

States are ordinary Starlark functions (`def <state>(...):`). Transitions are tail-jumps that
return the next state function directly to the host trampoline (`return next_state`), and
settlements/exits are explicit `step.*` calls (`step.wait`, `step.dispatch`, `step.classical`,
`step.done`, `step.escalate`, `step.out_of_scope`, `step.terminal`, `step.reject`).

The static state graph, exit classifications, and completeness proofs are derived directly from
the Starlark AST by abstract interpretation — never hand-declared via `transition()` tables.
"""

from __future__ import annotations

import ast
import json
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, replace
from functools import cached_property
from hashlib import sha256
from importlib.resources import files
from typing import Any

import starlark

from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import (
    _PRELAYER_PRELUDE,
    DEFS,
    PRELUDE,
    STARLARK_DIALECT,
    STARLARK_GLOBALS,
    library_loader,
    new_module,
    reference_kind,
)

STATE_KINDS = ("wait", "active", "terminal", "escalated")
EXIT_KINDS = ("terminal", "escalated")
_SHAPES = {"wait": "ellipse", "active": "box", "terminal": "doublecircle", "escalated": "octagon"}
_STEP_EXITS = {
    "wait": "wait",
    "classical": "active",
    "dispatch": "active",
    "done": "terminal",
    "terminal": "terminal",
    "escalate": "escalated",
    "out_of_scope": "out_of_scope",
    "reject": "reject",
}

_HARNESS_TEMPLATE = """

_FIRESTORM_FNS = {__FN_MAP__}
_FIRESTORM_MACHINES = {__M_MAP__}

def _firestorm_fn_name(fn):
    for name, known in _FIRESTORM_FNS.items():
        if fn == known:
            return name
    fail("state transition returned a function declared outside this chart")

def firestorm_observation_fields(machine_name):
    args = _FIRESTORM_MACHINES[machine_name].args
    return dir(args[0]({})) if args else None

def firestorm_trampoline_run(machine_name, raw_args, start_state = None):
    spec = _FIRESTORM_MACHINES[machine_name]
    if len(spec.args) > 0:
        coerced = [spec.args[i](raw_args[i]) for i in range(len(spec.args))]
    else:
        coerced = [storm.wrap(x) for x in raw_args]
    cur = _FIRESTORM_FNS[start_state] if start_state != None else spec.entry
    path = []
    for _ in range(64):
        sname = _firestorm_fn_name(cur)
        path.append(sname)
        out = cur(*coerced)
        if type(out) == "function":
            cur = out
            continue
        if type(out) != "dict" or "_exit" not in out:
            fail("state %s must return a state function or step.*" % sname)
        res = dict(out)
        res["visited_state"] = sname
        res["state"] = sname if spec.decision or out["_exit"] != "escalated" else "director"
        res["path"] = path
        return res
    fail("trampoline exceeded 64 steps: " + " -> ".join(path))
"""


def _q(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n") + '"'


def _bfs(seeds: set[str], adj: dict[str, set[str]]) -> set[str]:
    seen, queue = set(seeds), deque(seeds)
    while queue:
        for nxt in adj.get(queue.popleft(), ()):
            if nxt not in seen:
                seen.add(nxt)
                queue.append(nxt)
    return seen


def _heat_color(h: dict[str, Any]) -> str:
    if (
        float(h.get("p90_s") or 0) >= 3600
        or float(h.get("total_dwell_s") or 0) >= 7200
        or int(h.get("bounces") or 0) >= 3
    ):
        return "#f8b4b4"
    if (
        float(h.get("p90_s") or 0) >= 600
        or float(h.get("total_dwell_s") or 0) >= 1200
        or int(h.get("bounces") or 0) >= 1
    ):
        return "#fde68a"
    return "#d1fae5"


@dataclass(frozen=True)
class _Outcome:
    kind: str  # "jump", "wait", "active", "terminal", "escalated", "out_of_scope", "reject", "none", "invalid"
    target: str = ""
    guard: str = ""
    events: tuple[str, ...] = ()
    detail: str = ""

    def under(self, guard: str, events: tuple[str, ...]) -> "_Outcome":
        merged_g = _join_guard(guard, self.guard)
        merged_ev = self.events or events
        return _Outcome(self.kind, self.target, merged_g, merged_ev, self.detail)


def _join_guard(prefix: str, cond: str) -> str:
    if not prefix:
        return cond
    if not cond or cond == prefix:
        return prefix
    return f"{prefix} and {cond}"


def _short_cond(expr: ast.expr) -> str:
    text = ast.unparse(expr)
    return text if len(text) <= 48 else text[:45] + "..."


def _extract_events(expr: ast.expr) -> tuple[str, ...]:
    if isinstance(expr, ast.Compare) and len(expr.ops) == 1 and len(expr.comparators) == 1:
        left, op, right = expr.left, expr.ops[0], expr.comparators[0]
        if isinstance(left, ast.Name) and left.id == "event":
            if isinstance(op, ast.Eq) and isinstance(right, ast.Constant) and isinstance(right.value, str):
                return (right.value,)
            if isinstance(op, ast.In) and isinstance(right, (ast.Tuple, ast.List)):
                vals = [el.value for el in right.elts if isinstance(el, ast.Constant) and isinstance(el.value, str)]
                if len(vals) == len(right.elts):
                    return tuple(vals)
    if isinstance(expr, ast.BoolOp) and isinstance(expr.op, ast.And):
        for val in expr.values:
            if found := _extract_events(val):
                return found
    return ()


def _non_none_var(expr: ast.expr) -> tuple[str, bool] | None:
    """Detect `x != None` or `x == None` for abstract None-narrowing of helper results."""
    if isinstance(expr, ast.Compare) and len(expr.ops) == 1 and len(expr.comparators) == 1:
        left, op, right = expr.left, expr.ops[0], expr.comparators[0]
        if isinstance(left, ast.Name) and isinstance(right, ast.Constant) and right.value is None:
            if isinstance(op, (ast.NotEq, ast.IsNot)):
                return left.id, True
            if isinstance(op, (ast.Eq, ast.Is)):
                return left.id, False
    if isinstance(expr, ast.Name):
        return expr.id, True
    if isinstance(expr, ast.UnaryOp) and isinstance(expr.op, ast.Not) and isinstance(expr.operand, ast.Name):
        return expr.operand.id, False
    return None


def _is_machine_call(expr: ast.expr) -> bool:
    return (
        isinstance(expr, ast.Call)
        and isinstance(expr.func, ast.Attribute)
        and isinstance(expr.func.value, ast.Name)
        and expr.func.value.id == "storm"
        and expr.func.attr == "machine"
    )


@dataclass(frozen=True)
class _MachineDecl:
    binding: str | None
    name: str
    entry: str
    entries: tuple[str, ...]
    arity: int
    decision: bool


def _parse_machine_decl(call: ast.Call, binding: str | None) -> _MachineDecl:
    kw = {k.arg: k.value for k in call.keywords if k.arg}
    name_node = kw.get("name") or (call.args[0] if call.args else None)
    if isinstance(name_node, ast.Constant) and isinstance(name_node.value, str):
        name = name_node.value
    elif binding:
        name = binding
    else:
        raise ValueError("storm.machine() requires a string name")
    entry_node = kw.get("entry") or (call.args[1] if len(call.args) > 1 else None)
    if not isinstance(entry_node, ast.Name):
        raise ValueError(f"storm.machine({name!r}) requires entry = <state_function>")
    entry = entry_node.id
    entries_node = kw.get("entries")
    if isinstance(entries_node, (ast.List, ast.Tuple)):
        if not all(isinstance(el, ast.Name) for el in entries_node.elts):
            raise ValueError(f"storm.machine({name!r}): entries must be state functions")
        entries = tuple(el.id for el in entries_node.elts if isinstance(el, ast.Name))
    else:
        entries = (entry,)
    args_node = kw.get("args")
    arity = len(args_node.elts) if isinstance(args_node, (ast.List, ast.Tuple)) else 0
    decision_node = kw.get("decision")
    decision = isinstance(decision_node, ast.Constant) and decision_node.value is True
    return _MachineDecl(binding=binding, name=name, entry=entry, entries=entries, arity=arity, decision=decision)


class _AbstractAnalyzer:
    """Abstract interpreter over Starlark AST functions to identify jumps, exits, and dead paths."""

    def __init__(self, functions: dict[str, ast.FunctionDef]) -> None:
        self.functions = functions
        self._memo: dict[str, tuple[list[_Outcome], bool, list[str]]] = {}
        self._active: set[str] = set()

    def analyze_fn(self, name: str) -> tuple[list[_Outcome], bool, list[str]]:
        if name in self._memo:
            return self._memo[name]
        if name in self._active:
            return ([_Outcome("invalid", detail=f"recursive call to {name!r}")], False, [])
        self._active.add(name)
        fn = self.functions[name]
        problems: list[str] = []
        outcomes, fallthrough = self._eval_block(fn.body, "", (), {}, problems, fn_name=name)
        self._active.remove(name)
        res = (outcomes, fallthrough, problems)
        self._memo[name] = res
        return res

    def _eval_expr(
        self,
        expr: ast.expr | None,
        guard: str,
        events: tuple[str, ...],
        env: dict[str, list[_Outcome]],
    ) -> list[_Outcome]:
        if expr is None or (isinstance(expr, ast.Constant) and expr.value is None):
            return [_Outcome("none", guard=guard, events=events)]
        if isinstance(expr, ast.Name):
            if expr.id in env:
                return [item.under(guard, events) for item in env[expr.id]]
            if expr.id in self.functions and not expr.id.startswith("_"):
                return [_Outcome("jump", target=expr.id, guard=guard, events=events)]
            return [_Outcome("invalid", guard=guard, detail=f"unknown state or value {expr.id!r}")]
        if isinstance(expr, ast.IfExp):
            cond = _short_cond(expr.test)
            pos_ev = events or _extract_events(expr.test)
            left = self._eval_expr(expr.body, _join_guard(guard, cond), pos_ev, env)
            right = self._eval_expr(expr.orelse, _join_guard(guard, f"not ({cond})"), events, env)
            return left + right
        if isinstance(expr, ast.Call):
            if (
                isinstance(expr.func, ast.Attribute)
                and isinstance(expr.func.value, ast.Name)
                and expr.func.value.id == "step"
                and expr.func.attr in _STEP_EXITS
            ):
                return [_Outcome(_STEP_EXITS[expr.func.attr], guard=guard, events=events)]
            if isinstance(expr.func, ast.Name) and expr.func.id in self.functions and expr.func.id.startswith("_"):
                sub_outcomes, sub_ft, _ = self.analyze_fn(expr.func.id)
                mapped = [item.under(guard, events) for item in sub_outcomes]
                if sub_ft:
                    mapped.append(_Outcome("none", guard=guard, events=events))
                return mapped
            if isinstance(expr.func, ast.Name) and expr.func.id == "fail":
                return [_Outcome("reject", guard=guard, events=events)]
        return [_Outcome("invalid", guard=guard, detail=f"unrecognized exit expression `{ast.unparse(expr)}`")]

    def _eval_block(
        self,
        stmts: list[ast.stmt],
        guard: str,
        events: tuple[str, ...],
        env: dict[str, list[_Outcome]],
        problems: list[str],
        *,
        fn_name: str,
    ) -> tuple[list[_Outcome], bool]:
        outcomes: list[_Outcome] = []
        live = True
        cur_env = {k: list(v) for k, v in env.items()}
        for idx, stmt in enumerate(stmts):
            if not live:
                problems.append(f"state {fn_name!r} has unreachable code at line {stmt.lineno}")
                break
            if (
                idx == 0
                and isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Constant)
                and isinstance(stmt.value.value, str)
            ):
                continue
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                # Only track helper-outcome bindings; ordinary data expressions stay ignored unless returned.
                if (
                    isinstance(stmt.value, ast.Call)
                    and isinstance(stmt.value.func, ast.Name)
                    and stmt.value.func.id in self.functions
                ):
                    cur_env[stmt.targets[0].id] = self._eval_expr(stmt.value, "", (), cur_env)
                else:
                    cur_env.pop(stmt.targets[0].id, None)
                continue
            if isinstance(stmt, ast.Return):
                outcomes.extend(self._eval_expr(stmt.value, guard, events, cur_env))
                live = False
                continue
            if (
                isinstance(stmt, ast.Expr)
                and isinstance(stmt.value, ast.Call)
                and isinstance(stmt.value.func, ast.Name)
                and stmt.value.func.id == "fail"
            ):
                outcomes.append(_Outcome("reject", guard=guard, events=events))
                live = False
                continue
            if isinstance(stmt, ast.If):
                cond = _short_cond(stmt.test)
                pos_ev = events or _extract_events(stmt.test)
                then_env = {k: list(v) for k, v in cur_env.items()}
                else_env = {k: list(v) for k, v in cur_env.items()}
                narrowed = _non_none_var(stmt.test)
                if narrowed and narrowed[0] in cur_env:
                    var, non_none_in_then = narrowed
                    vals = cur_env[var]
                    non_none = [v for v in vals if v.kind != "none"]
                    only_none = [v for v in vals if v.kind == "none"]
                    if non_none_in_then:
                        then_env[var], else_env[var] = non_none, only_none
                        then_possible, else_possible = bool(non_none), bool(only_none)
                    else:
                        then_env[var], else_env[var] = only_none, non_none
                        then_possible, else_possible = bool(only_none), bool(non_none)
                else:
                    then_possible = else_possible = True

                if then_possible:
                    t_out, t_ft = self._eval_block(
                        stmt.body, _join_guard(guard, cond), pos_ev, then_env, problems, fn_name=fn_name
                    )
                    outcomes.extend(t_out)
                else:
                    t_ft = False

                if else_possible:
                    if stmt.orelse:
                        e_out, e_ft = self._eval_block(
                            stmt.orelse,
                            _join_guard(guard, f"not ({cond})"),
                            events,
                            else_env,
                            problems,
                            fn_name=fn_name,
                        )
                        outcomes.extend(e_out)
                    else:
                        e_ft = True
                else:
                    e_ft = False

                live = t_ft or e_ft
                cur_env = else_env if (not t_ft and e_ft) else (then_env if (t_ft and not e_ft) else cur_env)
                continue
            if isinstance(stmt, ast.For):
                f_out, _ = self._eval_block(stmt.body, guard, events, cur_env, problems, fn_name=fn_name)
                outcomes.extend(f_out)
                continue
        return outcomes, live


@dataclass(frozen=True)
class DecisionTrace:
    chart: str
    digest: str
    definition: str
    path: tuple[str, ...]
    exit: str
    action: str
    observation_json: str | None = None


    def with_evidence(self, **evidence: Any) -> DecisionTrace:
        if self.observation_json is None:
            return self
        observation = json.loads(self.observation_json)
        observation.update(evidence)
        return replace(self, observation_json=json.dumps(observation, separators=(",", ":"), allow_nan=False))


def validate_turn_result(result: dict[str, Any]) -> None:
    """The shared live/shadow contract for review and mend decision slots.

    A generic machine exit (for example step.reject) is not a valid suppression.
    Do not default missing fields to false or coerce non-boolean dispatch values.
    """
    for key, kind in (("turn", str), ("reason", str), ("dispatch", bool)):
        if key not in result or type(result[key]) is not kind:
            raise ValueError(f"invalid turn decision result: {key} must be {kind.__name__}")


class _DecisionResult(dict[str, Any]):
    """Keep replay inputs beside a result, without changing its public Starlark fields."""

    observation_json: str


class StateChart:
    """A trampolined Starlark state machine whose graph is derived by AST abstract interpretation."""

    def __init__(self, resource: str) -> None:
        self.resource = resource
        self.name: str | None = None
        self.initial: str | None = None
        self.entries: tuple[str, ...] = ()
        self.arity: int = 0
        self.decision: bool = False
        self.definition: str = ""
        self.digest: str = ""
        self.states: set[str] = set()
        self.state_kinds: dict[str, str] = {}
        self.edges: dict[tuple[str, str], str] = {}
        self.transitions: dict[tuple[str, str], str] = {}
        self.guards: dict[tuple[str, str], str] = {}
        self._problems: list[str] = []
        self._direct_settle: set[str] = set()
        self._frozen: Any = None
        self._graph: RuleGraph | None = None

    @classmethod
    def from_source(
        cls,
        source: str,
        chart_name: str | None = None,
        *,
        filename: str = "<chart>",
        modules: Mapping[str, str] | None = None,
        prelude: str | None = PRELUDE,
        chart_prelude: str | None = None,
        historical: bool = False,
    ) -> StateChart:
        charts = _decode_charts(
            source,
            filename=filename,
            chart_name=chart_name,
            modules=modules,
            prelude=prelude,
            chart_prelude=chart_prelude,
            historical=historical,
        )
        return cls._select_chart(charts, filename, chart_name)

    @staticmethod
    def _select_chart(charts: dict[str, StateChart], filename: str, chart_name: str | None) -> StateChart:
        if chart_name is None:
            if len(charts) != 1:
                raise ValueError(f"{filename} declares {len(charts)} machines; specify chart_name")
            return next(iter(charts.values()))
        if chart_name not in charts:
            raise ValueError(f"{filename} declares no machine {chart_name!r}")
        return charts[chart_name]

    @classmethod
    def from_graph(
        cls,
        graph: RuleGraph,
        symbol: str,
        filename: str,
        sources: Mapping[str, str],
        *,
        prelude: str | None,
        chart_prelude: str | None,
    ) -> StateChart:
        """Expose a native decision graph through the existing decision receipt API."""
        source = sources[filename]
        imports: dict[str, str] = {}
        _dependencies(ast.parse(source, filename=filename), sources, imports)
        return cls._graph_decision(
            graph, symbol, filename, _definition(source, filename, imports, prelude, chart_prelude)
        )

    @classmethod
    def _graph_decision(cls, graph: RuleGraph, symbol: str, filename: str, definition: str) -> StateChart:
        if not graph.decision:
            raise ValueError(f"{filename}: {symbol} must be a decision graph")
        item = cls(filename)
        # The trace names the export that from_definition can load, not its display name.
        item.name, item.initial, item.entries = symbol, graph.entry, graph.entries
        item.arity, item.decision = graph.arity, graph.decision
        item.definition = definition
        item.digest = sha256(definition.encode()).hexdigest()
        item._graph = graph
        item.states = set(graph.analysis.states)
        item.edges = dict.fromkeys(graph.analysis.edges, "declared transition")
        return item

    @classmethod
    def from_definition(cls, definition: str, chart_name: str, *, expected_digest: str | None = None) -> StateChart:
        """Decode a receipt's embedded sources, retaining the original definition and digest."""
        if expected_digest is not None and sha256(definition.encode()).hexdigest() != expected_digest:
            raise ValueError("chart definition digest does not match trace")
        saved = json.loads(definition)
        filename = saved["filename"]
        charts = _decode_charts(
            saved["source"],
            filename=filename,
            chart_name=chart_name,
            modules=saved["modules"],
            prelude=saved["prelude"],
            chart_prelude=saved.get("chart_prelude"),
            saved_definition=definition,
        )
        return cls._select_chart(charts, filename, chart_name)

    @classmethod
    def from_defs(cls, filename: str, chart_name: str | None = None) -> StateChart:
        path = DEFS.joinpath(filename)
        if not path.is_file():
            raise ValueError(f"no machine definition {filename!r} in {DEFS}")
        return cls.from_source(path.read_text(), chart_name=chart_name, filename=f"defs/{filename}")

    def load(self) -> None:
        source = files("firestorm_starlark").joinpath(self.resource).read_text()
        loaded = next(iter(_decode_charts(source, filename=self.resource, single=True).values()))
        self.__dict__.update(loaded.__dict__)
        if self.verify_completeness():
            raise ValueError(f"invalid state machine {self.resource}: {'; '.join(self.verify_completeness())}")

    @property
    def rule_graph(self) -> RuleGraph | None:
        """The pinned graph's topology and handoff contracts, absent for historical machines."""
        return self._graph

    def can_transition(self, current: str, target: str) -> bool:
        return (current, target) in self.edges

    @cached_property
    def observation_fields(self) -> frozenset[str] | None:
        """Fields accepted by the pinned facts record, or None for an untyped chart."""
        fields = (
            self._graph.observation_fields() if self._graph is not None
            else self.call("firestorm_observation_fields", self.name)
        )
        return frozenset(fields) if fields is not None else None

    def decide(
        self,
        *args: dict[str, Any],
        start: str | None = None,
    ) -> dict[str, Any]:
        """Run the Starlark trampoline from `start` (or `self.initial`) until a `step.*` exit settles."""
        if self._frozen is None and self._graph is None:
            raise ValueError(f"machine {self.name or self.resource!r} is not loaded")
        raw_args = list(args)
        if self.arity > len(raw_args):
            raw_args.extend({} for _ in range(self.arity - len(raw_args)))
        observation = self._observation(raw_args, start)
        if self._graph is not None:
            result, path = self._graph.evaluate(raw_args, [], start=start)
            if not isinstance(result, dict) or result.get("_exit") not in _STEP_EXITS.values():
                raise ValueError(f"rule {self.name!r} must settle with step.*")
            result.update(visited_state=path[-1], state=path[-1], path=path)
        else:
            result = self._frozen.call("firestorm_trampoline_run", self.name, raw_args, start)
        if not isinstance(result, dict) or result.get("state") not in self.states | {"out_of_scope"}:
            raise ValueError(f"machine {self.name!r} settled in undeclared state {result!r}")
        observation["outcome"] = result
        captured = _DecisionResult(result)
        # Starlark can observe mapping iteration order (including nested mappings).
        # Canonical key sorting would change the inputs relative to the live evaluation.
        captured.observation_json = json.dumps(observation, separators=(",", ":"), allow_nan=False)
        return captured

    @staticmethod
    def _observation(raw_args: list[Any], start: str | None) -> dict[str, Any]:
        # Snapshot before evaluation: callers may reuse or mutate their observations afterwards.
        # Current turn charts take (facts, effective policy/prior_state); preserve every argument
        # and the explicit entry point, including for machines with another arity.
        return json.loads(json.dumps(
            {
                "version": 2,
                "facts": raw_args[0] if raw_args else {},
                "prior_state": raw_args[1] if len(raw_args) > 1 else {},
                "additional_args": raw_args[2:],
                "arity": len(raw_args),
                "start": start,
            },
            allow_nan=False,
        ))
    def trace_attempt(
        self, *args: dict[str, Any], start: str | None = None, disposition: str, **evidence: Any,
    ) -> DecisionTrace:
        """Capture a turn that did not produce a chart result, without inventing one."""
        observation = self._observation(list(args), start)
        observation.update(evidence, outcome={"host_disposition": disposition})
        return DecisionTrace(
            self.name or self.resource, self.digest, self.definition, (), "host", disposition,
            json.dumps(observation, separators=(",", ":"), allow_nan=False),
        )

    def call(self, symbol: str, *args: Any) -> Any:
        """Invoke a pure helper using the same pinned definition as the decision."""
        if self._graph is not None:
            return self._graph.call_helper(symbol, *args)
        if self._frozen is None:
            raise ValueError(f"machine {self.name or self.resource!r} is not loaded")
        return self._frozen.call(symbol, *args)

    def trace(self, result: dict[str, Any], **evidence: Any) -> DecisionTrace:
        trace = DecisionTrace(
            self.name or self.resource,
            self.digest,
            self.definition,
            tuple(result["path"]),
            result["_exit"],
            result.get("action", ""),
            getattr(result, "observation_json", None),
        )
        return trace.with_evidence(**evidence) if evidence else trace

    def verify_completeness(self) -> list[str]:
        problems = list(self._problems)
        if self._graph is not None:
            return problems  # RuleGraph has already validated the DAG.
        if not self.name:
            problems.append("machine has no name")
        if not self.states:
            problems.append("machine declares no states")
            return problems
        out: dict[str, set[str]] = {s: set() for s in self.states}
        rev: dict[str, set[str]] = {s: set() for s in self.states}
        for src, dst in self.edges:
            if src in self.states and dst in self.states:
                out[src].add(dst)
                rev[dst].add(src)
        seeds = set(self.entries) if self.entries else ({self.initial} if self.initial else set())
        for seed in sorted(seeds):
            if seed not in self.states:
                problems.append(f"initial state {seed!r} is not a declared state")
        valid_seeds = seeds & self.states
        if valid_seeds:
            for state in sorted(self.states - _bfs(valid_seeds, out)):
                problems.append(f"state {state!r} is unreachable from initial state {self.initial!r}")
        # Every state must be able to settle on the trampoline (no pure jump cycle without step.*).
        can_settle = _bfs(self._direct_settle & self.states, rev)
        for state in sorted(self.states - can_settle):
            problems.append(f"state {state!r} cannot settle on the trampoline (infinite jump cycle)")
        if self.decision:
            return problems
        # Every non-exit state in a persistent machine must be able to reach a terminal or escalated state.
        exits = {s for s in self.states if self.state_kinds.get(s) in EXIT_KINDS}
        can_exit = _bfs(exits, rev)
        for state in sorted(self.states - exits):
            if not out[state]:
                problems.append(f"non-terminal state {state!r} has no outgoing transitions")
            elif state not in can_exit:
                problems.append(f"non-terminal state {state!r} cannot reach any terminal or escalated state")
        return problems

    def dot(self, *, hotspots: dict[str, dict[str, Any]] | None = None, occupied: dict[str, int] | None = None) -> str:
        hotspots, occupied = hotspots or {}, occupied or {}
        lines = [
            f"digraph {_q(self.name or self.resource)} {{",
            "  rankdir=TB;",
            '  node [fontname="Helvetica", fontsize=11];',
            '  edge [fontname="Helvetica", fontsize=9];',
        ]
        for s in sorted(self.states):
            parts = [s] + ([f"occupied={occupied[s]}"] if s in occupied else [])
            if s in hotspots:
                h = hotspots[s]
                m = [
                    f"{k}={h[f]}{u}"
                    for k, f, u in (
                        ("visits", "visits", ""),
                        ("p90", "p90_s", "s"),
                        ("bounces", "bounces", ""),
                        ("dwell", "total_dwell_s", "s"),
                    )
                    if f in h
                ]
                if m:
                    parts.append(" ".join(m))
            attrs = [f"label={_q(chr(10).join(parts))}", f"shape={_SHAPES[self.state_kinds.get(s, 'wait')]}"]
            if s in hotspots:
                attrs.append(f"style=filled, fillcolor={_q(_heat_color(hotspots[s]))}")
            lines.append(f"  {_q(s)} [{', '.join(attrs)}];")
        for (src, dst), guard in sorted(self.edges.items()):
            lines.append(f"  {_q(src)} -> {_q(dst)} [label={_q(f'[{guard}]' if guard else '')}];")
        return "\n".join(lines) + "\n}\n"


def _compile_starlark(
    source: str,
    filename: str,
    fn_names: list[str],
    machine_decls: list[_MachineDecl],
    *,
    modules: dict[str, str],
    prelude: str | None,
    chart_prelude: str | None,
) -> Any:
    fn_map = ", ".join(f"{name!r}: {name}" for name in fn_names)
    m_entries = []
    for idx, decl in enumerate(machine_decls):
        ref = decl.binding or f"_firestorm_m_{idx}"
        m_entries.append(f"{decl.name!r}: {ref}")
    harness = _HARNESS_TEMPLATE.replace("__FN_MAP__", fn_map).replace("__M_MAP__", ", ".join(m_entries))

    mod = new_module(lambda _flowsets: None, prelude, chart_prelude)
    loader = library_loader(modules, prelude=prelude, chart_prelude=chart_prelude)
    starlark.eval(mod, starlark.parse(filename, source + harness, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
    return mod.freeze()


def _dependencies(tree: ast.Module, modules: Mapping[str, str], found: dict[str, str]) -> None:
    for stmt in tree.body:
        if (
            isinstance(stmt, ast.Expr)
            and isinstance(stmt.value, ast.Call)
            and isinstance(stmt.value.func, ast.Name)
            and stmt.value.func.id == "load"
            and stmt.value.args
            and isinstance(stmt.value.args[0], ast.Constant)
        ):
            label = stmt.value.args[0].value
            if label in modules and label not in found:
                text = found[label] = modules[label]
                _dependencies(ast.parse(text, filename=label), modules, found)


def _definition(
    source: str, filename: str, imports: dict[str, str], prelude: str | None, chart_prelude: str | None
) -> str:
    return json.dumps(
        {
            "source": source,
            "filename": filename,
            "modules": imports,
            "prelude": prelude,
            **({"chart_prelude": chart_prelude} if chart_prelude is not None else {}),
        },
        sort_keys=True,
        separators=(",", ":"),
    )


def _decode_charts(
    source: str,
    *,
    filename: str = "<chart>",
    single: bool = False,
    chart_name: str | None = None,
    modules: Mapping[str, str] | None = None,
    prelude: str | None = PRELUDE,
    chart_prelude: str | None = None,
    historical: bool = False,
    saved_definition: str | None = None,
) -> dict[str, StateChart]:
    """Decode using only supplied sources and the selected DSL, not Stormfile admission."""
    tree = ast.parse(source, filename=filename)
    # Direct legacy chart tooling (including the archived mend execution chart)
    # uses the archived DSL. Receipt replay never substitutes its embedded bytes.
    if saved_definition is None and prelude == PRELUDE and any(
        isinstance(stmt, (ast.Assign, ast.Expr)) and _is_machine_call(stmt.value) for stmt in tree.body
    ):
        prelude = _PRELAYER_PRELUDE
    imports: dict[str, str] = {}
    _dependencies(tree, modules or {}, imports)
    definition = saved_definition
    if definition is None:
        definition = _definition(source, filename, imports, prelude, chart_prelude)
    loader = library_loader({**imports, filename: source}, prelude=prelude, chart_prelude=chart_prelude)

    def graph_export(symbol: str) -> RuleGraph:
        return RuleGraph({"kind": "graph_ref", "label": filename, "name": symbol}, loader)

    unresolved = None
    if saved_definition is not None and chart_name is not None:
        # Native pins resolve the Starlark export, not the legacy machine AST.
        # A sibling machine that uses valid Starlark outside the old AST subset
        # must not prevent replay of a graph that already produced a receipt.
        try:
            kind = reference_kind(filename, chart_name, loader)
        except starlark.StarlarkError as exc:
            unresolved = exc
        else:
            if kind == "graph_ref":
                graph = graph_export(chart_name)
                return {chart_name: StateChart._graph_decision(graph, chart_name, filename, definition)}

    functions: dict[str, ast.FunctionDef] = {}
    decls: list[_MachineDecl] = []
    assignments: dict[str, None] = {}
    rewritten_lines = source.splitlines()
    auto_idx = 0

    for stmt in tree.body:
        if isinstance(stmt, ast.FunctionDef):
            if stmt.name in functions:
                raise ValueError(f"duplicate state or helper function {stmt.name!r} in {filename}")
            functions[stmt.name] = stmt
        elif (
            isinstance(stmt, ast.Assign)
            and len(stmt.targets) == 1
            and isinstance(stmt.targets[0], ast.Name)
            and _is_machine_call(stmt.value)
        ):
            decls.append(_parse_machine_decl(stmt.value, stmt.targets[0].id))
        elif chart_name is None and isinstance(stmt, ast.Assign):
            for target in stmt.targets:
                for node in ast.walk(target):
                    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Store) and not node.id.startswith("_"):
                        assignments[node.id] = None
        elif isinstance(stmt, ast.Expr) and _is_machine_call(stmt.value):
            binding = f"_firestorm_m_{auto_idx}"
            auto_idx += 1
            decls.append(_parse_machine_decl(stmt.value, binding))
            line_idx = stmt.lineno - 1
            rewritten_lines[line_idx] = f"{binding} = {rewritten_lines[line_idx].lstrip()}"

    if unresolved is not None and not any(decl.name == chart_name for decl in decls):
        raise unresolved
    charts: dict[str, StateChart] = {}
    candidates = [chart_name] if chart_name is not None else assignments
    if candidates and not historical and saved_definition is None:
        for symbol in candidates:
            try:
                kind = reference_kind(filename, symbol, loader)
            except starlark.StarlarkError:
                # A historical machine is identified by the declaration's name, which need not be exported.
                if chart_name is not None and any(decl.name == symbol for decl in decls):
                    continue
                raise
            if kind != "graph_ref":
                continue
            graph = graph_export(symbol)
            if not graph.decision:
                continue
            charts[symbol] = StateChart._graph_decision(graph, symbol, filename, definition)
        if chart_name in charts:
            return charts

    count = len(decls) + len(charts)
    if not count or (single and count != 1):
        raise ValueError(
            "expected exactly one storm.machine() declaration"
            if single
            else f"no storm.machine() declared in {filename}"
        )
    if not decls:
        return charts

    compiled = _compile_starlark(
        "\n".join(rewritten_lines),
        filename,
        sorted(functions),
        decls,
        modules=imports,
        prelude=prelude,
        chart_prelude=chart_prelude,
    )
    analyzer = _AbstractAnalyzer(functions)
    public_fns = {name for name in functions if not name.startswith("_")}

    for decl in decls:
        if decl.name in charts:
            raise ValueError(f"duplicate storm.machine name {decl.name!r}")
        item = StateChart(filename)
        item.name = decl.name
        item.initial = decl.entry
        item.entries = decl.entries
        item.arity = decl.arity
        item.decision = decl.decision
        item.definition = definition
        item.digest = sha256(definition.encode()).hexdigest()
        item._frozen = compiled

        # BFS reachable states from declared entries, plus include public functions in single-machine modules
        # so orphan state functions are caught by verify_completeness()!
        work = deque(fn for fn in decl.entries if fn in functions)
        for bad in decl.entries:
            if bad not in functions:
                item._problems.append(f"initial state {bad!r} is not a defined function")

        candidates = set(public_fns) if len(decls) == 1 else set()
        seen_fns: set[str] = set()
        while work or candidates - seen_fns:
            fn_name = work.popleft() if work else next(iter(candidates - seen_fns))
            if fn_name in seen_fns:
                continue
            seen_fns.add(fn_name)
            item.states.add(fn_name)
            outcomes, fallthrough, fn_problems = analyzer.analyze_fn(fn_name)
            item._problems.extend(fn_problems)
            if fallthrough or any(o.kind == "none" for o in outcomes):
                item._problems.append(f"state {fn_name!r} can finish without returning a state function or step.*")
            for o in outcomes:
                if o.kind == "invalid":
                    item._problems.append(f"state {fn_name!r}: {o.detail}")

            exit_kinds = {
                o.kind
                for o in outcomes
                if o.kind in {"wait", "active", "terminal", "escalated", "out_of_scope", "reject"}
            }
            if exit_kinds:
                item._direct_settle.add(fn_name)

            # Classify state kind from its non-escalated primary role, or escalated if dedicated director sink.
            if fn_name == "director" or exit_kinds == {"escalated"}:
                item.state_kinds[fn_name] = "escalated"
            elif "terminal" in exit_kinds:
                item.state_kinds[fn_name] = "terminal"
            elif "active" in exit_kinds:
                item.state_kinds[fn_name] = "active"
            else:
                item.state_kinds[fn_name] = "wait"

            edge_guards: dict[str, list[str]] = {}
            for o in outcomes:
                if o.kind == "jump":
                    if o.target not in functions:
                        item._problems.append(f"state {fn_name!r} jumps to undefined state {o.target!r}")
                        continue
                    edge_guards.setdefault(o.target, []).append(o.guard)
                    if o.events:
                        for ev in o.events:
                            item.transitions[(fn_name, ev)] = o.target
                            item.guards[(fn_name, ev)] = o.guard
                    else:
                        item.transitions[(fn_name, o.target)] = o.target
                        item.guards[(fn_name, o.target)] = o.guard
                    if o.target not in seen_fns:
                        work.append(o.target)
                elif o.kind == "escalated" and fn_name != "director" and not item.decision:
                    item.states.add("director")
                    item.state_kinds.setdefault("director", "escalated")
                    item._direct_settle.add("director")
                    edge_guards.setdefault("director", []).append(o.guard)
                    item.transitions[(fn_name, "director")] = "director"
                    item.guards[(fn_name, "director")] = o.guard
                    if "director" in functions and "director" not in seen_fns:
                        work.append("director")

            for dst, gs in edge_guards.items():
                clean_gs = [g for g in dict.fromkeys(gs) if g]
                joined = " or ".join(clean_gs)
                item.edges[(fn_name, dst)] = joined[:69] + "..." if len(joined) > 72 else joined

        charts[decl.name] = item
    return charts
