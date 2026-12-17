"""Render applied targets, reference edges and effects in executable flow entrypoints."""

from __future__ import annotations

import ast
from itertools import pairwise
from typing import Any

from firestorm.bundles.binding import adapter, applied_chart, is_template
from firestorm.bundles.stormfile import function_parts
from firestorm.watch.config import DEFAULT_MERGE_MODE

_OUTCOMES = {"done", "escalate", "refuse", "close"}


def _detail(call: ast.Call, method: str) -> str:
    """What a step is about: its actor, the condition it waits on, or the ref it calls."""
    actor = next((kw.value for kw in call.keywords if kw.arg == "actor"), None)
    if isinstance(actor, ast.Attribute):
        return actor.attr
    if method == "first":
        return ", ".join(
            arg.func.attr for arg in call.args if isinstance(arg, ast.Call) and isinstance(arg.func, ast.Attribute)
        )
    if call.args:
        first = call.args[0]
        if isinstance(first, ast.Call) and isinstance(first.func, ast.Attribute):
            return first.func.attr
        if isinstance(first, ast.Attribute) and isinstance(first.value, ast.Attribute) and first.value.attr == "attr":
            return first.attr
    return ""


def _steps(function: ast.FunctionDef) -> list[str]:
    """The steps an implementation takes, in source order, without its nested tool functions; a
    repeated step is placed where it last appears, so a loop reads in the order it ends."""
    found: list[str] = []

    def visit(tree: ast.AST) -> None:
        if isinstance(tree, (ast.FunctionDef, ast.Lambda)) and tree is not function:
            return
        if isinstance(tree, ast.Call) and isinstance(tree.func, ast.Attribute):
            method, base = tree.func.attr, tree.func.value
            through_actions = isinstance(base, ast.Attribute) and base.attr == "actions"
            on_item = (
                isinstance(base, ast.Attribute) and base.attr == "item" and method == "post"
            )
            if (through_actions and method not in _OUTCOMES) or on_item:
                for argument in [*tree.args, *(kw.value for kw in tree.keywords)]:
                    visit(argument)  # a step's arguments are evaluated before it
                detail = _detail(tree, method)
                found.append(f"{method}({detail})" if detail else method)
                return
        for child in ast.iter_child_nodes(tree):
            visit(child)

    for stmt in function.body:
        visit(stmt)
    ordered: list[str] = []
    for step in reversed(found):
        if step not in ordered:
            ordered.append(step)
    return ordered[::-1]


def effect_calls(bundle: Any) -> dict[str, list[str]]:
    """Find effect call sites in each target's executable entrypoint."""
    sites: dict[str, list[str]] = {}
    targets, _ = _flowset(bundle)
    for name, target in targets.items():
        entry = target["attr"].get("workflow") or (target.get("implementation") if not adapter(target) else None)
        if not entry:
            continue
        label, function = function_parts(entry, legacy=True)
        layer = bundle.manifest["modules"].get(label)
        if layer:
            tree = ast.parse(bundle.layers[layer], filename=label)
            for stmt in tree.body:
                if isinstance(stmt, ast.FunctionDef) and stmt.name == function:
                    sites[name] = _steps(stmt)
                    break
    return sites


def chart_summary(chart: Any) -> str:
    """One-line truthful summary of a StateChart's states, initial, exits and transitions."""
    exits = sorted(s for s, k in getattr(chart, "state_kinds", {}).items() if k in ("terminal", "escalated"))
    init = f", initial={chart.initial}" if getattr(chart, "initial", None) else ""
    tail = f", exits={','.join(exits)}" if exits else ""
    edge_count = len(getattr(chart, "edges", None) or chart.transitions)
    return f"{chart.name}: {len(chart.states)} states, {edge_count} transitions{init}{tail}"


def _every(seconds: int) -> str:
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _model(actor: dict[str, Any]) -> str:
    return f"{actor['name']} ({actor['model']['provider']}/{actor['model']['model']})"


def _refs(target: dict[str, Any]) -> list[tuple[str, str]]:
    return [
        (name, value["ref"])
        for name, value in target["attr"].items()
        if isinstance(value, dict) and set(value) == {"ref"}
    ]


def _summary(target: dict[str, Any]) -> str:
    attr = target["attr"]
    if adapter(target) == "mend":
        merge = {"auto": "merges itself", "review-watch": "delegates protected landing to the review watch"}
        return ", ".join(
            [f"{attr['slots']} slots"]
            + ([f"at most {attr['max_open']} open"] if attr["max_open"] else [])
            + [merge.get(attr.get("merge") or DEFAULT_MERGE_MODE, "the director merges")]
        )
    if adapter(target) == "review":
        return f"{attr['slots']} slots"
    return ""


def _triggered_by(item: dict[str, Any]) -> list[str]:
    return [
        f"timer every {_every(on['every']['seconds'])}"
        if on["kind"] == "timer"
        else f"webhook {', '.join(on['events'])}"
        for on in item["on"]
    ]


def _details(target: dict[str, Any], triggers: list[dict[str, Any]]) -> list[str]:
    attr, lines = target["attr"], []
    if adapter(target) == "mend":
        # An empty prefix is a template's: each storm invoked from it branches under its own name.
        hold = f"Forgejo {attr['hold_label']} hold" if attr.get("visible_follow_up_hold") else "local hold"
        lines.append(
            f"mender: {_model(attr['mender'])}; branches {attr['branch_prefix'] or 'arrdem/<storm>-'}<item>-<slug>; "
            f"{hold} during follow-ups"
        )
    elif adapter(target) == "review":
        critic = attr.get("critic")
        method = _model(critic) if critic and not attr.get("workflow") else "Starlark review flow"
        lines.append(f"review: {method}; posts as {attr['identity']['login']}")
    decisions = target.get("decisions", {})
    if decisions:
        lines.append("decisions: " + ", ".join(function_parts(spec)[1] for spec in decisions.values()))
    on = [line for item in triggers if item["target"] == target["name"] for line in _triggered_by(item)]
    if on:
        lines.append(f"triggered by: {'; '.join(on)}")
    refs = _refs(target)
    if refs:
        lines.append("refers to: " + ", ".join(f"{name} → {ref}" for name, ref in refs))
    return lines


def _flowset(bundle: Any) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    targets, triggers = {}, []
    for flowset in bundle.manifest["flowsets"]:
        targets.update({flow["name"]: flow for flow in flowset["flows"]})
        triggers.extend(flowset["triggers"])
    return targets, triggers


def _header(target: dict[str, Any]) -> list[str]:
    if is_template(target):
        attr = target["attr"]
        allocation = attr["allocation"]
        buckets = ", ".join(f"{name} {count}" for name, count in allocation["buckets"].items())
        # A template has no title of its own; a storm invoked from it does, and says what it was invoked from.
        name = f"prime {target['name']}" + (
            f" (from {target['invoked_from']})"
            if target.get("invoked_from")
            else ""
            if attr.get("title")
            else " (template)"
        )
        return [
            name + (f": {attr['title']}" if attr.get("title") else ""),
            f"  head: {_model(attr['head'])}; allocation: {allocation['tokens']} tokens ({buckets})",
        ]
    summary = _summary(target)
    return [f"{target['name']} ({target['rule']})" + (f": {summary}" if summary else "")]


def render_ascii(bundle: Any, name: str | None = None) -> str:
    """The self-graph as text for an agent to read: a prime and every target it refers to, or every
    flow of the bundle from its roots, then the effect call sites of executable flows."""
    targets, triggers = _flowset(bundle)
    referred = {ref for target in targets.values() for _, ref in _refs(target)}
    roots = [targets[name]] if name else [target for target in targets.values() if target["name"] not in referred]
    blocks, shown = [], []
    for root in roots:
        lines = _header(root)
        if not is_template(root):
            lines += [f"  {line}" for line in _details(root, triggers) if not line.startswith("refers to")]
        shown.append(root["name"])
        refs = _refs(root)
        for index, (field_name, ref) in enumerate(refs):
            child, last = targets[ref], index == len(refs) - 1
            summary = _summary(child)
            lines.append(
                f"  {'└─' if last else '├─'} {field_name} → {ref} ({child['rule']})"
                + (f": {summary}" if summary else "")
            )
            lines += [f"  {'     ' if last else '│    '}{line}" for line in _details(child, triggers)]
            if ref not in shown:
                shown.append(ref)
        blocks.append("\n".join(lines))
    steps = effect_calls(bundle)
    table = [
        f"  {name}: {', '.join(steps[name])}"
        for name in shown
        if steps.get(name)
    ]
    effects = "\n\nFlow effect calls:\n" + "\n".join(table) if table else ""
    return "\n\n".join(blocks) + effects + "\n"



def _quote(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def portrait(dot: str) -> str:
    """The same graph laid out top to bottom, for screens taller than they are wide. A storm's flow
    runs left to right across a desktop; on a phone that is four screens of sideways scrolling."""
    return dot.replace("  rankdir=LR;", "  rankdir=TB;", 1)


def render_dot(bundle: Any, name: str | None = None) -> str:
    return graph_document(bundle, name)["dot"]


def graph_document(bundle: Any, name: str | None = None) -> dict[str, Any]:
    """Draw DOT and describe the exact same nodes and edges for the console inspector."""
    targets, triggers = _flowset(bundle)
    if name:
        keep = {name, *(ref for _, ref in _refs(targets[name]))}
        targets = {key: value for key, value in targets.items() if key in keep}
    steps = effect_calls(bundle)
    lines = ["digraph firestorm {", "  rankdir=TB;", '  node [fontname="Helvetica"];']
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, str]] = []

    def node(key: str, label: str, attrs: str, scope: str | None, kind: str) -> None:
        nodes[key] = {"label": label, "scope": scope, "kind": kind}
        lines.append(f"  {_quote(key)} [label={_quote(label)}, {attrs}];")

    def edge(source: str, dest: str, kind: str, attrs: str = "", label: str = "") -> None:
        edges.append({"from": source, "to": dest, "kind": kind, "label": label})
        lines.append(f"  {_quote(source)} -> {_quote(dest)}{attrs};")

    scopes = {
        ref: scope
        for field, ref in _refs(targets[name])
        if (scope := {"minion_ref": "mend", "review_ref": "review", "rebase_ref": "rebase",
                      "watchdog_ref": "watchdog"}.get(field))
    } if name else {}
    for key, target in targets.items():
        shape = "doubleoctagon" if is_template(target) else "box"
        scope = None if key == name else f"actor:{scopes[key]}" if key in scopes else key
        node(key, target["rule"] + "\n" + key, f"shape={shape}", scope, "target")
    for key, target in targets.items():
        for field_name, ref in _refs(target):
            if ref in targets:
                edge(key, ref, "reference", f" [label={_quote(field_name)}]", field_name)
    for item in triggers:
        if item["target"] in targets:
            trigger = f"trigger:{item['target']}"
            node(trigger, "\n".join(_triggered_by(item)), "shape=ellipse", trigger, "trigger")
            edge(trigger, item["target"], "trigger")
    if name and (turn := targets[name].get("decisions", {}).get("turn")):
        chart = applied_chart(bundle, turn)
        prefix = name + ":policy:"
        lines += [f"  subgraph {_quote('cluster_policy:' + name)} {{", f"    label={_quote(chart.name)};"]
        for state in sorted(chart.states):
            node(prefix + state, state, "shape=box, style=rounded", f"policy:{chart.name}:{state}", "policy")
        for source, dest in sorted(chart.edges):
            edge(prefix + source, prefix + dest, "transition")
        lines.append("  }")
        edge(name, prefix + chart.initial, "policy", " [style=dotted]")
    for key in targets:
        chain = steps.get(key, [])
        if not chain:
            continue
        step = [f"{key}:step:{index}" for index in range(len(chain))]
        lines += [f"  subgraph {_quote('cluster_' + key)} {{", f"    label={_quote(key + ' effect calls')};"]
        for index, label in enumerate(chain):
            node(step[index], label, "shape=box, style=rounded", "effect:" + label.partition("(")[0], "effect")
        for source, dest in pairwise(step):
            edge(source, dest, "sequence")
        lines.append("  }")
        for call in step:
            edge(key, call, "effect", " [style=dotted]")
    lines.append("}")
    return {"dot": "\n".join(lines) + "\n", "nodes": nodes, "edges": edges}
