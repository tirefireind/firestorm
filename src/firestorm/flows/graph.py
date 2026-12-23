"""Render declared applied topology as text and DOT, without inspecting policy bodies."""

from __future__ import annotations

from typing import Any

from firestorm.bundles.binding import adapter, is_template
from firestorm.bundles.manifest import Bundle
from firestorm.bundles.topology import AppliedTarget, AppliedTopology, analyze_bundle, path_name
from firestorm.watch.config import DEFAULT_MERGE_MODE


def _every(seconds: int) -> str:
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _model(actor: dict[str, Any]) -> str:
    return f"{actor['name']} ({actor['model']['provider']}/{actor['model']['model']})"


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
    source = item["source"]
    if not item["on"]:
        if source["kind"] == "timer":
            return [f"timer every {_every(source['every']['seconds'])}"]
        return [f"{source['kind']} {source.get('path', source.get('name', ''))}".rstrip()]
    return [
        f"timer every {_every(on['every']['seconds'])}"
        if on["kind"] == "timer"
        else f"webhook {', '.join(on['events'])}"
        for on in item["on"]
    ]


def _details(item: AppliedTarget) -> list[str]:
    target = item.declaration
    attr, lines = target["attr"], []
    if adapter(target) == "mend":
        # An empty prefix is a template's: each storm invoked from it branches under its own name.
        hold = f"Forgejo {attr['hold_label']} hold" if attr.get("visible_follow_up_hold") else "local hold"
        lines.append(
            f"mender: {_model(attr['mender'])}; branches {attr['branch_prefix'] or 'arrdem/<storm>-'}<item>-<slug>; "
            f"{hold} during follow-ups"
        )
        lines.append(f"first draft: {attr.get('strategy', 'heavy')}")
        for name in ("finisher", "planner"):
            if actor := attr.get(name):
                lines.append(f"{name}: {_model(actor)}")
    elif adapter(target) == "review":
        critic = attr.get("critic")
        method = _model(critic) if critic and not attr.get("workflow") else "Starlark review rule"
        lines.append(f"review: {method}; posts as {attr['identity']['login']}")
    if on := [line for trigger in item.triggers for line in _triggered_by(trigger)]:
        lines.append(f"triggered by: {'; '.join(on)}")
    return lines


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


def _link_name(path: tuple[str | int, ...]) -> str:
    return path_name(path[1:])  # target refs are in attr


def render_ascii(bundle: Bundle, name: str | None = None, *, topology: AppliedTopology | None = None) -> str:
    """Read out the selected target and its named refs, or every applied target."""
    topology = topology if topology is not None else analyze_bundle(bundle)
    targets = topology.reaches(name) if name is not None else topology.targets
    referred = {ref for item in targets.values() for _, ref in item.links}
    roots = [name] if name else [key for key in targets if key not in referred]
    shown: set[str] = set()

    def children(item: AppliedTarget, indent: str, reserved: set[str]) -> list[str]:
        lines = []
        for index, (path, ref) in enumerate(item.links):
            child, last = targets.get(ref), index == len(item.links) - 1
            prefix = indent + ("└─" if last else "├─")
            link = f"{prefix} {_link_name(path)} → {ref}"
            if child is None or ref in shown or ref in reserved:
                lines.append(link + (" (not applied)" if child is None else ""))
                continue
            shown.add(ref)
            summary = _summary(child.declaration)
            lines.append(f"{link} ({child.declaration['rule']})" + (f": {summary}" if summary else ""))
            child_indent = indent + ("     " if last else "│    ")
            lines.extend(child_indent + line for line in _details(child))
            lines.extend(children(child, child_indent, reserved | {name for _, name in item.links}))
        return lines

    blocks = []
    for key in dict.fromkeys([*roots, *targets]):  # Include unattached targets and ref cycles.
        if key in shown or key not in targets:
            continue
        shown.add(key)
        target = targets[key]
        blocks.append(
            "\n".join(
                [
                    *_header(target.declaration),
                    *(f"  {line}" for line in _details(target)),
                    *children(target, "  ", set()),
                ]
            )
        )
    policy = ["Declared policy topology (runtime grants, leases, sandbox and outcomes unknown):"]
    for key, target in targets.items():
        if target.unknown:
            policy.append(f"  {key}: {target.unknown}")
        for slot in target.slots:
            prefix = f"  {key}.{path_name(slot.path)} [{slot.label} {slot.symbol}]"
            if slot.graph is None:
                policy.append(f"{prefix}: unknown — {slot.unknown}")
                continue
            graph = slot.graph
            policy.append(f"{prefix}: entries {', '.join(graph.entries)}; {len(graph.analysis.states)} reachable nodes")
            for handoff in sorted(graph.analysis.handoffs):
                requirement = graph.analysis.effects[handoff.effect]
                signature = requirement.signature
                needs = f"{requirement.plugin}; grant {signature.grant}"
                if signature.lease:
                    needs += f"; lease {signature.lease}"
                if signature.filesystems:
                    needs += f"; filesystem {', '.join(sorted(signature.filesystems))}"
                policy.append(f"    possible {handoff.source}.{handoff.action} → {handoff.effect} ({needs})")
    return "\n\n".join([*blocks, "\n".join(policy)]) + "\n"


def _quote(text: str) -> str:
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def portrait(dot: str) -> str:
    """The same graph laid out top to bottom, for screens taller than they are wide. A storm's flow
    runs left to right across a desktop; on a phone that is four screens of sideways scrolling."""
    return dot.replace("  rankdir=LR;", "  rankdir=TB;", 1)


def render_dot(bundle: Bundle, name: str | None = None) -> str:
    return graph_document(bundle, name)["dot"]


def graph_document(
    bundle: Bundle, name: str | None = None, *, topology: AppliedTopology | None = None
) -> dict[str, Any]:
    """Draw DOT and describe the exact same declared nodes and edges for the inspector."""
    topology = topology if topology is not None else analyze_bundle(bundle)
    targets = topology.reaches(name) if name else topology.targets
    lines = ["digraph firestorm {", "  rankdir=TB;", '  node [fontname="Helvetica"];']
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, str]] = []

    def node(key: str, label: str, attrs: str, scope: str | None, kind: str) -> None:
        nodes[key] = {"label": label, "scope": scope, "kind": kind}
        lines.append(f"  {_quote(key)} [label={_quote(label)}, {attrs}];")

    def edge(source: str, dest: str, kind: str, attrs: str = "", label: str = "") -> None:
        edges.append({"from": source, "to": dest, "kind": kind, "label": label})
        lines.append(f"  {_quote(source)} -> {_quote(dest)}{attrs};")

    actor_scopes = {"minion_ref": "mend", "review_ref": "review", "rebase_ref": "rebase", "watchdog_ref": "watchdog"}
    scopes = (
        {ref: actor_scopes[field] for path, ref in targets[name].links if (field := _link_name(path)) in actor_scopes}
        if name in targets
        else {}
    )
    for key, item in targets.items():
        target = item.declaration
        shape = "doubleoctagon" if is_template(target) else "box"
        scope = None if key == name else f"actor:{scopes[key]}" if key in scopes else key
        node(key, target["rule"] + "\n" + key, f"shape={shape}", scope, "target")
    for key, item in targets.items():
        for path, ref in item.links:
            if ref in targets:
                field = _link_name(path)
                edge(key, ref, "reference", f" [label={_quote(field)}]", field)
        for index, trigger in enumerate(item.triggers):
            source = f"trigger:{key}" + (f":{index}" if index else "")
            node(source, "\n".join(_triggered_by(trigger)), "shape=ellipse", source, "trigger")
            edge(source, key, "trigger")
        for index, slot in enumerate(item.slots):
            prefix = f"{key}:slot:{index}"
            field = path_name(slot.path)
            graph = slot.graph
            if graph is None:
                node(prefix, f"{field} (unknown)", "shape=box, style=dashed", None, "unknown")
                edge(key, prefix, "slot", " [style=dotted]", field)
                continue
            lines += [f"  subgraph {_quote('cluster:' + prefix)} {{", f"    label={_quote(field + ': ' + graph.name)};"]
            effects = {handoff.target: handoff.effect for handoff in graph.analysis.handoffs}
            for state in sorted(graph.analysis.states):
                effect = effects.get(state)
                node(
                    f"{prefix}:{state}",
                    f"{state} ({effect})" if effect and effect != state else state,
                    "shape=box, style=rounded",
                    f"effect:{effect}" if effect else f"policy:{graph.name}:{state}",
                    "effect" if effect else "policy",
                )
            handoff_edges = {(handoff.source, handoff.target) for handoff in graph.analysis.handoffs}
            for source, dest in sorted(graph.analysis.edges - handoff_edges):
                edge(f"{prefix}:{source}", f"{prefix}:{dest}", "transition")
            for handoff in sorted(graph.analysis.handoffs):
                edge(
                    f"{prefix}:{handoff.source}",
                    f"{prefix}:{handoff.target}",
                    "possible-handoff",
                    f" [style=dashed, label={_quote(handoff.action)}]",
                    handoff.action,
                )
            lines.append("  }")
            for entry in graph.entries:
                edge(key, f"{prefix}:{entry}", "entry", " [style=dotted]", field)
    lines.append("}")
    return {"dot": "\n".join(lines) + "\n", "nodes": nodes, "edges": edges, "analysis": topology.document(name)}
