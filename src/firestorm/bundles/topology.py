"""Read-only may-analysis of graphs and applied declarations, never of host activity."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from functools import cache
from importlib.resources import files
from typing import TYPE_CHECKING, Any

from starlark import StarlarkError

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, authoring_loader, bundle_loader
from firestorm.bundles.rule_graph import Invocation, RuleGraph, check_invocations
from firestorm.bundles.stormfile import WEBHOOK_SOURCE_KIND, function_parts, reference_slots
from firestorm.plugins.forgejo import ForgejoPulls

if TYPE_CHECKING:
    from firestorm.watch.review_turn import ReviewTurnBinding

SlotPath = tuple[str | int, ...]


def path_name(path: SlotPath) -> str:
    return ".".join(map(str, path))


@dataclass(frozen=True)
class PinnedSlot:
    path: SlotPath
    label: str
    symbol: str
    kind: str
    digest: str | None
    graph: RuleGraph | None = None
    unknown: str | None = None

    def document(self) -> dict[str, Any]:
        graph = self.graph
        return {
            "path": list(self.path),
            "label": self.label,
            "symbol": self.symbol,
            "kind": self.kind,
            "digest": self.digest,
            "unknown": self.unknown,
            "graph": None
            if graph is None
            else {
                "name": graph.name,
                "entry": graph.entry,
                "entries": list(graph.entries),
                "nodes": sorted(graph.analysis.states),
                "edges": [list(edge) for edge in sorted(graph.analysis.edges)],
                "handoffs": [asdict(handoff) for handoff in sorted(graph.analysis.handoffs)],
                "requirements": {
                    effect: {
                        "plugin": requirement.plugin,
                        "grant": requirement.signature.grant,
                        "lease": requirement.signature.lease,
                        "filesystems": sorted(requirement.signature.filesystems),
                        "inputs": list(requirement.signature.inputs),
                        "result": requirement.signature.result,
                    }
                    for effect, requirement in sorted(graph.analysis.effects.items())
                },
            },
        }


@dataclass(frozen=True)
class AppliedTarget:
    deployment: str
    declaration: dict[str, Any]
    triggers: tuple[dict[str, Any], ...]
    links: tuple[tuple[SlotPath, str], ...]
    slots: tuple[PinnedSlot, ...]

    @property
    def name(self) -> str:
        return self.declaration["name"]

    @property
    def unknown(self) -> str | None:
        if native := self.declaration.get("adapter"):
            return f"native {native} semantics unknown"
        if not any(slot.path == ("implementation",) for slot in self.slots):
            return "host semantics unknown"
        return None

    def document(self) -> dict[str, Any]:
        return {
            "deployment": self.deployment,
            "rule": self.declaration["rule"],
            "invoked_from": self.declaration.get("invoked_from"),
            "triggers": [
                {
                    "source": {
                        key: value
                        for key, value in (trigger.get("source") or {}).items()
                        if key in ("kind", "name", "path", "verify", "every", "policy")
                    },
                    "on": trigger["on"],
                }
                for trigger in self.triggers
            ],
            "references": [{"path": list(path), "target": name} for path, name in self.links],
            "slots": [slot.document() for slot in self.slots],
            "unknown": self.unknown,
        }


@dataclass(frozen=True)
class AppliedTopology:
    manifest_id: str
    targets: dict[str, AppliedTarget]

    def reaches(self, name: str) -> dict[str, AppliedTarget]:
        """Follow declared target refs, not triggers, computed decisions or possible host handoffs."""
        reached: dict[str, AppliedTarget] = {}
        pending = [name]
        while pending:
            key = pending.pop()
            if key in reached or key not in self.targets:
                continue
            reached[key] = self.targets[key]
            pending.extend(ref for _, ref in reversed(reached[key].links))
        return reached

    def document(self, name: str | None = None) -> dict[str, Any]:
        return {
            "manifest_id": self.manifest_id,
            "mode": "declared-may-reach",
            "unknown": ["runtime grants", "live leases", "active sandbox", "policy outcomes"],
            "targets": {key: item.document() for key, item in (self.reaches(name) if name else self.targets).items()},
        }


def _links(node: Any, path: SlotPath = ()) -> Iterator[tuple[SlotPath, str]]:
    if isinstance(node, list):
        for index, child in enumerate(node):
            yield from _links(child, (*path, index))
    elif isinstance(node, dict):
        if node.keys() == {"ref"} and isinstance(node["ref"], str):
            yield path, node["ref"]
        else:
            for key, child in node.items():
                yield from _links(child, (*path, key))


def _slots(target: dict[str, Any]) -> Iterator[tuple[SlotPath, str, str, str]]:
    yield from reference_slots(target)
    # Historical bundles stored these two entrypoints as dotted strings.
    for path, value in (
        (("implementation",), target.get("implementation")),
        (("attr", "workflow"), target["attr"].get("workflow")),
    ):
        if isinstance(value, str):
            label, symbol = function_parts(value, legacy=True)
            yield path, label, symbol, "function"


def analyze_bundle(bundle: Bundle, *, manifest_id: str | None = None) -> AppliedTopology:
    """Join every applied target and slot to its pin using only frozen bundle layers.

    Loading a graph evaluates its declaration and imports, not compute nodes or effects. The same
    export can occupy multiple slots: share compilation, not provenance. Triggers describe routing
    to a target, not evidence that any particular slot runs or can acquire authority.
    """
    modules = bundle.manifest["modules"]

    @cache
    def loader() -> Any:
        return bundle_loader(bundle, allow_missing_modules=True)

    @cache
    def describe(label: str, symbol: str, kind: str) -> tuple[RuleGraph | None, str | None]:
        if modules.get(label) not in bundle.layers:
            return None, "pinned module body missing"
        if kind != "graph_ref":
            return None, "opaque policy body (no RuleGraph declaration)"
        try:
            return RuleGraph({"kind": kind, "label": label, "name": symbol}, loader()), None
        except (KeyError, ValueError, StarlarkError) as exc:
            return None, f"pinned graph unavailable: {exc}"

    targets = {}
    for deployment in bundle.iter_deployments():
        for target in deployment.targets:
            name = target["name"]
            targets[name] = AppliedTarget(
                deployment.name,
                target,
                tuple(trigger for trigger in deployment.triggers(required=True) if trigger["target"] == name),
                tuple(_links(target["attr"], ("attr",))),
                tuple(
                    PinnedSlot(path, label, symbol, kind, modules.get(label), *describe(label, symbol, kind))
                    for path, label, symbol, kind in _slots(target)
                ),
            )
    return AppliedTopology(manifest_id or bundle.manifest_id, targets)


# These are current host call signatures, not saved policy or capability grants.
_INVOCATIONS = json.loads(files("firestorm_starlark").joinpath("host/graph_invocations.json").read_text())


def _check_slot(
    target: dict[str, Any],
    path: SlotPath,
    graph: RuleGraph,
    review_turns: ReviewTurnBinding,
    sources: set[str],
) -> None:
    from firestorm.bundles.webhooks import WEBHOOK_HANDOFFS, check_webhook_graph  # noqa: PLC0415 -- ingress ABI
    from firestorm.watch.review_contracts import check_review_slot  # noqa: PLC0415 -- review ABI
    from firestorm.watch.timer import TimerSource, check_timer_graph  # noqa: PLC0415 -- timer ABI

    adapter = target.get("adapter")
    calls = []
    if path == ("implementation",):
        if adapter is not None:
            raise ValueError("a target cannot have both an implementation and an adapter")
        if graph.decision:
            raise ValueError("a standing implementation must not be a decision graph")
        if sources == {TimerSource.kind}:
            check_timer_graph(graph)
            graph.check_inputs("dict", "dict")
            calls = [Invocation(graph.entry, None)]
        elif sources == {WEBHOOK_SOURCE_KIND}:
            check_webhook_graph(graph)
            graph.check_inputs("dict", "dict")
            calls = [Invocation(graph.entry, "dict", handoffs=WEBHOOK_HANDOFFS)]
        elif sources == {ForgejoPulls.kind}:
            if target["attr"].get("workflow"):
                raise ValueError("a pull graph implementation cannot also bind attr.workflow")
            check_review_slot(target, path, graph, review_turns)
            return
        else:
            raise ValueError("a graph implementation requires source.forgejo_pulls, source.webhook or source.timer")
    elif (adapter == "review" or (adapter is None and sources == {ForgejoPulls.kind})) and check_review_slot(
        target, path, graph, review_turns
    ):
        return
    else:
        signature = _INVOCATIONS.get(adapter, {}).get(path_name(path)) if len(path) == 2 else None
        if isinstance(signature, str):
            owner, slot = signature.split(":", 1)
            signature = _INVOCATIONS[owner][slot]
        # A missing contract is not evidence of dormancy. Saved dispatch can
        # still consume old slots (for example follow's value-only overrides).
        if signature is None:
            raise ValueError("no current host contract; this slot cannot bind a fresh graph")
        if signature.get("decision") and not graph.decision:
            raise ValueError("the host requires a decision graph")
        graph.check_inputs(*signature["inputs"])
        result_policy = signature.get("result_by_attr")
        result_override = None
        if result_policy:
            field = result_policy["field"]
            if any(binding["path"] == [field] for binding in target.get("param_bindings", ())):
                raise ValueError(f"{field} cannot be a tunable policy ABI")
            result_override = result_policy["overrides"].get(target["attr"].get(field))
        calls = [
            Invocation(
                call.get("entry", graph.entry),
                result_override or call["result"],
                call.get("phase"),
                call.get("handoffs", {}),
                tuple(call["required"]) if "required" in call else None,
            )
            for call in signature["calls"]
        ]
    check_invocations(graph, calls)


_POLICY_ATTRS = {
    "workflow",
    "on_verdict",
    "reactor",
    "review_publication",
    "review_retention",
    "repair_step",
    "repair_arbitrator",
    "investigator",
    "head_offer",
    "task_offer",
    "trusted_ref_refresh",
}


def _policy_slots(target: dict[str, Any]) -> Iterator[tuple[SlotPath, str, str, str]]:
    """Require references even in prebuilt declarations that did not run today's constructors."""
    fields = [((field,), target.get(field)) for field in ("implementation", "key", "supersedes")]
    fields.extend(
        ((group, key), value) for group in ("resources", "decisions") for key, value in target.get(group, {}).items()
    )
    fields.extend((("attr", key), value) for key, value in target["attr"].items() if key in _POLICY_ATTRS)
    for path, value in fields:
        if value is None and path[0] not in {"resources", "decisions"}:
            continue
        if not isinstance(value, dict) or value.get("kind") != "graph_ref" or value.keys() != {"kind", "label", "name"}:
            raise ValueError(f"{path_name(path)} must be a storm.graph_ref; opaque policy is replay-only")
    yield from reference_slots(target, strict=True)


def analyze_graph_export(bundle: Bundle, label: str, symbol: str) -> RuleGraph:
    """Analyze an authored export without requiring a runtime pin or a target slot.

    The graph exposes declared reachability, counterfactuals and effect requirements.
    None implies that a host invocation exists or that a host would authorize an effect.
    """
    graph = RuleGraph({"kind": "graph_ref", "label": label, "name": symbol}, authoring_loader(bundle))
    graph.verify_current()
    return graph


def graph_problems(bundle: Bundle, *, unattached: Iterable[dict[str, Any]] = ()) -> Iterator[str]:
    """Add host checks for slots; authoring checks graph declarations even without slots."""
    from firestorm.watch.timer import TimerSource  # noqa: PLC0415 -- supported direct implementation host

    rules = PinnedRules(bundle)

    @cache
    def analyze(label: str, symbol: str) -> RuleGraph:
        # Slot admission checks the concrete runtime pin, not a substitute from authoring.
        graph = rules.native.graph({"kind": "graph_ref", "label": label, "name": symbol})
        graph.verify_current()
        return graph

    def problems(target: dict[str, Any], sources: set[str] | None) -> Iterator[str]:
        name = target["name"]
        if target.get("actions"):
            yield f"{name}: coroutine actions are only supported in saved bundles"
        try:
            slots = list(_policy_slots(target))
        except (TypeError, ValueError) as exc:
            yield f"{name}: {exc}"
            return
        graphs = []
        for path, label, symbol, kind in slots:
            where = f"{name}: {path_name(path)}: {label} {symbol}"
            if kind != "graph_ref":
                yield f"{where}: opaque policy is replay-only; use a storm.graph_ref"
                continue
            try:
                graphs.append((path, analyze(label, symbol), where))
            except (KeyError, TypeError, ValueError, PermissionError, SyntaxError, StarlarkError) as exc:
                yield f"{where}: {exc}"

        def host_problems(source_kinds: set[str]) -> list[str]:
            from firestorm.watch.review_turn import ReviewTurnBinding  # noqa: PLC0415 -- review ABI

            review_turns = ReviewTurnBinding(target.get("decisions", {}), rules, offer_abi="three arguments")
            refused = []
            for path, graph, where in graphs:
                try:
                    _check_slot(target, path, graph, review_turns, source_kinds)
                except (KeyError, TypeError, ValueError, PermissionError, SyntaxError, StarlarkError) as exc:
                    refused.append(f"{where}: {exc}")
            return refused

        if sources is None and target.get("implementation") is not None:
            # All slots must fit the *same* hypothetical host, not independent hosts per slot.
            alternatives = []
            for kind in (TimerSource.kind, WEBHOOK_SOURCE_KIND, ForgejoPulls.kind):
                refused = host_problems({kind})
                if not refused:
                    return
                alternatives.append(f"{kind}: " + "; ".join(refused))
            yield f"{name}: implementation has no supported host contract (" + "; ".join(alternatives) + ")"
        else:
            yield from host_problems(sources or set())

    for deployment in bundle.iter_deployments():
        sources: dict[str, set[str]] = {}
        for trigger in deployment.triggers():
            if isinstance(source := trigger.get("source"), dict) and isinstance(kind := source.get("kind"), str):
                sources.setdefault(trigger["target"], set()).add(kind)
        targets = deployment.target_index()
        if len(targets) != len(deployment.targets):
            yield f"{deployment.name}: target names must be unique"
        for target in deployment.targets:
            for path, peer in _links(target["attr"], ("attr",)):
                if peer not in targets:
                    yield f"{target['name']}: {path_name(path)} refers to {peer}, not a target in {deployment.name}"
            yield from problems(target, sources.get(target["name"], set()))
    for target in unattached:
        yield from problems(target, None)
