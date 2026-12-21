"""Read-only may-analysis of applied declarations, never of policy bodies or host activity."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import asdict, dataclass
from functools import cache
from typing import Any

from starlark import StarlarkError

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, bundle_loader
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import WEBHOOK_SOURCE_KIND, function_parts, reference_slots
from firestorm.plugins.forgejo import ForgejoPulls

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
    for deployment in bundle.deployments:
        for target in deployment["flows"]:
            name = target["name"]
            targets[name] = AppliedTarget(
                deployment["name"],
                target,
                tuple(trigger for trigger in deployment["triggers"] if trigger["target"] == name),
                tuple(_links(target["attr"], ("attr",))),
                tuple(
                    PinnedSlot(path, label, symbol, kind, modules.get(label), *describe(label, symbol, kind))
                    for path, label, symbol, kind in _slots(target)
                ),
            )
    return AppliedTopology(manifest_id or bundle.manifest_id, targets)


def graph_problems(bundle: Bundle, *, invalid_triggers: set[str]) -> Iterator[str]:
    """Validate declarations against the same may-reach result the inspector shows."""
    from firestorm.bundles.webhooks import check_webhook_graph  # noqa: PLC0415 -- same ceiling as delivery
    from firestorm.watch.review_contracts import check_review_slot  # noqa: PLC0415 -- authoring gate for watch consumers
    from firestorm.watch.timer import TimerSource, check_timer_graph  # noqa: PLC0415 -- same contract as delivery

    rules = PinnedRules(bundle)
    for target in analyze_bundle(bundle).targets.values():
        adapter = target.declaration.get("adapter")
        trigger_valid = target.deployment not in invalid_triggers
        sources = {trigger["source"]["kind"] for trigger in target.triggers} if trigger_valid else set()
        pull_implementation = (
            adapter is None and target.declaration.get("implementation") is not None and ForgejoPulls.kind in sources
        )
        review = adapter == "review" or pull_implementation
        for slot in target.slots:
            if slot.kind != "graph_ref":
                continue
            context = f"{target.name}: {path_name(slot.path)}: {slot.label} {slot.symbol}"
            if slot.graph is None:
                yield f"{context}: {slot.unknown}"
            elif slot.path == ("implementation",) and trigger_valid:
                try:
                    if TimerSource.kind in sources:
                        check_timer_graph(slot.graph)
                    elif WEBHOOK_SOURCE_KIND in sources:
                        check_webhook_graph(slot.graph)
                    elif pull_implementation:
                        if target.declaration["attr"].get("workflow"):
                            raise ValueError("a pull graph implementation cannot also bind attr.workflow")
                        check_review_slot(target.declaration, slot.path, slot.graph, rules)
                    else:
                        raise ValueError("a graph implementation requires source.forgejo_pulls, source.webhook or source.timer")
                except (ValueError, PermissionError, StarlarkError) as exc:
                    yield f"{context}: {exc}"
            elif review and slot.path != ("implementation",):
                try:
                    check_review_slot(target.declaration, slot.path, slot.graph, rules)
                except (KeyError, ValueError, SyntaxError, StarlarkError) as exc:
                    yield f"{context}: {exc}"
