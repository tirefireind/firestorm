"""Bind review sweep and queue decisions to the host's exact effect handoffs."""

from __future__ import annotations

import json
from collections.abc import Callable

from starlark import StarlarkError

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import Bundle, bundle_loader, digest
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import DEFS_LABEL
from firestorm.statechart import DecisionTrace, validate_turn_result

SWEEP = "review_sweep"
ORDER = "review_sweep_turn"
SELECT = "select_review"
REVIEW_SWEEP_RECEIPT_VERSION = 5  # The whole pre-admission continuation is recorded.
_STOCK_LABEL = f"{DEFS_LABEL}:review_sweep.star"
_VALUE_ONLY_STOCK = "sha256:e34d624fafb66449d81f9a31f41325760dff980f1b5cb9c07d5d5ddf9d64c302"
_HANDOFFS = {
    "before_review": "review_before_review",
    "probe_restack": "review_probe_restack",
    "probe_git": "review_probe_git",
    "observe_turn": "review_observe_turn",
    "select_review": "review_select_offers",
}


def _request(entry: str, facts: dict, result: dict) -> str | None:
    if entry == SELECT:
        offers = result.get("offers")
        available = {item["key"] for item in facts["candidates"]}
        if not isinstance(offers, list):
            raise ValueError("review selection must return a list of offers")
        for item in offers:
            if (
                not isinstance(item, dict)
                or not isinstance(item.get("key"), str)
                or item["key"] not in available
                or type(item.get("priority")) is not int
            ):
                raise ValueError("review selection must reference a distinct observed offer and integer priority")
            available.remove(item["key"])
        return SELECT
    if "action" in result:
        action = result["action"]
        if action not in ("before_review", "probe_restack", "probe_git", "observe_turn"):
            raise ValueError(f"unknown review sweep action: {action!r}")
        if action in facts["effects"]:
            raise ValueError(f"review sweep repeated {action} on the same snapshot")
        if facts["grant"] and action == "before_review":
            raise ValueError("review grant may not replay a branch")
        return action
    validate_turn_result(result)
    if result["dispatch"]:
        raise ValueError("a review observation cannot dispatch before evidence is collected")
    return None


class ReviewSweep:
    def __init__(self, bundle: Bundle, ref: dict[str, str]) -> None:
        self.name = ref["name"]
        layer = bundle.manifest["modules"][ref["label"]]
        self.graph = RuleGraph(ref, bundle_loader(bundle)) if ref["kind"] == "graph_ref" else None
        # Old stock and custom value-only pins retain their decision ABI. A graph
        # that declares effects must resolve every request at the evaluated node.
        self.typed = self.graph is not None and bool(
            self.graph.analysis.effects or (ref["label"] == _STOCK_LABEL and layer != _VALUE_ONLY_STOCK)
        )
        if self.graph is not None and not self.graph.decision:
            raise ValueError("a pinned review_sweep graph must be a decision rule")
        self.legacy = applied_chart(bundle, ref) if self.graph is None else None
        policy = self.graph or self.legacy
        if policy is None or policy.arity != 1 or not {ORDER, SELECT}.issubset(policy.entries):
            raise ValueError("a pinned review_sweep must support sweep and selection on one facts record")
        self.definition = json.dumps({"manifest_id": bundle.manifest_id, "ref": ref, "layer": layer}, sort_keys=True)
        self.digest = digest(self.definition)

    def evaluate(
        self,
        entry: str,
        facts: dict,
        observe: Callable[[DecisionTrace], None] | None = None,
    ) -> dict:
        def record(result: dict, path: list[str], disposition: str | None, handoffs: list[str]) -> None:
            if observe is None:
                return
            if self.legacy is not None:
                if disposition == "evaluation_error":
                    observe(self.legacy.trace_attempt(facts, start=entry, disposition=disposition))
                else:
                    evidence = {"host_disposition": disposition} if disposition else {}
                    observe(self.legacy.trace(result, **evidence))
                return
            observation = {
                "version": 2,
                "arity": 1,
                "facts": facts,
                "prior_state": {},
                "additional_args": [],
                "start": entry,
                "outcome": result,
                "handoffs": handoffs,
            }
            if disposition:
                observation["host_disposition"] = disposition
            observe(
                DecisionTrace(
                    self.name,
                    self.digest,
                    self.definition,
                    tuple(path),
                    "function",
                    result.get("action", ""),
                    json.dumps(observation, separators=(",", ":"), allow_nan=False),
                )
            )

        try:
            if self.legacy is not None:
                result = self.legacy.decide(facts, start=entry)
                path = result["path"]
            else:
                assert self.graph is not None
                result, path = self.graph.evaluate([facts], [], start=entry)
                if not isinstance(result, dict) or result.get("_exit") not in (
                    "wait",
                    "active",
                    "terminal",
                    "escalated",
                    "out_of_scope",
                    "reject",
                ):
                    raise ValueError(f"rule {self.name!r} must settle with step.*")
                result.update(visited_state=path[-1], state=path[-1], path=path)
        except (ValueError, StarlarkError):
            record({"host_disposition": "evaluation_error"}, [], "evaluation_error", [])
            raise
        handoffs = []
        try:
            action = _request(entry, facts, result)
            if self.typed and action is not None:
                assert self.graph is not None
                effect = _HANDOFFS[action]
                self.graph.resolve_handoff(path[-1], action, effect)
                handoffs.append(effect)
        except ValueError:
            record(result, path, "refused", [])
            raise
        record(result, path, None, handoffs)
        return result

    def run(
        self,
        initial: dict,
        perform: Callable[[str], dict | None],
        observe: Callable[[DecisionTrace], None] | None = None,
    ) -> tuple[dict | None, dict]:
        """Resume with each receipt; None means the host stopped on this snapshot."""
        effects: dict = {}
        facts = {**initial, "effects": effects}
        while True:
            result = self.evaluate(ORDER, facts, observe)
            action = result.get("action")
            if action is None or action == "observe_turn":
                return result, effects
            receipt = perform(action)
            if receipt is None:
                return None, effects
            effects.update(receipt)


def review_sweep_observation(initial: dict, effects: dict, *, observed_checks: list[dict[str, str]] | None) -> dict:
    """Inputs to observe_review that depend on which sweep effects ran."""
    facts = {
        # A negative probe cannot invalidate an exact-pair queue row.
        "restack_pending": initial["restack_queued"] or effects.get("probe_restack", False),
        # The later fallback Forgejo read cannot supply evidence to observe_review.
        "checks": observed_checks if effects.get("before_review", {}).get("approval_observed") else None,
    }
    if "probe_git" in effects:
        facts.update(git_probed=True, git_clean=effects["probe_git"])
    return facts
