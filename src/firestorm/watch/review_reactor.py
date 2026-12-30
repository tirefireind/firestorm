"""Bind the review reactor ABI to the active review bundle."""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import lru_cache
from importlib.resources import files
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS_LABEL
from firestorm.statechart import DecisionTrace

REACTOR = "review_reactor"
REACTOR_ACTIONS = {
    "before_collect": ("take_triggers", "sweep", "collect", "fire_wakes"),
    "after_collect": ("take_triggers", "sweep"),
    "held": ("release",),
    "collect": ("retire", "deliver", "expire", "inspect_runner"),
    "runner": ("abandon_missing", "abandon_budget", "restart", "abandon_settled", "continue"),
}


def reactor_effect(action: str) -> str:
    return "review_" + action


_LEGACY_LABEL = "//projects/firestorm/defs:review_reactor_v1.star"
_LEGACY_DIGEST = "sha256:91d14b7f22437550faa6411ce42c36f2b0b6ce63612176a1b4d27d8fbdcd0a16"
# Stock value-only graphs from the initial rule cutover and the owner-repair
# cutover. Only the original graph and its unchanged reactor leaf qualify.
_VALUE_ONLY_GRAPHS = frozenset(
    {
        "sha256:2ffb34e84bbc3d22f12be6bd97823b73772ad27302aec37839adf5dfbd9ebe5d",
        "sha256:a4232e668e8d49e6ee3f7e4cefe8ffc44772134bbe096532b2981381b52c9634",
    }
)
_RULES_LABEL = f"{DEFS_LABEL}:review_rules.star"


class ReactorError(RuleError):
    """The review reactor could not authorize a phase decision."""


@dataclass(frozen=True)
class ReactorDecision:
    outcome: dict[str, Any]
    path: tuple[str, ...]
    handoffs: tuple[str, ...]


@lru_cache(maxsize=1)
def _legacy_reactor() -> ReviewReactor:
    # A host upgrade cannot change the policy of a pre-reactor bundle.
    # Keep its recorded label and digest; new bundles may bind another implementation.
    source = files("firestorm_starlark").joinpath("host/pre_reactor_policy.txt").read_text()
    if digest(source) != _LEGACY_DIGEST:
        raise ReactorError("the immutable review reactor v1 compatibility module has changed")
    return ReviewReactor(
        Bundle({"modules": {_LEGACY_LABEL: _LEGACY_DIGEST}}, {_LEGACY_DIGEST: source}),
        {
            "kind": "function",
            "label": _LEGACY_LABEL,
            "name": "review_reactor",
        },
    )


class ReviewReactor:
    def __init__(self, bundle: Bundle, ref: dict[str, str]) -> None:
        rules = PinnedRules(bundle)
        self._evaluate = rules.traced_policy(ref)
        self.native = rules.native
        self.reference = ref
        modules = bundle.manifest["modules"]
        layer = modules[ref["label"]]
        self.policy = {"manifest_id": bundle.manifest_id, "ref": ref, "layer": layer}
        value_only = (
            ref == {"kind": "graph_ref", "label": _RULES_LABEL, "name": REACTOR}
            and layer in _VALUE_ONLY_GRAPHS
            and modules.get(f"{DEFS_LABEL}:review_reactor.star") == _LEGACY_DIGEST
        )
        self.typed = ref["kind"] == "graph_ref" and not value_only
        self.definition = json.dumps(self.policy, separators=(",", ":"), sort_keys=True)
        self.definition_digest = digest(self.definition)

    @classmethod
    def bind(cls, bundle: Bundle | None, target: dict[str, Any]) -> ReviewReactor:
        ref = target.get("attr", {}).get("reactor")
        if ref is None:
            return _legacy_reactor()
        assert bundle is not None
        return cls(bundle, ref)

    def evaluate(self, phase: str, facts: dict[str, Any], allowed: list[str] | None) -> ReactorDecision:
        """Validate host ceilings and resolve every request at the evaluated node, without executing it."""
        try:
            value, path = self._evaluate(phase, facts)
            if phase in {"before_collect", "after_collect"}:
                outcome = self._schedule(phase, facts, value)
                actions = []
                if outcome["triggers"] or outcome["drop_triggers"]:
                    actions.append("take_triggers")
                if outcome["reason"]:
                    actions.append("sweep")
                actions.extend(outcome["effects"])
            else:
                if allowed is None or value not in allowed:
                    raise ReactorError(
                        f"review reactor refused {phase} effect {str(value)[:80]!r} for the observed runner"
                    )
                outcome = {"action": value}
                actions = [] if value == "wait" else [value]
            handoffs = tuple(map(reactor_effect, actions))
            if self.typed:
                graph = self.native.graph(self.reference)
                for action, effect in zip(actions, handoffs, strict=True):
                    graph.resolve_handoff(path[-1], action, effect)
        except ReactorError:
            raise
        except ValueError as exc:
            raise ReactorError(str(exc)) from exc
        return ReactorDecision(outcome, tuple(path) if self.typed else (phase,), handoffs)

    def choose(self, phase: str, facts: dict[str, Any], allowed: list[str]) -> str:
        return self.evaluate(phase, facts, allowed).outcome["action"]

    @staticmethod
    def _schedule(phase: str, facts: dict[str, Any], plan: Any) -> dict[str, Any]:
        keys = {"reason", "triggers", "drop_triggers"}
        if phase == "before_collect":
            keys.add("effects")
        if not isinstance(plan, dict) or plan.keys() - keys:
            raise ReactorError("invalid review reactor schedule")
        reason, selected = plan.get("reason"), plan.get("triggers", [])
        dropped, effects = plan.get("drop_triggers", []), plan.get("effects", [])
        observed = {t["id"] for t in facts["triggers"]}
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 4096):
            raise ReactorError("invalid review reactor sweep reason")
        if (
            not isinstance(selected, list)
            or (selected and not reason)
            or not isinstance(dropped, list)
            or any(not isinstance(item, str) or item not in observed for item in selected + dropped)
            or len(set(selected + dropped)) != len(selected) + len(dropped)
        ):
            raise ReactorError(
                "review reactor must select or drop distinct observed trigger IDs; selection requires a sweep"
            )
        if phase == "before_collect" and effects not in (
            ["collect"],
            ["collect", "fire_wakes"],
            ["fire_wakes", "collect"],
        ):
            raise ReactorError("review reactor must collect once and may fire wakes once")
        return {"reason": reason, "triggers": selected, "drop_triggers": dropped, "effects": effects}

    def trace(self, facts: dict[str, Any], allowed: list[str] | None, decision: ReactorDecision) -> DecisionTrace:
        outcome = decision.outcome
        # Facts are the live ABI's narrow projections, not the forge, report, or driver payloads.
        # Preserve their mapping order for a pin that iterates them. The ceiling is host evidence,
        # not another argument to the Starlark function.
        observation = json.dumps(
            {
                "version": 2,
                "arity": 1,
                "facts": facts,
                "prior_state": {},
                "additional_args": [],
                "start": None,
                "allowed": allowed,
                "outcome": outcome,
                "handoffs": decision.handoffs,
                "policy": self.policy,
            },
            separators=(",", ":"),
            allow_nan=False,
        )
        return DecisionTrace(
            REACTOR,
            self.definition_digest,
            self.definition,
            decision.path,
            "function",
            outcome.get("action") or ",".join(outcome["effects"]),
            observation,
        )
