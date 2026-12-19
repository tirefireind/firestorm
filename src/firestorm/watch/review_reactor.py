"""Bind the review reactor ABI to the active review bundle."""

from __future__ import annotations

import json
from functools import lru_cache, partial
from typing import Any

from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import FlowError, FlowHost
from firestorm.bundles.stormfile import DEFS
from firestorm.statechart import DecisionTrace

REACTOR = "review_reactor"
_LEGACY_LABEL = "//projects/firestorm/defs:review_reactor_v1.star"
_LEGACY_DIGEST = "sha256:91d14b7f22437550faa6411ce42c36f2b0b6ce63612176a1b4d27d8fbdcd0a16"


@lru_cache(maxsize=1)
def _legacy_reactor() -> ReviewReactor:
    # A host upgrade cannot change the policy of a pre-reactor bundle.
    # Keep its recorded label and digest; new bundles may bind another implementation.
    source = DEFS.joinpath("review_reactor.star").read_text()
    if digest(source) != _LEGACY_DIGEST:
        raise FlowError("the immutable review reactor v1 compatibility module has changed")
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
        self.decide = partial(FlowHost(bundle).call, ref)
        self.policy = {"manifest_id": bundle.manifest_id, "ref": ref, "layer": bundle.manifest["modules"][ref["label"]]}
        self.definition = json.dumps(self.policy, separators=(",", ":"), sort_keys=True)
        self.definition_digest = digest(self.definition)

    @classmethod
    def bind(cls, bundle: Bundle | None, target: dict[str, Any]) -> ReviewReactor:
        ref = target.get("attr", {}).get("reactor")
        if ref is None:
            return _legacy_reactor()
        assert bundle is not None
        return cls(bundle, ref)

    def evaluate(self, phase: str, facts: dict[str, Any], allowed: list[str] | None) -> dict[str, Any]:
        """Interpret the result under the same authority ceiling in live and shadow evaluation."""
        if phase in {"before_collect", "after_collect"}:
            return self._schedule(phase, facts, self.decide(phase, facts))
        return {"action": self.choose(phase, facts, allowed)}

    def choose(self, phase: str, facts: dict[str, Any], allowed: list[str] | None) -> str:
        action = self.decide(phase, facts)
        if allowed is None or action not in allowed:
            raise FlowError(f"review reactor refused {phase} effect {str(action)[:80]!r} for the observed runner")
        return action

    @staticmethod
    def _schedule(phase: str, facts: dict[str, Any], plan: Any) -> dict[str, Any]:
        keys = {"reason", "triggers", "drop_triggers"}
        if phase == "before_collect":
            keys.add("effects")
        if not isinstance(plan, dict) or plan.keys() - keys:
            raise FlowError("invalid review reactor schedule")
        reason, selected = plan.get("reason"), plan.get("triggers", [])
        dropped, effects = plan.get("drop_triggers", []), plan.get("effects", [])
        observed = {t["id"] for t in facts["triggers"]}
        if reason is not None and (not isinstance(reason, str) or not reason.strip() or len(reason) > 4096):
            raise FlowError("invalid review reactor sweep reason")
        if (
            not isinstance(selected, list)
            or (selected and not reason)
            or not isinstance(dropped, list)
            or any(not isinstance(item, str) or item not in observed for item in selected + dropped)
            or len(set(selected + dropped)) != len(selected) + len(dropped)
        ):
            raise FlowError("review reactor must select or drop distinct observed trigger IDs; selection requires a sweep")
        if phase == "before_collect" and effects not in (
            ["collect"],
            ["collect", "fire_wakes"],
            ["fire_wakes", "collect"],
        ):
            raise FlowError("review reactor must collect once and may fire wakes once")
        return {"reason": reason, "triggers": selected, "drop_triggers": dropped, "effects": effects}

    def trace(
        self, phase: str, facts: dict[str, Any], allowed: list[str] | None, outcome: dict[str, Any]
    ) -> DecisionTrace:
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
                "policy": self.policy,
            },
            separators=(",", ":"),
            allow_nan=False,
        )
        return DecisionTrace(
            REACTOR,
            self.definition_digest,
            self.definition,
            (phase,),
            "function",
            outcome.get("action") or ",".join(outcome["effects"]),
            observation,
        )
