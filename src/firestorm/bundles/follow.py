"""Pinned follow decisions shared by live dispatch and shadow replay."""

from __future__ import annotations

import json
from dataclasses import dataclass
from functools import cached_property, lru_cache
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import record
from firestorm.bundles.stormfile import DEFS, PRELUDE
from firestorm.statechart import DecisionTrace

FOLLOW = "supervisor_follow"
AMBIENT = "prime_event_ambient"
_POLICY = "@firestorm//defs:supervision.star"
_LEGACY_LABEL = "//projects/firestorm/defs:supervision_v1.star"
_LEGACY_DIGEST = "sha256:f6cfae29cf17f8edcf553f85cb3dbc732bb0b57afc32aaa2655afa25587a82da"
_LEGACY_REF = {"kind": "function", "label": _LEGACY_LABEL, "name": "supervisor_follow_v1"}
_VALUE_STAGES = frozenset({"parent", "scope", "snapshot", "managed"})
_MERGE_FIELDS = ("mode", "open", "owned_base", "mergeable", "held", "restacking", "approved", "ci")


@dataclass(frozen=True)
class _Pin:
    bundle: Bundle
    manifest_id: str | None

    @cached_property
    def rules(self) -> PinnedRules:
        return PinnedRules(self.bundle)


@lru_cache(maxsize=1)
def legacy_follow() -> _Pin:
    # Pre-follow manifests have no slot to pin. Their compatibility revision is fixed, not
    # the current stock export. Ship this exact module on upgrades; never edit it in place.
    source = DEFS.joinpath("follow_decision.star").read_text()
    if digest(source) != _LEGACY_DIGEST:
        raise ValueError("the immutable supervisor follow v1 compatibility module has changed")
    bundle = Bundle({"modules": {_LEGACY_LABEL: _LEGACY_DIGEST}}, {_LEGACY_DIGEST: source})
    return _Pin(bundle, bundle.manifest_id)


@lru_cache(maxsize=1)
def _packaged_wake() -> _Pin:
    source = DEFS.joinpath("supervision.star").read_text()
    layer, prelude = digest(source), digest(PRELUDE)
    bundle = Bundle({"modules": {_POLICY: layer}, "prelude": prelude}, {layer: source, prelude: PRELUDE})
    return _Pin(bundle, bundle.manifest_id)


def _wake_ref(name: str) -> dict[str, str]:
    return {"kind": "graph_ref", "label": _POLICY, "name": name}


def conflict_phase(target: dict[str, Any], targets: dict[str, Any]) -> dict[str, str] | None:
    if "follow" in target.get("decisions", {}):
        return None
    rebase = targets.get((target["attr"].get("rebase_ref") or {}).get("ref"), {})
    return rebase.get("decisions", {}).get("conflict_phase")


def _legacy_effects(stage: str, result: Any) -> list[str]:
    """Decode historical function pins; typed rules select their own handoffs."""
    if stage == "observe":
        # Unselected pulls can return a raw refusal; the host does not read its fields.
        # Describe recognizable requests without imposing a new result contract here.
        effects = result.get("effects") if isinstance(result, dict) else None
        return list(effects) if isinstance(effects, (list, tuple)) and all(isinstance(e, str) for e in effects) else []
    if stage == "landing":
        return result["effects"]
    if stage == "notice" and result is not None:
        return (["close_tasks"] if result["close_tasks"] else []) + ["record_signature", "notify"]
    if stage == "intake" and result is True:
        return ["offer_restack"]
    if stage == "hold" and result:
        return ["release_hold"]
    if (stage, result) in (
        ("follow_up", "restack"),
        ("follow_up", "mend"),
        ("fetched", "prepare"),
        ("fetched", "current"),
        ("prepared", "publish"),
        ("prepared", "resolve"),
        ("prepared", "escalate"),
        ("collect", "publish"),
        ("collect", "escalate"),
    ):
        return [result]
    return []


@dataclass(frozen=True)
class FollowDecision:
    value: Any
    actions: tuple[str, ...] = ()

    def requests(self, action: str) -> bool:
        return action in self.actions

    def outcome(self) -> dict[str, Any]:
        # The journal compares intent rather than graph traversal. Use the same
        # projection for graph and historical function pins.
        return {"result": self.value, "effects": list(self.actions)}


class SupervisorFollow:
    def __init__(
        self, bundle: Bundle | None, target: dict[str, Any], conflict: dict[str, str] | None, manifest_id: str | None
    ) -> None:
        self.applied = _Pin(bundle, manifest_id) if bundle is not None else None
        self.manifest_id = manifest_id
        self.decisions = target.get("decisions", {})
        self.conflict = conflict

    def decide(self, facts: dict[str, Any]) -> tuple[FollowDecision, list[dict[str, Any]]]:
        calls = []

        def call(
            ref: dict[str, str],
            fields: dict[str, Any],
            *,
            packaged: _Pin | None = None,
            follow_stage: str | None = None,
        ) -> Any:
            pin = packaged or self.applied
            if pin is None:
                raise ValueError("a pinned follow decision requires a bundle")
            rules = pin.rules
            receipt = {
                "policy": {
                    "manifest_id": pin.manifest_id,
                    "ref": ref,
                    "layer": pin.bundle.manifest["modules"][ref["label"]],
                },
                "facts": fields,
            }
            if ref["kind"] == "graph_ref":
                args = (follow_stage, fields) if follow_stage is not None else (fields,)
                result, path = rules.traced_policy(ref)(*args)
                receipt["path"] = path
                if follow_stage is not None and follow_stage not in _VALUE_STAGES:
                    if not isinstance(result, dict) or set(result) != {"result", "actions"}:
                        raise ValueError(f"missing {follow_stage} handoff result")
                    actions = result["actions"]
                    if (
                        not isinstance(actions, list)
                        or any(type(action) is not str for action in actions)
                        or len(set(actions)) != len(actions)
                    ):
                        raise ValueError(f"invalid {follow_stage} handoff result")
                    graph = rules.native.graph(ref)
                    effects = ["follow_" + action for action in actions]
                    for action, effect in zip(actions, effects, strict=True):
                        graph.resolve_handoff(path[-1], action, effect)
                    receipt["handoffs"] = effects
            else:
                result = rules.policy(ref)(record(**fields))
            calls.append(receipt | {"result": result})
            return result

        def ambient(fields: dict[str, Any]) -> bool:
            if ref := self.decisions.get(AMBIENT):
                return call(ref, fields)
            return call(_wake_ref(AMBIENT), fields, packaged=_packaged_wake())

        stage = facts["stage"]
        if stage == AMBIENT:
            return FollowDecision(ambient({k: v for k, v in facts.items() if k != "stage"})), calls

        follow = self.decisions.get("follow")
        if follow and follow["kind"] == "graph_ref":
            result = call(follow, {k: v for k, v in facts.items() if k != "stage"}, follow_stage=stage)
            if stage in _VALUE_STAGES:
                return FollowDecision(result), calls
            value, actions = result["result"], tuple(result["actions"])
            if stage in {"observe", "landing"}:
                value = value | {"effects": list(actions)}
            if stage == "notice" and value is not None:
                if not {"record_signature", "notify"}.issubset(actions):
                    raise ValueError("a notice must record its signature and enqueue its event together")
                value = {k: v for k, v in value.items() if k != "activity"} | {
                    "ambient": ambient(value["activity"]),
                    "close_tasks": "close_tasks" in actions,
                }
            return FollowDecision(value, actions), calls

        # Applied function pins retain their original ABI and fallback semantics.
        fields = {k: v for k, v in facts.items() if k not in {"has_free_slot", "idle"}} if stage == "notice" else facts
        if follow:
            result = call(follow, fields)
        elif stage == "hold" and (ref := self.decisions.get("release_orphan_hold")):
            result = call(ref, {k: v for k, v in facts.items() if k != "stage"})
        elif stage == "prepared" and facts["lane"] == "managed" and self.conflict:
            result = call(self.conflict, {k: facts[k] for k in ("conflicts", "resolver_available")})
        else:
            if stage == "landing" and (ref := self.decisions.get("merge_phase")):
                phase = call(ref, {k: facts[k] for k in _MERGE_FIELDS})
                fields = fields | {"legacy": True, "legacy_phase": phase}
            result = call(_LEGACY_REF, fields, packaged=legacy_follow())
        if stage == "notice" and result is not None and (not follow or AMBIENT in self.decisions):
            activity = call(_wake_ref("notice_activity"), facts | {"alert": result["alert"]}, packaged=_packaged_wake())
            result = result | {"ambient": ambient(activity)}
        return FollowDecision(result, tuple(_legacy_effects(stage, result))), calls

    def trace(self, facts: dict[str, Any], decision: FollowDecision, calls: list[dict[str, Any]]) -> DecisionTrace:
        provenance = {"applied_manifest_id": self.manifest_id, "functions": [call["policy"] for call in calls]}
        definition = json.dumps(provenance, separators=(",", ":"), sort_keys=True)
        observation = json.dumps(
            {
                "version": 2,
                "arity": 1,
                "facts": facts,
                "prior_state": {},
                "additional_args": [],
                "start": None,
                "outcome": decision.outcome(),
                "policy": provenance,
                "calls": calls,
            },
            separators=(",", ":"),
            allow_nan=False,
        )
        return DecisionTrace(
            FOLLOW,
            digest(definition),
            definition,
            tuple(calls[0].get("path", [facts["stage"]])),
            "graph" if "path" in calls[0] else "function",
            ",".join(decision.actions),
            observation,
        )
