"""The pure supervisor follow ABI shared by live dispatch and shadow replay."""

from __future__ import annotations

import json
from functools import cached_property, lru_cache
from typing import Any

from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import FlowHost, record
from firestorm.bundles.stormfile import DEFS
from firestorm.statechart import DecisionTrace

FOLLOW = "supervisor_follow"
SUPERVISION = "@firestorm//defs:supervision.star"
_LEGACY_LABEL = "//projects/firestorm/defs:supervision_v1.star"
_LEGACY_DIGEST = "sha256:f6cfae29cf17f8edcf553f85cb3dbc732bb0b57afc32aaa2655afa25587a82da"
_LEGACY_REF = {"kind": "function", "label": _LEGACY_LABEL, "name": "supervisor_follow_v1"}
_MERGE_FIELDS = ("mode", "open", "owned_base", "mergeable", "held", "restacking", "approved", "ci")


@lru_cache(maxsize=1)
def legacy_follow() -> tuple[Bundle, FlowHost]:
    # Pre-follow manifests have no slot to pin. Their compatibility revision is fixed, not
    # the current stock export. Ship this exact module on upgrades; never edit it in place.
    source = DEFS.joinpath("follow_decision.star").read_text()
    if digest(source) != _LEGACY_DIGEST:
        raise ValueError("the immutable supervisor follow v1 compatibility module has changed")
    bundle = Bundle({"modules": {_LEGACY_LABEL: _LEGACY_DIGEST}}, {_LEGACY_DIGEST: source})
    return bundle, FlowHost(bundle)


@lru_cache(maxsize=1)
def packaged_supervision() -> tuple[Bundle, FlowHost]:
    # Ship the existing ambient wake fallback alongside the frozen follow adapter.
    legacy, _ = legacy_follow()
    source = DEFS.joinpath("supervision.star").read_text()
    layer = digest(source)
    modules = {"@firestorm//defs:follow_decision.star": _LEGACY_DIGEST, SUPERVISION: layer}
    bundle = Bundle({"modules": modules}, legacy.layers | {layer: source})
    return bundle, FlowHost(bundle)


def conflict_phase(target: dict[str, Any], targets: dict[str, Any]) -> dict[str, str] | None:
    if "follow" in target.get("decisions", {}):
        return None
    rebase = targets.get((target["attr"].get("rebase_ref") or {}).get("ref"), {})
    return rebase.get("decisions", {}).get("conflict_phase")


def _effects(stage: str, result: Any) -> list[str]:
    """Describe the existing return ABI, not whether the host will authorize a request."""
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


class SupervisorFollow:
    def __init__(
        self, bundle: Bundle | None, target: dict[str, Any], conflict: dict[str, str] | None, manifest_id: str | None
    ) -> None:
        self.bundle = bundle
        self.manifest_id = manifest_id
        self.decisions = target.get("decisions", {})
        self.conflict = conflict

    @cached_property
    def host(self) -> FlowHost:
        if self.bundle is None:
            raise ValueError("a pinned supervisor follow hook requires a bundle")
        return FlowHost(self.bundle)

    def decide(self, facts: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        calls = []

        def call(ref: dict[str, str], fields: dict[str, Any], *, fallback: str | None = None) -> Any:
            if fallback:
                bundle, host = legacy_follow() if fallback == "legacy" else packaged_supervision()
                pin = bundle.manifest_id
            else:
                bundle, host, pin = self.bundle, self.host, self.manifest_id
                assert bundle is not None
            result = host.call(ref, record(**fields))
            calls.append(
                {
                    "policy": {"manifest_id": pin, "ref": ref, "layer": bundle.manifest["modules"][ref["label"]]},
                    "facts": fields,
                    "result": result,
                }
            )
            return result

        stage = facts["stage"]
        fields = {k: v for k, v in facts.items() if k not in {"has_free_slot", "idle"}} if stage == "notice" else facts
        follow = self.decisions.get("follow")
        if follow:
            result = call(follow, fields)
        elif stage == "hold" and (ref := self.decisions.get("release_orphan_hold")):
            result = call(ref, {k: v for k, v in facts.items() if k != "stage"})
        elif stage == "prepared" and facts["lane"] == "managed" and self.conflict:
            result = call(self.conflict, {k: facts[k] for k in ("conflicts", "resolver_available")})
        else:
            effective = fields
            if stage == "landing" and (ref := self.decisions.get("merge_phase")):
                phase = call(ref, {k: facts[k] for k in _MERGE_FIELDS})
                effective = fields | {"legacy": True, "legacy_phase": phase}
            result = call(_LEGACY_REF, effective, fallback="legacy")
        if stage == "notice" and result is not None and (not follow or "prime_event_ambient" in self.decisions):
            # Keep the independently pinned prime wake hook and its original facts schema.
            activity = call(
                {"kind": "function", "label": SUPERVISION, "name": "notice_activity"},
                {"has_free_slot": False, "idle": False} | facts | {"alert": result["alert"]},
                fallback="packaged",
            )
            ambient = self.decisions.get("prime_event_ambient")
            treated_as_ambient = call(ambient, activity) if ambient else call(
                {"kind": "function", "label": SUPERVISION, "name": "prime_event_ambient"}, activity,
                fallback="packaged",
            )
            result = result | {"ambient": treated_as_ambient}
        return {"result": result, "effects": _effects(stage, result)}, calls

    def trace(self, facts: dict[str, Any], outcome: dict[str, Any], calls: list[dict[str, Any]]) -> DecisionTrace:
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
                "outcome": outcome,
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
            (facts["stage"],),
            "function",
            ",".join(outcome["effects"]),
            observation,
        )
