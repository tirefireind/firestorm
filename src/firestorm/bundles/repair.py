"""Pinned repair decisions and bound host handoffs, shared by dispatch and replay."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import cache, cached_property
from pathlib import Path
from typing import Any

import starlark as sl

from firestorm.bundles.editing import bundle
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest, write
from firestorm.bundles.runtime import record
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL, STARLARK_DIALECT

log = logging.getLogger(__name__)
LABEL = f"{REPOSITORY_DEFS_LABEL}:review_repair.star"
DEFAULT_VERDICT = {"kind": "function", "label": LABEL, "name": "on_verdict"}
DEFAULT_STEP = {**DEFAULT_VERDICT, "name": "repair_step"}
DEFAULT_ARBITRATOR = {
    "kind": "function",
    "label": f"{REPOSITORY_DEFS_LABEL}:repair_arbitration.star",
    "name": "arbitrate_offers",
}


# The pre-repair-step publication recorded the source digest rather than a manifest.
LEGACY_VERDICT_REVISION = "sha256:2e719d71df984d649cd26cb083667abd40f606e4eed41d0ef428dd6e0634dbd2"


_FROZEN_SOURCES = {
    "review_repair.star": "sha256:7a2933db0d9e39f5eb1c0fd14285d7d5240f31251ea9f6df582fbd583fcbf80d",
    "repair_arbitration.star": "sha256:46bf2d4b44759915553b9238ba1236c83516e318ee039290426c5affe7d5e8fa",
}
_GRAPH_LABEL = "@firestorm//defs:review_rules.star"
_FROZEN_GRAPH = "sha256:2ffb34e84bbc3d22f12be6bd97823b73772ad27302aec37839adf5dfbd9ebe5d"
_FROZEN_PRELUDE = "sha256:9ce763df497fb93eee06b7e256a393039424a271245bdda96bc3c8ae25b3eeef"


@cache
def installed_policy() -> Bundle:
    """Build the historical fallback manifest from the digest-checked stock sources."""
    sources = {}
    for filename, expected in _FROZEN_SOURCES.items():
        text = (DEFS / filename).read_text()
        if digest(text) != expected:
            raise ValueError(f"Frozen repair module {filename} changed")
        sources[f"{REPOSITORY_DEFS_LABEL}:{filename}"] = text
    layers = {digest(text): text for text in sources.values()}
    return Bundle(
        {
            "layers": sorted(layers),
            "modules": {label: digest(text) for label, text in sources.items()},
            "flowsets": [],
            "secrets": [],
        },
        layers,
    )


def pin_fallback(instance: Path) -> str:
    """Persist the packaged policy before recording a binding or repair that uses it."""
    snapshot = installed_policy()
    revision = snapshot.manifest_id
    directory = instance / "bundles" / revision.removeprefix("sha256:")
    if not (directory / "manifest.json").is_file():
        write(snapshot, directory)
    return revision


def offer_identity(bundle: Bundle, reference: dict[str, str]) -> tuple:
    """Group equal executable policies across manifests, including transitive loads."""
    manifest = bundle.manifest
    layers = {}
    pending = [reference["label"]]
    while pending:
        label = pending.pop()
        if label in layers:
            continue
        layer = layers[label] = manifest["modules"][label]
        try:
            parsed = sl.parse(label, bundle.layers[layer], dialect=STARLARK_DIALECT)
        except sl.StarlarkError as exc:
            raise ValueError(f"Could not read repair policy module {label}: {exc}") from exc
        pending.extend(load.module_id for load in parsed.loads())
    return (
        reference["kind"],
        reference["name"],
        manifest.get("prelude"),
        manifest.get("machine_prelude"),
        tuple(sorted(layers.items())),
    )


def pinned_bundle(instance: Path, revision: str) -> Bundle:
    pinned = bundle(instance, revision)
    if pinned.manifest_id != revision:
        raise ValueError("Owner repair policy bundle does not match the recorded revision")
    return pinned


# The bound consumer decides which effect a value requests. To use that value
# for mutation, the evaluated node must declare that exact handoff.
_HANDOFFS = {
    "verdict": {"enqueue_repair": "repair_enqueue", "escalate_consultation": "repair_consult_owner"},
    "arbitration": {"select": "repair_select_offer"},
    "budget": {"escalate": "repair_open_circuit"},
    "conflict": {"route": "repair_route_conflict"},
    "resume": {"route": "repair_resume", "discard": "repair_discard_resumption"},
    "validation_result": {"finish": "repair_finish_validation"},
    "publisher": {"inspect": "repair_inspect", "defer": "repair_defer"},
    "pickup": {"send": "repair_send", "defer": "repair_defer"},
    "delivery_result": {"settle": "repair_settle", "retry": "repair_retry", "escalate": "repair_open_circuit"},
    "offer": {
        "start": "repair_start",
        "reopen": "repair_reopen_owner",
        "wake": "repair_wake_owner",
        "escalate": "repair_escalate_offer",
    },
}


def _action(phase: str, value: Any) -> str | None:
    if phase == "arbitration":
        return "select" if type(value) is int else None
    if isinstance(value, dict):
        if phase in ("budget", "delivery_result"):
            return "escalate"
        value = value.get("action")
    if isinstance(value, str):
        return "route" if phase == "conflict" else value
    return None


@dataclass(frozen=True)
class RepairPolicy:
    """A pinned policy; evaluated handoffs convey intent, never grant host access."""

    bundle: Bundle
    reference: dict[str, str]
    slot: str
    historical: bool = True

    @cached_property
    def revision(self) -> str:
        return self.bundle.manifest_id

    @cached_property
    def _rules(self) -> PinnedRules:
        return PinnedRules(self.bundle)

    @cached_property
    def requires_handoff(self) -> bool:
        if not self.historical:
            return True
        if self.reference["kind"] == "function":
            return False
        # The first typed stock export was a value-only graph. Keep that exact
        # pinned program working, not arbitrary graphs with missing handoffs.
        manifest = self.bundle.manifest
        label, name = self.reference["label"], self.reference["name"]
        frozen_name = {"verdict": "on_verdict", "step": "repair_step", "arbitration": "arbitrate_offers"}[self.slot]
        return not (
            name == frozen_name
            and label == _GRAPH_LABEL
            and manifest.get("prelude") == _FROZEN_PRELUDE
            and manifest["modules"].get(label) == _FROZEN_GRAPH
            and all(
                manifest["modules"].get(f"@firestorm//defs:{file}") == layer for file, layer in _FROZEN_SOURCES.items()
            )
        )

    def __call__(self, *args: Any) -> Any:
        if not self.requires_handoff:
            return self._rules.policy(self.reference)(*args)
        if self.reference["kind"] != "graph_ref":
            raise ValueError("Repair candidate requires a typed handoff")
        phase = args[0] if self.slot == "step" else self.slot
        value, path = self._rules.traced_policy(self.reference)(*args)
        action = _action(phase, value)
        if action and (effect := _HANDOFFS.get(phase, {}).get(action)):
            self._rules.native.graph(self.reference).resolve_handoff(path[-1], action, effect)
        return value


def decide_repair(facts: dict[str, Any], policy: Any = None) -> dict[str, Any]:
    """Evaluate the effect and fence it to the exact owner, PR and head in the input."""
    args = record(**facts)
    result = (policy or RepairPolicy(installed_policy(), DEFAULT_VERDICT, "verdict"))(args)
    if not isinstance(result, dict) or "action" not in result:
        raise ValueError("on_verdict must return a repair decision map")
    action = result["action"]
    if action == "ignore" and result.keys() == {"action"}:
        return result
    if not facts["owner_job_id"] or result.get("job_id") != facts["owner_job_id"] or result.get("pr") != facts["pr"]:
        raise ValueError("on_verdict may only act on the reviewed PR and its recorded owner")
    if action == "enqueue_repair":
        prompt = result.get("prompt")
        if (
            result.keys() == {"action", "job_id", "pr", "branch", "prompt"}
            and result["branch"] == facts["head_ref"]
            and isinstance(prompt, str)
            and prompt.strip()
            and len(prompt) <= 32768
        ):
            return result
    if action == "escalate_consultation":
        reason = result.get("reason")
        if (
            result.keys() == {"action", "job_id", "pr", "reason"}
            and isinstance(reason, str)
            and reason.strip()
            and len(reason) <= 4000
        ):
            return result
    raise ValueError("on_verdict returned an invalid repair effect")


def choose_offer(policy: RepairPolicy, facts: dict[str, Any]) -> int | None:
    choice = policy(record(**facts))
    return choice if type(choice) is int and any(offer["queue_index"] == choice for offer in facts["offers"]) else None


def pickup_intent(policy: Any, facts: dict[str, Any]) -> str:
    intent = step(policy, "pickup", **facts)
    return intent if intent in ("send", "wait", "defer") else "invalid"


def delivery_intent(policy: RepairPolicy | None, facts: dict[str, Any]) -> Any:
    intent = step(policy, "delivery_result", **facts)
    if (
        policy is not None
        and policy.requires_handoff
        and intent not in ("settle", "retry")
        and not isinstance(intent, dict)
    ):
        return "invalid"
    return intent


def step(policy: Any, phase: str, /, **facts: Any) -> Any:
    if policy is None:
        policy = RepairPolicy(installed_policy(), DEFAULT_STEP, "step")
    try:
        return policy(phase, record(**facts))
    except ValueError:
        log.exception("Owner repair policy refused phase %s", phase)
        return None
