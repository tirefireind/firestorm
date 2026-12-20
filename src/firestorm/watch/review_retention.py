"""Bind the same discretionary retention function for live use and offline replay."""

from __future__ import annotations

from functools import cache, lru_cache
from pathlib import Path
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, BundleError, digest, read
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL

RETENTION = "review_retention"
CIRCUIT = "review_repair_circuit_open"
DEFER_REASONS = {"circuit_paused": CIRCUIT, "human_hold": "publication_held", "wip": "review_no_longer_eligible"}


class RetentionPolicy:
    def __init__(self, bundle: Bundle, ref: dict[str, str], target: dict[str, Any], revision: str | None) -> None:
        self._decide = PinnedRules(bundle).policy(ref)
        self.target = target
        self.definition = {"manifest_id": revision, "ref": ref, "layer": bundle.manifest["modules"][ref["label"]]}

    @classmethod
    def bind(cls, bundle: Bundle | None, target: dict[str, Any]) -> RetentionPolicy:
        revision = bundle.manifest_id if bundle else None
        ref = target.get("attr", {}).get(RETENTION)
        if ref is None:
            bundle, ref = _default_module()
        if bundle is None or ref.get("kind") not in {"function", "graph_ref"} or ref.get("label") not in bundle.manifest["modules"]:
            raise RuleError("review_retention requires a bundled decision")
        return cls(bundle, ref, target, revision)

    def evaluate(self, facts: dict[str, Any]) -> dict[str, Any]:
        try:
            result = self._decide(facts)
        except RuleError as exc:
            return {"action": "refused", "reason": str(exc)}
        action = result.get("action") if isinstance(result, dict) else None
        reason = result.get("reason") if isinstance(result, dict) else None
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 4096:
            return {"action": "refused", "reason": "review_retention requires a nonempty reason"}
        if action == "retain" or (
            action == "retire" and any(facts[flag] and reason == code for flag, code in DEFER_REASONS.items())
        ):
            return {"action": action, "reason": reason}
        return {"action": "refused", "reason": "review_retention may retire only for an observed deferral"}


@cache
def _default_module() -> tuple[Bundle, dict[str, str]]:
    # Historic pins predate this slot. Use the shipped stock decision, never the
    # currently applied target, and record the stock layer supplying that decision.
    filename = "review_retention.star"
    source = (DEFS / filename).read_text()
    layer = digest(source)
    label = f"{REPOSITORY_DEFS_LABEL}:{filename}"
    return Bundle({"modules": {label: layer}}, {layer: source}), {"kind": "function", "label": label, "name": RETENTION}


@lru_cache(maxsize=16)
def load(instance: Path, revision: str | None, watch_id: str) -> RetentionPolicy:
    if not revision:
        return RetentionPolicy.bind(None, {})
    try:
        bundle = read(instance / "bundles" / revision.removeprefix("sha256:"))
    except (OSError, BundleError) as exc:
        raise RuleError(f"cannot load pinned review retention bundle {revision}: {exc}") from exc
    if bundle.manifest_id != revision:
        raise RuleError("review retention bundle does not match its recorded revision")
    target = next(
        (flow for fs in bundle.manifest["flowsets"] for flow in fs["flows"] if flow["name"] == watch_id), None
    )
    if target is None:
        raise RuleError(f"pinned review retention bundle has no target {watch_id}")
    return RetentionPolicy.bind(bundle, target)
