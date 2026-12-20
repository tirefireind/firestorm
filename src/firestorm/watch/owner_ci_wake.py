"""Pinned owner CI notice selection shared by live review and effect-free replay."""

from __future__ import annotations

from functools import cache
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL

OWNER_CI_WAKE = "owner_ci_wake"
_FILENAME = "owner_ci_wake_v1.star"
_COMPAT_DIGEST = "sha256:20b2023a87388683b5fa6967d3d6fb543d56d731e72a2f0e600cb0c05ee2955e"


class OwnerCIWakePolicy:
    def __init__(self, bundle: Bundle, ref: dict[str, str]) -> None:
        self._decide = PinnedRules(bundle).policy(ref)
        self.definition = {
            "manifest_id": bundle.manifest_id,
            "ref": ref,
            "layer": bundle.manifest["modules"][ref["label"]],
        }

    @classmethod
    def bind(cls, bundle: Bundle | None, target: dict[str, Any]) -> OwnerCIWakePolicy:
        ref = target.get("decisions", {}).get(OWNER_CI_WAKE)
        if ref is None:
            return compatibility_policy()
        if ref.get("kind") not in {"function", "graph_ref"} or bundle is None:
            raise RuleError("owner_ci_wake requires a bundled decision")
        return cls(bundle, ref)

    def evaluate(self, facts: dict[str, Any]) -> dict[str, Any]:
        try:
            result = self._decide(facts)
        except RuleError as exc:
            return {"intent": None, "reason": str(exc)}
        action = result.get("action") if isinstance(result, dict) else None
        if action not in ("notify", "skip"):
            return {"intent": None, "reason": "invalid owner CI wake action"}
        ids, reason = result.get("check_ids"), result.get("reason")
        observed = {row["id"] for row in facts["checks"]}
        if (
            not isinstance(ids, list)
            or any(type(index) is not int or index not in observed for index in ids)
            or len(set(ids)) != len(ids)
            or bool(ids) != (action == "notify")
        ):
            return {"intent": None, "reason": "owner CI wake must select distinct observed check IDs for notify only"}
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 4096:
            return {"intent": None, "reason": "invalid owner CI wake reason"}
        return {"intent": {"action": action, "check_ids": ids}, "reason": reason}


@cache
def compatibility_policy() -> OwnerCIWakePolicy:
    source = (DEFS / "owner_ci_wake.star").read_text()
    if digest(source) != _COMPAT_DIGEST:
        raise RuleError("immutable owner CI wake v1 module has changed")
    label = f"{REPOSITORY_DEFS_LABEL}:{_FILENAME}"
    return OwnerCIWakePolicy(
        Bundle({"modules": {label: _COMPAT_DIGEST}}, {_COMPAT_DIGEST: source}),
        {"kind": "function", "label": label, "name": OWNER_CI_WAKE},
    )
