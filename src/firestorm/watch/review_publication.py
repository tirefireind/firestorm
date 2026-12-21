"""Pinned policy and durable decision receipts for review delivery, not review admission."""

from __future__ import annotations

import json
from collections.abc import Callable
from copy import copy
from functools import cache
from pathlib import Path
from typing import Any

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import Bundle, BundleError, digest, read
from firestorm.bundles.runtime import RuleError as PublicationError
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL
from firestorm.plugins.protocol import Effect, HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.statechart import DecisionTrace
from firestorm.watch.review_continuation import ContinuationPolicy

PUBLICATION = "review_publication"
# Shared contract between publication execution and both critic persistence paths.
FINISH_STATES = frozenset({"held", "stale", "dry_run", "no_verdict", "withheld", "failed", "publication_unresolved"})
CRITIC_SETTLEMENT_STATES = FINISH_STATES | {"posted", "duplicate_finding"}
# These settlements leave a director turn without a confirmed Forgejo review.
OWNER_ATTENTION_STATES = frozenset({"no_verdict", "publication_unresolved"})
_REFERENCE = {"kind": "function", "name": PUBLICATION, "label": f"{REPOSITORY_DEFS_LABEL}:review_publication_v1.star"}
_COMPAT_DIGEST = "sha256:98999101a344b03bd5a96b2661af1f9f739b343521247768effce739e550a796"


def settlement_fault(facts: dict[str, Any], effects: Any) -> str | None:
    allowed = {"answer"}
    if facts["writable"]:
        if facts["receipt_live"]:
            allowed.update(("status", "repair"))
            if facts["verdict"] == "request_changes":
                allowed.add("findings")
        elif facts["outcome"] == facts["verdict"] == "no_verdict" and not facts["acceptance"]:
            allowed.add("status")
    if (
        not isinstance(effects, list)
        or any(not isinstance(effect, str) or effect not in allowed for effect in effects)
        or len(set(effects)) != len(effects)
        or ("answer" in effects and effects[-1] != "answer")
    ):
        return "review publication requested unverified, repeated or unordered settlement effects"
    return None


class PublicationPolicy:
    def __init__(
        self,
        bundle: Bundle,
        reference: dict[str, str],
        target: dict[str, Any] | None = None,
        continuation: ContinuationPolicy | None = None,
    ) -> None:
        self.continuation = continuation
        rules = PinnedRules(bundle)
        self.evaluate = rules.traced_policy(reference)
        self.native = rules.native
        self.reference = reference
        self.target = target or {}
        self.revision = bundle.manifest_id
        self.definition = {
            "manifest_id": self.revision,
            "ref": reference,
            "layer": bundle.manifest["modules"][reference["label"]],
        }

    def post_effect(self, trace: DecisionTrace) -> Effect:
        """Check that a post plan has a host binding, without using live authority."""
        if self.reference.get("kind") == "graph_ref":
            try:
                return self.native.graph(self.reference).resolve_handoff(trace.path[-1], "post", "post_review")
            except ValueError as exc:
                raise PublicationError(str(exc)) from exc
        return PLUGINS.effects["post_review"]

    def bind_post(self, trace: DecisionTrace, forge: Any, **inputs: Any) -> Callable[[HostAccess], Any]:
        effect = self.post_effect(trace)
        if inputs.keys() != set(effect.signature.inputs):
            raise PublicationError("post_review: effect inputs do not match its signature")
        return lambda access: effect.run(access, forge, **inputs)

    def decide(self, phase: str, facts: dict[str, Any]) -> tuple[Any, DecisionTrace]:
        outcome, path = self.evaluate(phase, facts)
        definition = json.dumps(self.definition, sort_keys=True)
        action = phase
        if isinstance(outcome, dict):
            action = outcome.get("action", outcome.get("mode", "invalid"))
        elif isinstance(outcome, list):
            action = ",".join(map(str, outcome))
        trace = DecisionTrace(
            PUBLICATION,
            digest(definition),
            definition,
            tuple(path) or (phase,),
            "function",
            str(action)[:80],
            json.dumps({"version": 2, "facts": facts, "outcome": outcome, "policy": self.definition}, allow_nan=False),
        )
        return outcome, trace


def bind(bundle: Bundle, target: dict[str, Any]) -> PublicationPolicy:
    ref = target.get("attr", {}).get(PUBLICATION)
    if ref:
        return PublicationPolicy(bundle, ref, target, ContinuationPolicy.bind(bundle, target))
    # Only the function comes from the compatibility bundle. Receipts still
    # belong to the applied target, without mutating the shared fallback.
    policy = copy(compatibility_policy())
    policy.target = target
    policy.continuation = ContinuationPolicy.bind(bundle, target)
    return policy


def load(instance: Path, revision: str, watch_id: str) -> PublicationPolicy:
    try:
        bundle = read(instance / "bundles" / revision.removeprefix("sha256:"))
    except (OSError, BundleError) as exc:
        raise PublicationError(f"cannot load pinned review publication bundle {revision}: {exc}") from exc
    if bundle.manifest_id != revision:
        raise PublicationError("review publication bundle does not match its recorded revision")
    target = next(bundle.named_targets(watch_id), None)
    if target is None:
        raise PublicationError(f"pinned review publication bundle has no target {watch_id}")
    return bind(bundle, target)


@cache
def compatibility_policy() -> PublicationPolicy:
    text = (DEFS / "review_publication.star").read_text()
    if digest(text) != _COMPAT_DIGEST:
        raise PublicationError("immutable review publication v1 module has changed")
    return PublicationPolicy(
        Bundle({"modules": {_REFERENCE["label"]: _COMPAT_DIGEST}}, {_COMPAT_DIGEST: text}), _REFERENCE
    )
