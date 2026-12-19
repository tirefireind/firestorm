"""Pinned decision functions for the classical owner repair lifecycle."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from functools import cache, partial
from pathlib import Path
from typing import Any

import starlark as sl

from firestorm.bundles.editing import bundle
from firestorm.bundles.manifest import Bundle, digest, write
from firestorm.bundles.runtime import FlowError, FlowHost, record
from firestorm.bundles.stormfile import DEFS, REPOSITORY_DEFS_LABEL, STARLARK_DIALECT

log = logging.getLogger(__name__)
LABEL = f"{REPOSITORY_DEFS_LABEL}:review_repair.star"
DEFAULT_VERDICT = {"kind": "function", "label": LABEL, "name": "on_verdict"}
DEFAULT_STEP = {**DEFAULT_VERDICT, "name": "repair_step"}
DEFAULT_ARBITRATOR = {
    "kind": "function", "label": f"{REPOSITORY_DEFS_LABEL}:repair_arbitration.star", "name": "arbitrate_offers",
}


# The pre-repair-step publication recorded the source digest rather than a manifest.
LEGACY_VERDICT_REVISION = "sha256:2e719d71df984d649cd26cb083667abd40f606e4eed41d0ef428dd6e0634dbd2"


@cache
def installed_policy() -> tuple[FlowHost, Bundle]:
    """Build the historical fallback manifest from the single, digest-checked stock source."""
    sources = {}
    for label, filename, expected in (
        (LABEL, "review_repair.star", "7a2933db0d9e39f5eb1c0fd14285d7d5240f31251ea9f6df582fbd583fcbf80d"),
        (DEFAULT_ARBITRATOR["label"], "repair_arbitration.star", "46bf2d4b44759915553b9238ba1236c83516e318ee039290426c5affe7d5e8fa"),
    ):
        text = (DEFS / filename).read_text()
        if digest(text) != f"sha256:{expected}":
            raise FlowError(f"Compatibility repair module {filename} changed")
        sources[label] = text
    layers = {digest(text): text for text in sources.values()}
    snapshot = Bundle({
        "layers": sorted(layers), "modules": {label: digest(text) for label, text in sources.items()},
        "flowsets": [], "secrets": [],
    }, layers)
    return FlowHost(snapshot), snapshot


def pin_fallback(instance: Path) -> str:
    """Persist the packaged policy before recording a binding or repair that uses it."""
    _, snapshot = installed_policy()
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
            raise FlowError(f"Could not read repair policy module {label}: {exc}") from exc
        pending.extend(load.module_id for load in parsed.loads())
    return reference["name"], manifest.get("prelude"), manifest.get("machine_prelude"), tuple(sorted(layers.items()))


def pinned_bundle(instance: Path, revision: str) -> Bundle:
    pinned = bundle(instance, revision)
    if pinned.manifest_id != revision:
        raise FlowError("Owner repair policy bundle does not match the recorded revision")
    return pinned


def bind_step(bundle: Bundle, reference: dict[str, str]):
    return partial(FlowHost(bundle).call, reference)


@dataclass(frozen=True)
class RepairPolicy:
    """A callable repair step with the provenance needed at the delivery boundary."""

    revision: str
    reference: dict[str, str]
    call: Any

    def __call__(self, phase: str, facts: Any) -> Any:
        return self.call(phase, facts)


def pickup_intent(policy: Any, facts: dict[str, Any]) -> str:
    intent = step(policy, "pickup", **facts)
    return intent if intent in ("send", "wait", "defer") else "invalid"


def step(policy: Any, phase: str, /, **facts: Any) -> Any:
    if policy is None:
        policy = partial(installed_policy()[0].call, DEFAULT_STEP)
    try:
        return policy(phase, record(**facts))
    except FlowError:
        log.exception("Owner repair policy refused phase %s", phase)
        return None
