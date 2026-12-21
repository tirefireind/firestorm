"""Interpret saved bundle and source IDs without rewriting their immutable manifests."""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from importlib.resources import files
from types import MappingProxyType
from typing import Any


@dataclass(frozen=True)
class SavedTarget:
    overlay: str = ""
    source_kinds: tuple[str, ...] = ()
    standing: tuple[str, ...] = ()
    template: bool = False
    slot_path: tuple[str, ...] = ()
    attachments: Mapping[str, str] = field(default_factory=dict)
    inspection_contract: str = ""


_DATA = json.loads(files("firestorm_starlark").joinpath("host/saved_bindings.json").read_text())
# Immutable IDs used by the command queue and saved allocation limits, not session classes.
ASSIGNMENT_ACTION_IDS = tuple(_DATA["assignment_wire"]["actions"])
ASSIGNMENT_BUCKET_KEYS = tuple(_DATA["assignment_wire"]["buckets"])
ATTACHMENT_ACTION_IDS = MappingProxyType(_DATA["attachment_wire"])
# The saved session and compute-cost key is also the dispatch case kind for both scout paths.
SEARCH = "search"
# The one actor class addressed by the historical audit rule's binding.
(EFFICACY_AUDIT_BINDING_CLASS,) = _DATA["rules"][_DATA["efficacy_audit_rule"]]["roles"]
# Ordered display links, not the invocation's optional attachment selectors or the full graph edges.
INSPECTION_CONTRACT_REFS = tuple(_DATA["inspection_contract_refs"])
_SESSION_RESULTS = MappingProxyType(_DATA["session_results"])
_TARGETS = {
    key: SavedTarget(
        overlay=value.get("overlay", ""),
        source_kinds=tuple(value.get("source_kinds", ())),
        standing=tuple(value.get("standing", ())),
        template=value.get("template", False),
        slot_path=tuple(value.get("slot_path", ())),
        attachments=MappingProxyType(value.get("attachments", {})),
        inspection_contract=value.get("inspection_contract", ""),
    )
    for key, value in _DATA["targets"].items()
}
_SOURCE_SESSIONS = MappingProxyType({kind: tuple(sessions) for kind, sessions in _DATA["sources"].items()})


def session_result_kind(session_class: str | None) -> str | None:
    """The saved result shape for a class; this lookup grants no submission authority."""
    return _SESSION_RESULTS.get(session_class)


def source_sessions(kind: str) -> tuple[str, ...]:
    return _SOURCE_SESSIONS[kind]


def source_kinds() -> tuple[str, ...]:
    return tuple(_SOURCE_SESSIONS)


def adapter(target: Mapping[str, Any]) -> str | None:
    """The historical selector, including inference for pre-declaration bundles."""
    if "adapter" in target or "roles" in target:
        return target.get("adapter")
    return _DATA["rules"].get(target.get("rule"), {}).get("adapter")


def target_binding(target: Mapping[str, Any], *, infer: bool = True) -> SavedTarget:
    selector = adapter(target) if infer else target.get("adapter")
    return _TARGETS.get(selector, SavedTarget())


def attachment_fields(target: Mapping[str, Any]) -> dict[str, str]:
    """Pins may declare extra selectors, but the host's established slots keep their meaning."""
    return {**target.get("attachments", {}), **target_binding(target).attachments}


def attachment_ref(target: Mapping[str, Any], capability: str) -> str | None:
    """Read a host-recognized attachment slot from the (possibly masked) target."""
    for field_name, key in target_binding(target).attachments.items():
        if key == capability:
            return (target["attr"].get(field_name) or {}).get("ref")
    return None


def actor_paths(target: Mapping[str, Any]) -> Mapping[str, list[str]]:
    return target.get("roles", _DATA["rules"].get(target["rule"], {}).get("roles", {}))
