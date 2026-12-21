"""Installed attachment policy; attachment is a prerequisite, never a scope or execution grant."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from importlib.resources import files
from types import MappingProxyType
from typing import Any, Literal, get_args

from firestorm.plugins.saved import ATTACHMENT_ACTION_IDS, adapter
from firestorm.plugins.values import valid_key

Gate = Literal["task_dispatch", "managed_pull", "topic_catch_up"]


def _keys(value: Any) -> bool:
    return isinstance(value, list) and all(valid_key(key) for key in value) and len(set(value)) == len(value)


@dataclass(frozen=True)
class AttachmentCapability:
    rule: str
    action: str
    saved: bool
    default: bool | str
    takes: tuple[str, ...]
    may: tuple[str, ...]
    does: str
    attached_message: str


@dataclass(frozen=True)
class AttachmentPolicy:
    capabilities: Mapping[str, AttachmentCapability]
    gates: Mapping[Gate, tuple[str, ...]]
    action_requirements: Mapping[str, str]

    @classmethod
    def load(cls, data: Any) -> AttachmentPolicy:
        if not isinstance(data, dict) or set(data) != {"capabilities", "gates"}:
            raise ValueError("invalid installed attachment policy")
        entries = data["capabilities"]
        if not isinstance(entries, dict) or tuple(entries) != tuple(ATTACHMENT_ACTION_IDS):
            raise ValueError("installed attachment capabilities must match the saved protocol in order")
        capabilities = {}
        actions = set()
        for key, row in entries.items():
            try:
                spec = AttachmentCapability(action=ATTACHMENT_ACTION_IDS[key], **row)
            except TypeError as exc:
                raise ValueError(f"invalid installed attachment fields for {key}") from exc
            if (
                not valid_key(spec.rule)
                or adapter({"rule": spec.rule}) != key
                or not valid_key(spec.action)
                or spec.action in actions
                or type(spec.saved) is not bool
                or not (type(spec.default) is bool or valid_key(spec.default))
                or (not spec.saved and spec.default is not False)
                or not _keys(spec.takes)
                or not _keys(spec.may)
                or set(spec.takes) & set(spec.may)
                or not all(isinstance(text, str) and text.strip() for text in (spec.does, spec.attached_message))
            ):
                raise ValueError(f"invalid installed attachment capability {key}")
            capabilities[key] = replace(spec, takes=tuple(spec.takes), may=tuple(spec.may))
            actions.add(spec.action)
        saved = {key for key, spec in capabilities.items() if spec.saved}
        gates = data["gates"]
        if not isinstance(gates, dict) or set(gates) != set(get_args(Gate)):
            raise ValueError("installed attachment policy must declare every gate")
        for gate, needs in gates.items():
            if not _keys(needs) or not needs or not saved.issuperset(needs):
                raise ValueError(f"invalid installed attachment requirements for {gate}")
        return cls(
            MappingProxyType(capabilities),
            MappingProxyType({gate: tuple(needs) for gate, needs in gates.items()}),
            MappingProxyType({spec.action: key for key, spec in capabilities.items() if spec.saved}),
        )

    @property
    def saved(self) -> tuple[str, ...]:
        return tuple(key for key, spec in self.capabilities.items() if spec.saved)

    def defaults(self, options: Mapping[str, Any]) -> tuple[str, ...]:
        return tuple(
            key
            for key, spec in self.capabilities.items()
            if spec.default is True or (isinstance(spec.default, str) and spec.default in options)
        )

    def allows(self, gate: Gate, attached: tuple[str, ...]) -> bool:
        return all(key in attached for key in self.gates[gate])

    def detached_fields(self, refs: Mapping[str, str], selected: tuple[str, ...] | None) -> tuple[str, ...]:
        """Mask declared optional references only when the caller supplies a selection."""
        return () if selected is None else tuple(field for field, key in refs.items() if key not in selected)


ATTACHMENT_POLICY = AttachmentPolicy.load(
    json.loads(files("firestorm_starlark").joinpath("host/attachment_policy.json").read_text())
)
