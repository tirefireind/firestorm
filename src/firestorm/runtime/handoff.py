"""The launch contract for a fresh, two-phase Pi activation."""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from typing import Literal

from firestorm.chat_models import EFFORT_LEVELS


@dataclass(frozen=True, slots=True)
class PhaseHandoff:
    mode: Literal["first_write", "plan"]
    target_provider: str
    target_model: str
    target_thinking: str | None
    continuation_prompt: str
    rewrite_opening_user: str | None = None
    phase1_tools: tuple[str, ...] | None = None
    phase1_readonly_workspace: bool = False

    def __post_init__(self) -> None:
        if self.mode not in ("first_write", "plan"):
            raise ValueError("invalid phase handoff mode")
        for value in (self.target_provider, self.target_model):
            if not isinstance(value, str) or not re.fullmatch(r"[^\s\x00-\x1f\x7f]+", value) or value.startswith("-"):
                raise ValueError("phase handoff requires a target provider and model")
        if self.target_thinking is not None and self.target_thinking not in tuple(EFFORT_LEVELS):
            raise ValueError("invalid phase handoff thinking level")
        prompts = (self.continuation_prompt,)
        if self.rewrite_opening_user is not None:
            prompts += (self.rewrite_opening_user,)
        if any(not isinstance(value, str) or not value.strip() or "\0" in value for value in prompts):
            raise ValueError("phase handoff prompts must be nonempty text")
        tools = self.phase1_tools
        if tools is not None and (
            not isinstance(tools, tuple)
            or any(not isinstance(tool, str) or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_-]*", tool) for tool in tools)
            or len(set(tools)) != len(tools)
        ):
            raise ValueError("phase handoff tools must be distinct, exact tool names")
        if type(self.phase1_readonly_workspace) is not bool:
            raise ValueError("phase handoff read-only workspace must be a boolean")
        if self.mode == "first_write" and (tools is not None or self.phase1_readonly_workspace):
            raise ValueError("first_write uses the activation's normal tools and workspace")

    def to_json(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @classmethod
    def from_json(cls, text: str) -> PhaseHandoff:
        def unique_fields(pairs):
            fields = dict(pairs)
            if len(fields) != len(pairs):
                raise ValueError("duplicate phase handoff field")
            return fields

        fields = json.loads(text, object_pairs_hook=unique_fields)
        if not isinstance(fields, dict):
            raise ValueError("phase handoff must be an object")
        if isinstance(fields.get("phase1_tools"), list):
            fields["phase1_tools"] = tuple(fields["phase1_tools"])
        try:
            return cls(**fields)
        except TypeError as exc:
            raise ValueError("unknown or missing phase handoff fields") from exc

    def validate_launch(
        self,
        *,
        continuing: bool,
        start_idle: bool,
        canonical_workspace: bool,
        unsandboxed: bool,
        filesystem: str,
    ) -> None:
        if continuing or start_idle or canonical_workspace:
            raise ValueError("phase handoff requires a fresh, prompted activation without a canonical workspace")
        source_checkout = filesystem in {"source_read_only", "source_writable"}
        if not (unsandboxed or source_checkout or filesystem == "room_writable"):
            raise ValueError("phase handoff requires a writable executor checkout")
        if self.phase1_readonly_workspace and (unsandboxed or not source_checkout):
            raise ValueError("phase handoff read-only workspace requires a sandboxed source worktree")


def validate_handoff_tools(handoff: PhaseHandoff, normal_tools: set[str]) -> None:
    if handoff.phase1_tools is not None and not set(handoff.phase1_tools) <= normal_tools:
        raise ValueError("phase handoff tools must be a subset of the activation's normal tools")
