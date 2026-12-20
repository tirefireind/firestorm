"""Small public activity projection from live Pi events and durable milestones."""

from __future__ import annotations

import re
from typing import Any

ACTIVITY_EVENTS = (
    "runner_started",
    "runner_ready",
    "command_intent",
    "agent_start",
    "turn_start",
    "message_start",
    "message_update",
    "message_end",
    "tool_execution_start",
    "tool_execution_update",
    "tool_execution_end",
    "agent_end",
    "agent_settled",
    "auto_retry_start",
    "compaction_start",
    "compaction_end",
    "auto_compaction_started",
    "auto_compaction_finished",
    "pi_process_exited",
    "rpc_protocol_error",
)


WORKING_PHASES = frozenset({"starting", "active", "waiting", "thinking", "responding", "tool"})

# Highest-priority phase first, for a sidebar row that represents several agents.
SIDEBAR_PHASE_LABELS = {
    "tool": "Working",
    "model": "Model working",
    "active": "Working",
    "hibernation_blocked": "Hibernation blocked",
    "idle": "Live & idle",
    "paused": "Paused",
    "failed": "Runner error",
    "unknown": "Unknown",
}


def sidebar_activity(activity: dict[str, str]) -> dict[str, str]:
    """Collapse detailed runner phases to the sidebar's small set of badges."""
    phase = activity["phase"]
    if phase == "idle" and (blocker := activity.get("hibernation_blocker")):
        return {"phase": "hibernation_blocked", "label": SIDEBAR_PHASE_LABELS["hibernation_blocked"], "detail": blocker}
    if phase in {"waiting", "thinking", "responding"}:
        phase = "model"
    elif phase in {"starting", "retrying", "compacting"}:
        phase = "active"
    elif phase.startswith("waiting_"):
        phase = "idle"  # The agent is settled, waiting for a decision or reply.
    elif phase not in SIDEBAR_PHASE_LABELS:
        phase = "unknown"
    return {"phase": phase, "label": SIDEBAR_PHASE_LABELS[phase], "detail": activity["label"]}


def activity_for_event(event: dict[str, Any]) -> dict[str, str] | None:
    kind = event.get("type")
    if kind == "runner_started":
        return {"phase": "starting", "label": "Starting Pi"}
    if kind == "runner_ready":
        return {"phase": "idle", "label": "Ready"}
    if kind == "command_intent":
        return {"phase": "starting", "label": "Sending request"}
    if kind == "agent_start":
        return {"phase": "active", "label": "Request active"}
    if kind == "turn_start":
        return {"phase": "waiting", "label": "Waiting for model…"}
    if kind == "message_start":
        role = event.get("message", {}).get("role") if isinstance(event.get("message"), dict) else None
        return {"phase": "waiting", "label": "Waiting for model…"} if role == "assistant" else None
    if kind == "message_update":
        update = event.get("assistantMessageEvent")
        subtype = update.get("type") if isinstance(update, dict) else None
        if subtype in {"thinking_start", "thinking_delta"}:
            return {"phase": "thinking", "label": "Thinking"}
        if subtype in {"text_start", "text_delta"}:
            return {"phase": "responding", "label": "Responding"}
        if subtype in {"toolcall_start", "toolcall_delta"}:
            return {"phase": "active", "label": "Preparing tool call"}
        if subtype == "thinking_end":
            return {"phase": "active", "label": "Model active"}
        if subtype == "text_end":
            return {"phase": "active", "label": "Processing response"}
        if subtype == "toolcall_end":
            return {"phase": "active", "label": "Preparing tool call"}
        return {"phase": "active", "label": "Model active"}
    if kind == "message_end":
        role = event.get("message", {}).get("role") if isinstance(event.get("message"), dict) else None
        return {"phase": "active", "label": "Processing response"} if role == "assistant" else None
    if kind in {"tool_execution_start", "tool_execution_update"}:
        tool = event.get("toolName")
        name = tool[:40] if isinstance(tool, str) and tool else "tool"
        return {"phase": "tool", "label": f"Running {name}"}
    if kind == "tool_execution_end":
        return {"phase": "active", "label": "Processing tool result"}
    if kind == "agent_end":
        return {"phase": "active", "label": "Retrying" if event.get("willRetry") else "Finishing"}
    if kind == "agent_settled":
        if event.get("model_error_sequence") is not None:
            return {"phase": "failed", "label": "Model turn failed"}
        return {"phase": "idle", "label": "Idle"}
    if kind == "auto_retry_start":
        return {"phase": "waiting", "label": "Retrying model"}
    if kind in {"compaction_start", "auto_compaction_started"}:
        return {"phase": "active", "label": "Compacting context"}
    if kind == "compaction_end" and event.get("willRetry"):
        return {"phase": "active", "label": "Resuming request"}
    if kind in {"compaction_end", "auto_compaction_finished"}:
        return {"phase": "idle", "label": "Idle"}
    if kind == "pi_process_exited":
        return {"phase": "failed", "label": "Pi exited"}
    if kind == "rpc_protocol_error":
        return {"phase": "failed", "label": "Pi protocol error"}
    return None


def display_activity(activity: dict[str, str], *, question_state: str | None = None) -> dict[str, str]:
    if activity["phase"] != "idle":
        return activity
    waits = {
        "awaiting_lead": ("waiting_lead", "Waiting for lead"),
        "awaiting_orchestrator": ("waiting_orchestrator", "Waiting for orchestrator"),
        "awaiting_owner": ("waiting_owner", "Waiting for you"),
        "response_queued": ("waiting_reply", "Reply queued for agent"),
        "delivering": ("waiting_reply", "Delivering reply to agent"),
    }
    if question_state in waits:
        phase, label = waits[question_state]
        return {"phase": phase, "label": label}
    return activity


_TEST_COMMAND = re.compile(
    r"\b(?:bazel(?:isk)?\b[^\n;&|]*\btest\b|cargo\s+test\b|"
    r"pytest\b|(?:npm|pnpm|yarn)\s+(?:run\s+)?test\b|go\s+test\b)"
)


def is_test_command(command: object) -> bool:
    """Classify bash activity without preserving command text in a receipt."""
    return isinstance(command, str) and bool(_TEST_COMMAND.search(command))
