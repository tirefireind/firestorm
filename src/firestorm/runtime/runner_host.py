"""Persistent per-activation owner for Pi RPC and its durable event journal."""

from __future__ import annotations

import asyncio
import base64
import copy
import fcntl
import hashlib
import json
import math
import os
import re
import signal
import subprocess
import tempfile
import uuid
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from html import escape
from pathlib import Path
from typing import Any

from firestorm.activity import activity_for_event, is_test_command
from firestorm.chat_models import EFFORT_LEVELS, MODEL_USAGE, parse_model_switch, pi_chat_model
from firestorm.commands_catalog import CONTEXT_NOTICE_COMMAND, NOTICE_COMMAND, RESERVED, runner_commands, slash_command
from firestorm.plugins.agent import RUNNER_HOST_DEFAULT_SESSION_CLASS, goal_session_routing, profile_for
from firestorm.runtime.attachments import (
    ATTACHED_FILE_END,
    IMAGE_ONLY_PROMPT,
    IMAGE_SIZE_ERROR,
    IMAGE_SUFFIXES,
    INLINE_TEXT_BYTES,
    MAX_ATTACHMENTS,
    MAX_IMAGE_BYTES,
    MAX_IMAGE_TOTAL_BYTES,
    MAX_TEXT_BYTES,
    TEXT_SIZE_ERROR,
    TEXT_SUFFIXES,
    UNREADABLE_TEXT_ERROR,
    attached_prompt,
    decode_text,
    prompt_with_attachment_refs,
)
from firestorm.runtime.boot_identity import write_birth_marker
from firestorm.runtime.command_guard import validate as validate_command_guard
from firestorm.runtime.control_sandbox import (
    PHASE_HANDOFF_EXTENSION,
    ControlSandbox,
    forge_environment,
    prepare_session_sandbox,
)
from firestorm.runtime.handoff import PhaseHandoff, validate_handoff_tools
from firestorm.runtime.journal import CLEAR_FIRST_OUTPUT_EVENTS, EventJournal, durable_runner_event, is_assistant_delta
from firestorm.runtime.live_transcript import LiveTranscript, complete_offset
from firestorm.runtime.paths import (
    ACTIVATION_BAZEL_CACHE_DIR,
    CHECKOUT_PIN,
    checkout_identity,
    read_checkout_pin,
    saved_transcript_cwd,
    session_files,
    valid_pi_session_id,
    worker_pi_transcript,
)
from firestorm.runtime.pi_credentials import CredentialCache, auth_path
from firestorm.runtime.pi_resources import valid_staged_extension
from firestorm.runtime.pi_rpc import CommandExpired, PiRpcProcess
from firestorm.runtime.pi_session_fork import fork_pi_session
from firestorm.runtime.suspension import suspension_clock
from firestorm.runtime.worker_checks import resolve_worker_checks, validate_test_policy
from firestorm.transcript import TranscriptStore

MAX_COMMAND_BYTES = 24 << 20
MAX_DRIVER_COMMAND_BYTES = 16 << 20
MAX_TAIL_BATCH = 512
MAX_QUEUED_PROMPTS = 50  # what a page draws of Pi's queue; a director does not queue more by hand
# A held prompt's preview: its start, enough to show it and to know its echo by. All of them together stay well inside
# the 64 KiB line RunnerClient reads a snapshot from, however long the messages are.
QUEUED_PREVIEW_CHARS = 1000
QUEUED_PREVIEW_BYTES = 16 << 10
UNPROMPTED_TIMEOUT_SECONDS = 300
HARD_DEADLINE_GRACE_SECONDS = 120
IDLE_COMPACTION_SECONDS = 900
MIN_COMPACTION_TOKENS = 196_608
COMPACTION_TIMEOUT_SECONDS = 180
COMPACTION_ABORT_TIMEOUT_SECONDS = 2
_BOTHASH_REASONS = {"script", "repetition", "garbled", "punctuation", "capitalization"}
_BOTHASH_LOCATIONS = {"assistant_text", "tool_argument"}
_DURABLE_EVENTS = {
    "agent_start",
    "agent_settled",
    "message_end",
    "tool_execution_start",
    "tool_execution_end",
    "command_intent",
    "command_result",
    "command_uncertain",
    "runner_started",
    "runner_ready",
    "chat_model_changed",
    "runner_stopped",
    "consultation",
    "budget_limit_reached",
    "budget_stop_confirmed",
    "budget_stop_uncertain",
    "runner_stop_requested",
    "runner_interrupt_requested",
    "runner_interrupt_confirmed",
    "runner_interrupt_uncertain",
    "tool_cancel_requested",
    "tool_cancel_confirmed",
    "tool_cancel_uncertain",
    "bothash_detected",
    "compaction_end",
    "auto_compaction_started",
    "auto_compaction_finished",
}


# Pi RPC fields with operational meaning that cannot be recovered from its log.
# Do not forward arbitrary Pi events: new kinds can carry entire transcripts.
_PI_LIFECYCLE_FIELDS = {
    "chat_model_changed": ("context_window",),
    "agent_start": ("causal_command_id",),
    "agent_end": ("willRetry",),
    "agent_settled": (
        "aborted", "source", "model_error_sequence", "model_error_provider", "model_error_provider_key",
        "model_error_auth", "auth_baseline", "auth_cache_path",
    ),
    "turn_start": (),
    "turn_end": (),
    "tool_execution_start": ("toolCallId", "toolName"),
    "tool_execution_end": ("toolCallId", "toolName", "isError"),
    "auto_retry_start": ("attempt", "maxAttempts", "delayMs", "errorMessage"),
    "auto_retry_end": ("success",),
    "compaction_start": ("reason",),
    "compaction_end": ("aborted", "willRetry", "errorMessage"),
    "auto_compaction_started": ("reason", "context_sequence", "context_tokens"),
    "auto_compaction_finished": (
        "reason",
        "context_sequence",
        "started",
        "status",
        "error",
        "recovery",
        "tokensBefore",
        "estimatedTokensAfter",
    ),
    "rpc_error": ("error", "errorMessage"),
    "rpc_protocol_error": ("detail",),
}
_HTTP_STATUS = re.compile(
    r'(?:^\s*(?:error:\s*)?|\b(?:http(?:/\d+(?:\.\d+)?)?|status(?:[ _-]?code)?)[" :=]+|'
    r"\b(?:failed|error|response)\s*\((?=[45]\d\d\)))([45]\d\d)\b",
    re.IGNORECASE,
)
_AUTH_ERROR = re.compile(
    r"\b(?:oauth refresh failed|invalid[_ -](?:grant|api[_ -]key)|"
    r"unauthori[sz]ed|authentication|token (?:has )?expired|no api key|credentials?)\b",
    re.IGNORECASE,
)
_NON_AUTH_ERROR = re.compile(
    r"\b(?:time[ -]?out|timed out|context (?:window|length|overflow)|context_length_exceeded|"
    r"malformed|invalid (?:json|response))\b",
    re.IGNORECASE,
)
_AUTH_RETRY_PROMPT = (
    "Firestorm detected updated Pi credentials after a model authentication failure. "
    "Continue from the existing conversation and tool results; do not repeat work already completed."
)


def _is_model_auth_error(error: object) -> bool:
    if not isinstance(error, str) or _NON_AUTH_ERROR.search(error):
        return False
    codes = {int(status) for status in _HTTP_STATUS.findall(error)}
    # Some Pi adapters (such as Google) preserve the bare provider body rather
    # than prepend an HTTP status. Read the envelope, not numbers in its prose.
    if error.lstrip().startswith("{"):
        with suppress(ValueError, RecursionError):
            body = json.loads(error)
            detail = body.get("error") if isinstance(body, dict) else None
            if isinstance(detail, dict) and type(code := detail.get("code")) is int and 400 <= code < 600:
                codes.add(code)
    return not any(code >= 500 for code in codes) and (bool(codes & {401, 403}) or bool(_AUTH_ERROR.search(error)))


def _provider_key(value: object) -> str | None:
    if isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", name := value.strip()):
        return name
    return None


def _auth_retry_id(settled: int, fingerprint: str) -> str:
    # Each activation owns its own journal and therefore its own command IDs.
    return f"retry-model-auth:{settled}:{fingerprint[:16]}"


# Pi emits message_end before appending it. turn_end occurs after the assistant
# and tool results have been appended; agent_settled also covers retries and
# the context entries that Pi can flush after turn_end.
_NATIVE_FENCES = {"turn_end", "compaction_end", "auto_compaction_finished", "agent_settled", "native_progress"}


def _pi_lifecycle(event: dict[str, Any]) -> dict[str, Any] | None:
    kind = event["type"]
    if (
        kind == "message_end"
        and isinstance(message := event.get("message"), dict)
        and message.get("role") == "assistant"
    ):
        # The timing/error transition is a runner observation, not usage data.
        return {
            "type": kind,
            "native_summary": True,
            "message": {
                "role": "assistant",
                **{
                    key: value[:500] if isinstance(value, str) else value
                    for key in ("durationMs", "stopReason", "errorMessage")
                    if type(value := message.get(key)) in (str, int)
                },
            },
            **({"first_output_at": event["first_output_at"]} if "first_output_at" in event else {}),
        }
    if (
        kind == "entry_appended"
        and isinstance(entry := event.get("entry"), dict)
        and entry.get("customType") == "firestorm_rate_limit"
        and isinstance(entry_id := entry.get("id"), str)
    ):
        return {"type": "native_progress", "native_anchor": {"entry_id": entry_id}}
    fields = _PI_LIFECYCLE_FIELDS.get(kind)
    if fields is None:
        return None
    result = {"type": kind}
    for key in fields:
        value = event.get(key)
        if isinstance(value, str):
            result[key] = value[:500]
        elif key in event and (value is None or type(value) in (bool, int)):
            result[key] = value
    if kind == "compaction_end" and event.get("result") and not (event.get("aborted") or event.get("errorMessage")):
        result["succeeded"] = True
    if kind == "chat_model_changed" and isinstance(choice := event.get("chat_model"), dict):
        result["chat_model"] = {
            key: value[:500] for key in ("provider", "model", "thinking") if isinstance(value := choice.get(key), str)
        }
    if kind == "tool_execution_start":
        tool = result.get("toolName")
        args = event.get("args")
        if not isinstance(args, dict):
            args = {}
        if tool == "firestorm_supervise" and args.get("action") == "grade_turn":
            result["args"] = {"action": "grade_turn"}
        if tool == "read" and isinstance(path := args.get("path"), str) and 0 < len(path) <= 4096:
            result["read_path"] = path
        if tool == "bash":
            command = args.get("command")
            if command is None and isinstance(inputs := event.get("input"), dict):
                command = inputs.get("command")
            result["is_test_command"] = is_test_command(command)
    return result


def _message_anchor(message: object) -> dict[str, Any] | None:
    if not isinstance(message, dict):
        return None
    if message.get("role") == "toolResult" and isinstance(call_id := message.get("toolCallId"), str):
        return {"tool_call_id": call_id}
    if message.get("role") == "assistant":
        if isinstance(response := message.get("responseId"), str) and response:
            return {"response_id": response}
        if type(at := message.get("timestamp")) is int:
            return {"message_timestamp": at}
    return None


def _bothash_event(message: dict[str, Any]) -> dict[str, Any] | None:
    audit = message.pop("firestormBothash", None)
    if not isinstance(audit, dict):
        return None
    action = audit.get("action")
    repaired, rejected, spaces = (audit.get(key) for key in ("repaired_fields", "rejected_fields", "inserted_spaces"))
    if any(type(count) is not int or not 0 <= count <= 16 << 20 for count in (repaired, rejected, spaces)):
        return None
    if not repaired and not rejected:
        return None
    if action not in (("retry_requested", "discarded") if rejected else ("repaired",)):
        return None
    reasons = audit.get("reasons")
    locations = audit.get("locations")
    for values, allowed in ((reasons, _BOTHASH_REASONS), (locations, _BOTHASH_LOCATIONS)):
        if (
            not isinstance(values, list)
            or len(values) > len(allowed)
            or any(not isinstance(value, str) or value not in allowed for value in values)
        ):
            return None
    event = {
        "type": "bothash_detected",
        "action": action,
        "repaired_fields": repaired,
        "rejected_fields": rejected,
        "inserted_spaces": spaces,
        "reasons": reasons,
        "locations": locations,
    }
    for key in ("provider", "model"):
        value = message.get(key)
        if isinstance(value, str) and len(value) <= 200:
            event[key] = value
    return event


def _compact_at(tokens: object) -> int | None:
    """A compaction threshold in tokens, as Firestorm's Pi extension takes it, or None for Pi's own."""
    if tokens is None:
        return None
    if type(tokens) is not int or not 10_000 <= tokens <= 10_000_000:
        raise ValueError("a compaction threshold is 10,000 to 10,000,000 tokens")
    return tokens


def firestorm_extension(pi_args: list[str]) -> Path | None:
    """The one Firestorm extension file among Pi's arguments, which the sandbox mounts. Pi's own
    built-in extensions (`builtin:codemode`) are not files and are passed through as they are."""
    paths = [
        pi_args[index + 1]
        for index, arg in enumerate(pi_args[:-1])
        if arg == "--extension" and not pi_args[index + 1].startswith("builtin:")
    ]
    if len(paths) > 1:
        raise ValueError("runner accepts only one Firestorm extension")
    return Path(paths[0]) if paths else None


QueueEntry = tuple[str | None, str]  # a held prompt's send key (if the runner sent it) and its text


def _queue_entries(
    event: dict[str, Any], steered: dict[str, str], held: dict[str, list[QueueEntry]]
) -> dict[str, list[QueueEntry]]:
    """What a queue_update says Pi holds, by queue (steering, followUp), oldest first, each prompt with its send key.

    A key stays with its send while Pi holds it. Pi takes each queue from its front, so the prompts still held are the
    end of what was held, keys and all; only prompts added since are matched, by their exact text, to the sends the
    runner steered Pi with and that it does not already hold, the oldest such send first. Two sends alike stay apart:
    when Pi takes the first, the second keeps its own key. Firestorm's own notices are not anyone's message.
    """
    queues: dict[str, list[QueueEntry]] = {}
    taken = {send for entries in held.values() for send, _ in entries if send is not None}
    for kind in ("steering", "followUp"):
        queued = event.get(kind)
        texts = [
            text
            for text in (queued if isinstance(queued, list) else ())
            if isinstance(text, str) and not text.startswith("/firestorm-notice ")
        ]
        before = held.get(kind, [])
        kept = next(
            (
                before[drop:]
                for drop in range(len(before) + 1)
                if [t for _, t in before[drop:]] == texts[: len(before) - drop]
            ),
            [],
        )
        entries = list(kept)
        still = {send for send, _ in kept if send is not None}
        for text in texts[len(kept) :]:
            # Not a send held before (kept, in the other queue, or taken by Pi), nor one matched just now.
            send = next((k for k, sent in steered.items() if sent == text and k not in taken and k not in still), None)
            if send is not None:
                still.add(send)
            entries.append((send, text))
        queues[kind] = entries
    return queues


def _queued_prompts(entries: list[QueueEntry]) -> list[dict[str, Any]]:
    """Previews of Pi's held prompts, oldest first, as their senders wrote them, each with its send's key.

    An attachment's delivery marker gives way to the text that was typed. Each preview is the prompt's start
    (QUEUED_PREVIEW_CHARS), and the previews stop before their JSON passes QUEUED_PREVIEW_BYTES, so a pasted log held
    for the next turn cannot push the control snapshot past the line its client reads.
    """
    previews: list[dict[str, Any]] = []
    spent = 0
    for send, text in entries:
        visible = matched[0] if (matched := attached_prompt(text)) else text
        preview = {
            "key": send,
            "text": visible[:QUEUED_PREVIEW_CHARS],
            "truncated": len(visible) > QUEUED_PREVIEW_CHARS,
        }
        spent += len(json.dumps(preview))
        if spent > QUEUED_PREVIEW_BYTES or len(previews) == MAX_QUEUED_PROMPTS:
            return previews
        previews.append(preview)
    return previews


def _without_pi_options(args: tuple[str, ...], *, switches: set[str], values: set[str]) -> tuple[str, ...]:
    remaining = []
    iterator = iter(args)
    for arg in iterator:
        if arg in values:
            next(iterator, None)
        elif arg not in switches and arg.partition("=")[0] not in values:
            remaining.append(arg)
    return tuple(remaining)


def _last_pi_option(args: tuple[str, ...], *names: str) -> str | None:
    value = None
    for index, arg in enumerate(args):
        option, equal, attached = arg.partition("=")
        if option in names:
            value = attached if equal else args[index + 1] if index + 1 < len(args) else None
    return value


def _normal_tool_names(args: tuple[str, ...]) -> set[str]:
    if any(arg in {"--no-tools", "-nt"} for arg in args):
        return set()
    # The managed launcher always sends an explicit allowlist. A direct
    # runner with no allowlist cannot grant extra tools through a handoff.
    tools = _last_pi_option(args, "--tools", "-t")
    return set(tools.split(",")) if tools else set()


class RunnerHost:
    """Own one Pi child at a time, journal its events, and expose separate local APIs."""

    def __init__(
        self,
        *,
        activation_id: str,
        cwd: Path,
        session_dir: Path,
        journal_path: Path,
        control_socket: Path,
        events_socket: Path,
        driver_socket: Path | None = None,
        artifact_root: Path | None = None,
        activation_token_file: Path | None = None,
        executable: str = "pi",
        extra_args: tuple[str, ...] = (),
        head_extensions: tuple[Path, ...] = (),
        resume_pi_session_id: str | None = None,
        phase_handoff: PhaseHandoff | None = None,
        request_parameters_json: str = "{}",
        budget_json: str = "{}",
        tool_timeouts_json: str = "{}",
        role: str | None = None,
        task_ref: str | None = None,
        task_revision: int | None = None,
        allow_restart: bool = False,
        start_idle: bool = False,
        bazel_cache_dir: Path | None = None,
        cache_root: Path | None = None,
        readable_paths: tuple[Path, ...] = (),
        forge_file: Path | None = None,
        local_only: bool = False,
        unsandboxed: bool = False,
        canonical_workspace: bool = False,
        ledger_home: Path | None = None,
        ci_diagnostics: bool = False,
        agent_id: str | None = None,
        ship_when_green: bool = False,
        checks_json: str | None = None,
        guard_json: str | None = None,
        actions_manifest: Path | None = None,
        test_policy: str | None = None,
        test_base: str | None = None,
        test_target: str | None = None,
        idle_compaction_seconds: float = IDLE_COMPACTION_SECONDS,
        min_compaction_tokens: int = MIN_COMPACTION_TOKENS,
        compact_at_tokens: int | None = None,
        review_report_contract: str | None = None,
        credentials_path: Path | None = None,
    ) -> None:
        self._credentials = CredentialCache(auth_path(credentials_path))
        self._auth_provider: str | None = None
        self._auth_baseline: str | None = None
        self.activation_id = activation_id
        self.cwd = cwd
        self.session_dir = session_dir
        self.executable = executable
        self.extra_args = extra_args
        self.resume_pi_session_id = resume_pi_session_id
        self.request_parameters_json = request_parameters_json
        self.budget = json.loads(budget_json)
        self.tool_timeouts = json.loads(tool_timeouts_json)
        if not isinstance(self.tool_timeouts, dict) or any(
            not isinstance(name, str) or not name or type(seconds) is not int or not 1 <= seconds <= 86400
            for name, seconds in self.tool_timeouts.items()
        ):
            raise ValueError("invalid tool timeout policy")
        if not isinstance(self.budget, dict) or any(
            key not in {"max_input_tokens", "max_output_tokens", "max_elapsed_seconds", "max_prompt_chars"}
            or type(value) is not int
            or value < 1
            for key, value in self.budget.items()
        ):
            raise ValueError("invalid activation budget")
        # The launcher still sends the legacy role selector.
        session_class = role or RUNNER_HOST_DEFAULT_SESSION_CLASS
        profile = profile_for(session_class)
        if unsandboxed and not profile.allows_unsandboxed(local_only=local_only):
            raise ValueError("only a director's head can run unsandboxed")
        if canonical_workspace and (unsandboxed or profile.filesystem != "source_read_only"):
            raise ValueError("a canonical workspace requires a sandboxed read-only source worktree")
        if phase_handoff is not None:
            session_options = {"--session", "--session-dir", "--no-session", "--resume", "-r", "--continue", "-c"}
            phase_handoff.validate_launch(
                continuing=allow_restart
                or resume_pi_session_id is not None
                or any(arg.partition("=")[0] in session_options for arg in extra_args),
                start_idle=start_idle,
                canonical_workspace=canonical_workspace,
                unsandboxed=unsandboxed,
                filesystem=profile.filesystem,
            )
            if journal_path.exists() and journal_path.stat().st_size or any(session_dir.glob("*.jsonl")):
                raise ValueError("phase handoff requires a fresh activation session")
            validate_handoff_tools(phase_handoff, _normal_tool_names(extra_args))
        self.phase_handoff = phase_handoff
        self._phase1 = phase_handoff is not None
        self._handoff_task: asyncio.Task[None] | None = None
        self._retiring_pi = False
        self._phase1_opening: dict[str, Any] | None = None
        self._phase1_model_failure: str | None = None
        self._turn_mutated = False
        self._turn_ran_shell = False
        self._handoff_end_offset: int | None = None
        self._workspace_dirty: bool | None = None
        self._unforked_before_prompt = False
        self.unsandboxed = unsandboxed
        self.canonical_workspace = canonical_workspace
        self.activation_cache_dir = (
            journal_path.parent / ACTIVATION_BAZEL_CACHE_DIR
            if canonical_workspace or (phase_handoff and phase_handoff.phase1_readonly_workspace)
            else None
        )
        if bazel_cache_dir is None:
            if role is not None:
                raise ValueError(f"a {session_class} needs an explicit Bazel cache")
            bazel_cache_dir = session_dir.parent / "bazel-cache"
        self.bazel_cache_dir = bazel_cache_dir
        self.cache_root = cache_root
        self.readable_paths = tuple(readable_paths)
        if head_extensions and (
            not task_ref
            or not task_ref.startswith("goal:")
            or not goal_session_routing(session_class).receiver
            or "--no-tools" in extra_args
            or canonical_workspace
            or phase_handoff is not None
            or not all(
                valid_staged_extension(path, journal_path.parent, self.readable_paths) for path in head_extensions
            )
        ):
            raise ValueError("Operator Pi extensions must be staged and mounted for a tool-enabled resident goal head")
        self.head_extensions = head_extensions
        if ledger_home is not None and not profile.allows("ledger"):
            raise ValueError("a ledger home is for a supervisor and its menders")
        self.ledger_home = ledger_home
        self.ci_diagnostics = ci_diagnostics and profile.allows("ci_diagnostics")
        self.review_report_contract = review_report_contract
        self.guard_json = json.dumps(
            validate_command_guard(json.loads(guard_json))
            if guard_json is not None
            else {
                "linear_git": profile.default_linear_git,
                "exclude_build_tags": ["standalone-concept-bake"],
            }
        )
        worker_checks_allowed = profile.allows("worker_checks")
        self.checks_json = resolve_worker_checks(
            checks_json,
            allowed=worker_checks_allowed,
            # The direct CLI flag only supplies a default when no packet was passed.
            ship_when_green=ship_when_green and checks_json is None,
            ship_grant_error="only an implementer is governed to ship when green",
            packet_grant_error="worker checks require a mender",
        )
        validate_test_policy(
            test_policy,
            test_base,
            test_target,
            allowed=worker_checks_allowed,
            strict=True,
            invalid_policy_error="a mender test policy requires pinned Git objects",
        )
        self.test_policy, self.test_base, self.test_target = test_policy, test_base, test_target
        if actions_manifest is not None and not profile.allows("consume_action_manifest"):
            raise ValueError("an actions manifest is for a supervisor's head")
        # Read now, outside the sandbox, and handed to the tool whole: Pi need not be able to read the path.
        self.actions_json = actions_manifest.read_text() if actions_manifest is not None else None
        # The name Firestorm gives an agent whose Pi session has none: a head is its job, the same
        # through every restart; anyone else is its activation. A name the session already has, given
        # earlier or chosen by the agent, is kept. Tattle and anything else in Pi read it from there.
        self.assigned_name = agent_id or (
            f"head:{task_ref.split(':', 1)[1]}"
            if profile.allows("stable_head") and task_ref and task_ref.startswith("goal:")
            else activation_id
        )
        self.local_only = local_only
        if local_only and forge_file is not None:
            raise ValueError("local-only fork runners cannot receive forge credentials")
        if forge_file is not None and not profile.allows("source_credentials"):
            raise ValueError("credentials are handed only to a source's agent")
        # Read now and kept in memory: the watch removes the file when the activation ends.
        forge = json.loads(forge_file.read_text()) if forge_file is not None else {}
        secrets = forge.pop("secrets", {})
        worktree = cwd if profile.allows("checkout_credentials") else None
        self.credential_env = {**secrets, **forge_environment(forge, worktree=worktree)}
        if (
            start_idle
            and profile.lifecycle != "conversation"
            and not (
                profile.allows("stable_head") and task_ref and task_ref.startswith("goal:") and resume_pi_session_id
            )
        ):
            raise ValueError("only conversations and continuing goal heads can start idle")
        self.session_class = session_class
        self.profile = profile
        self.allow_restart = allow_restart
        self.start_idle = start_idle
        self.task_ref = task_ref
        self.journal = EventJournal(journal_path, activation_id)
        self.control_socket = control_socket
        self.events_socket = events_socket
        self.driver_socket = driver_socket or control_socket.with_name("driver.sock")
        self._read_only_head: list[str | int] | None = None
        self.artifact_root = artifact_root or session_dir.parent / "artifacts"
        # This activation's own directory among the artifacts: its agent's sandbox can read and write it.
        self.agent_artifacts = self.artifact_root / hashlib.sha256(self.activation_id.encode()).hexdigest()[:16]
        self.activation_token_file = activation_token_file or session_dir.parent / "activation.token"
        self.activation_token = (
            self.activation_token_file.read_text().strip() if self.activation_token_file.exists() else ""
        )
        self.rpc: PiRpcProcess | None = None
        self.control_server: asyncio.AbstractServer | None = None
        self.events_server: asyncio.AbstractServer | None = None
        self.driver_server: asyncio.AbstractServer | None = None
        self._event_condition = asyncio.Condition()
        self._live_activity: tuple[int, dict[str, str]] | None = None
        self._live_transcript = LiveTranscript()
        self._transcript_path: Path | None = None
        self._pi_cwd: Path | None = None
        self._pending_native_anchor: dict[str, Any] | None = None
        self._first_output_at: str | None = None
        self._state: dict[str, Any] = {}
        self._context_usage: dict[str, Any] | None = None
        self._summary: dict[str, Any] = {
            "activation_id": activation_id,
            "phase": "starting",
            "agent_phase": "idle",
            "is_streaming": False,
            "pi_session_id": None,
            "context_percent": None,
            "session_tokens": None,
            "last_sequence": self.journal.sequence,
            "last_event_at": None,
            "last_model_response_at": None,
            "model_error": False,
            "model_error_provider": None,
            "model_error_auth": False,
            "model_error_sequence": None,
            "settled_model_error_sequence": None,
            "settled_aborted": False,
            "last_tool_activity_at": None,
            "outcome": None,
            "usage": {
                "input": 0,
                "cache_read": 0,
                "cache_write": 0,
                "output": 0,
                "reasoning": 0,
                "total_tokens": 0,
                "cost_usd": None,
            },
            "budget": {"limits": dict(self.budget), "state": "within", "reasons": [], "overshoot": {}},
        }
        self._phase = "starting"
        self._commands: dict[str, dict[str, Any]] = {}
        self._image_refs: dict[str, dict[str, Any]] = {}
        self._seen_response_ids: set[str] = set()
        self._activation_started_at: datetime | None = None
        self._initial_in_flight = False
        self._unprompted_watchdog: asyncio.Task[None] | None = None
        self._budget_watchdog: asyncio.Task[None] | None = None
        self._budget_stop: asyncio.Task[None] | None = None
        self._process_monitor: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._watchdog_exit = False
        self._stop_command_id: str | None = None
        self._interrupt: dict[str, str] | None = None
        self._active_tools: dict[str, str] = {}
        # What Pi holds for the agent's next turn (its steering and follow-up queues), as each prompt's visible text:
        # sent and accepted, but not yet logged, so a page opened now draws them as its pending sends.
        self._pi_queue: list[dict[str, Any]] = []
        # The text each steered send gave Pi, by its key, while it may be in Pi's queue; and the keys Pi holds now. A
        # page settles a held send when its key leaves the queue (the pi_queue events), however its echo is projected.
        self._steered: dict[str, str] = {}
        self._pi_queue_keys: list[str] = []
        self._pi_held: dict[str, list[QueueEntry]] = {}  # Pi's queues as last reported, each prompt with its send key
        self._tool_watchdogs: dict[str, asyncio.Task[None]] = {}
        self._tool_cancel_lock = asyncio.Lock()
        self._last_settled_sequence = 0
        if not math.isfinite(idle_compaction_seconds) or idle_compaction_seconds < 0 or min_compaction_tokens < 1:
            raise ValueError("invalid auto-compaction policy")
        self.idle_compaction_seconds = idle_compaction_seconds
        self.min_compaction_tokens = min_compaction_tokens
        # Firestorm's Pi extension compacts past this, when set; the runner only hands it on.
        self.compact_at_tokens = _compact_at(compact_at_tokens)
        self._context_sequence = 0  # Last message that could have changed Pi's context.
        self._compaction_checked = 0
        self._last_compaction_sequence = 0
        self._live_detach_pending = False
        self._idle_timer: asyncio.TimerHandle | None = None
        self._compaction_task: asyncio.Task[dict[str, Any]] | None = None
        self._model_switching = False
        self._slash_lock = asyncio.Lock()
        self._compaction_shutdown = False
        self._recovered_unsettled_turn = False
        self._recovered_handoff = False
        self._pending_causal_command: str | None = None
        self._prompt_shutdown = False
        self._ever_started = False
        self._recover_commands()

    def _recover_commands(self) -> None:
        native: dict[str, dict[str, Any]] = {}
        handoff_target = None
        handoff_started = False
        latest_path = None
        for event in self.journal.iter_after(0):
            kind = event.get("type")
            self._summary["last_event_at"] = event.get("recorded_at")
            self._track_compaction_activity(event)
            if kind == "runner_started":
                self._ever_started = True
            elif kind == "runner_ready":
                if event.get("start_idle") is True:
                    self.start_idle = True
                if event.get("native_summaries") and (transcript := event.get("transcript")):
                    latest_path = transcript["path"]
                    native.setdefault(latest_path, transcript)
                if event.get("phase_handoff_target"):
                    handoff_target = event.get("pi", {}).get("sessionId")
            elif kind == "phase_handoff_started":
                self._clear_model_error()
                handoff_started = True
                if latest_path is not None:
                    native[latest_path]["end_offset"] = event.get("transcript_end_offset")
            elif kind == "agent_start":
                self._clear_model_error()
                self._recovered_unsettled_turn = True
            if kind == "activation_prompt" and event.get("command_id") == f"initial:{self.activation_id}":
                self._activation_started_at = datetime.fromisoformat(event["recorded_at"])
            elif (
                kind == "message_end"
                and isinstance(event.get("message"), dict)
                and event["message"].get("role") == "assistant"
            ):
                self._accumulate_usage(event["message"])
                self._summary["last_model_response_at"] = event["recorded_at"]
                self._observe_model_response(event["message"])
                self._summary["model_error_sequence"] = event["sequence"] if self._summary["model_error"] else None
            elif kind == "budget_limit_reached":
                self._summary["budget"].update(
                    {"state": "reached", "reasons": event["reasons"], "overshoot": event["overshoot"]}
                )
                self._summary["outcome"] = self._summary["outcome"] or "checkpoint"
            elif kind == "budget_stop_uncertain":
                self._summary["budget"]["state"] = "stop_uncertain"
            elif kind == "budget_stop_confirmed":
                self._summary["budget"]["state"] = "stopped"
            elif kind == "budget_policy_replaced":
                self._summary["budget"].update({"state": "within", "reasons": [], "overshoot": {}})
                self._summary["outcome"] = None
            elif kind == "agent_settled":
                self._recovered_unsettled_turn = False
                self._settle_model_error(event, replay=True)
                self._summary["settled_aborted"] = bool(event.get("aborted"))
                self._last_settled_sequence = event["sequence"]
                self._summary["agent_phase"] = "settled"
            elif (
                kind == "auth_baseline_observed"
                and event["settled_sequence"] == self._last_settled_sequence
                and self._summary["settled_model_error_sequence"] is not None
            ):
                self._restore_auth_baseline(event)
            elif kind == "runner_stop_requested":
                self._stop_command_id = event["command_id"]
            elif kind == "runner_interrupt_requested":
                self._interrupt = {"command_id": event["command_id"], "outcome": event["outcome"], "state": "uncertain"}
            elif kind == "runner_interrupt_confirmed" and self._interrupt:
                self._interrupt["state"] = "confirmed"
                self._clear_model_error()
                self._summary["outcome"] = self._interrupt["outcome"]
                self._summary["agent_phase"] = "settled"
                self._last_settled_sequence = event["sequence"]
            command_id = event.get("command_id")
            if not command_id:
                continue
            if kind == "command_intent":
                self._commands[command_id] = {
                    "payload_hash": event["payload_hash"],
                    "status": "uncertain",
                    "intent_sequence": event["sequence"],
                }
            elif command_id in self._commands:
                if kind == "firestorm_notice":
                    self._commands[command_id]["triggers_turn"] = True
                elif kind in {"command_result", "command_uncertain"}:
                    self._commands[command_id].update({"status": event["status"], "result": event.get("result")})
        if self.allow_restart and handoff_started:
            self._recovered_handoff = True
            if not valid_pi_session_id(handoff_target):
                raise ValueError("cannot recover an interrupted phase handoff without a target session")
            if self.resume_pi_session_id not in (None, handoff_target):
                raise ValueError("runner recovery must use the phase handoff target session")
            self.resume_pi_session_id = handoff_target
        for part in native.values():
            # A fork's copied prefix predates its slice and must not be counted twice.
            transcript = TranscriptStore(Path(part["path"]), pi_session_id=part["native_session_id"])
            try:
                with transcript.snapshot(start_offset=part["start_offset"], end_offset=part.get("end_offset")) as view:
                    for entry in view.entries_from(view.start_offset):
                        message = entry.raw.get("message")
                        if isinstance(message, dict) and message.get("role") == "assistant":
                            self._accumulate_usage(message)
            except FileNotFoundError:
                pass  # Pi has not started persisting messages yet.

        if self._summary["budget"]["state"] in {"reached", "stopped"}:
            reasons, _ = self._budget_excess(elapsed="max_elapsed_seconds" in self.budget)
            if not reasons:
                self.journal.append({"type": "budget_policy_replaced", "limits": dict(self.budget)}, durable=True)
                self._summary["budget"].update({"state": "within", "reasons": [], "overshoot": {}})
                self._summary["outcome"] = None

    def _accumulate_usage(self, message: dict[str, Any]) -> None:
        response_id = message.get("responseId")
        usage = message.get("usage")
        if not isinstance(usage, dict):
            return
        if isinstance(response_id, str) and response_id:
            if response_id in self._seen_response_ids:
                return
            self._seen_response_ids.add(response_id)
        totals = self._summary["usage"]
        for source, target in (
            ("input", "input"),
            ("cacheRead", "cache_read"),
            ("cacheWrite", "cache_write"),
            ("output", "output"),
            ("reasoning", "reasoning"),
            ("totalTokens", "total_tokens"),
        ):
            value = usage.get(source)
            if type(value) in {int, float} and value >= 0:
                totals[target] += value
        cost = usage.get("cost")
        if isinstance(cost, dict) and type(cost.get("total")) in {int, float} and cost["total"] > 0:
            totals["cost_usd"] = (totals["cost_usd"] or 0) + cost["total"]

    def _budget_excess(self, *, elapsed: bool = False) -> tuple[list[str], dict[str, int]]:
        usage = self._summary["usage"]
        observed = {
            "input_tokens": int(usage["input"] + usage["cache_read"] + usage["cache_write"]),
            "output_tokens": int(usage["output"]),
        }
        limits = self.budget
        reasons = []
        overshoot = {}
        for kind in ("input_tokens", "output_tokens"):
            limit = limits.get("max_" + kind)
            if limit is not None and observed[kind] >= limit:
                reasons.append(kind)
                overshoot[kind] = max(0, observed[kind] - limit)
        if elapsed:
            reasons.append("elapsed_seconds")
            if self._activation_started_at and "max_elapsed_seconds" in limits:
                paused_seconds = suspension_clock(self.journal.path.parent)[1]
                observed_seconds = int(
                    (datetime.now(UTC) - self._activation_started_at).total_seconds() - paused_seconds
                )
                overshoot["elapsed_seconds"] = max(0, observed_seconds - limits["max_elapsed_seconds"])
        return reasons, overshoot

    def _reach_budget(self, *, elapsed: bool = False) -> None:
        if self._summary["budget"]["state"] != "within":
            return
        reasons, overshoot = self._budget_excess(elapsed=elapsed)
        if not reasons:
            return
        self._summary["budget"].update({"state": "reached", "reasons": reasons, "overshoot": overshoot})
        self._summary["outcome"] = self._summary["outcome"] or "checkpoint"
        self.journal.append(
            {
                "type": "budget_limit_reached",
                "reasons": reasons,
                "overshoot": overshoot,
                "usage": dict(self._summary["usage"]),
            },
            durable=True,
        )
        if self.rpc:
            self._budget_stop = asyncio.create_task(self._stop_for_budget())

    async def _stop_for_budget(self) -> None:
        try:
            swapping = self._handoff_task is not None
            if swapping:
                await asyncio.shield(self._handoff_task)
            if self.rpc is not None or not swapping:
                for command in ("clear_queue", "abort"):
                    response = await self.rpc.command(command)
                    if not response.get("success"):
                        raise RuntimeError(f"Pi rejected {command}: {response.get('error', 'unknown')}")
            self._summary["budget"]["state"] = "stopped"
            self.journal.append({"type": "budget_stop_confirmed"}, durable=True)
        except Exception as exc:
            self._summary["budget"]["state"] = "stop_uncertain"
            self.journal.append({"type": "budget_stop_uncertain", "error": str(exc)}, durable=True)
        finally:
            self._summary["last_sequence"] = self.journal.sequence
            async with self._event_condition:
                self._event_condition.notify_all()

    async def _watch_budget_elapsed(self) -> None:
        if self._activation_started_at is None or "max_elapsed_seconds" not in self.budget:
            return
        deadline = self._activation_started_at + timedelta(seconds=self.budget["max_elapsed_seconds"])
        await self._wait_active_deadline(deadline)
        self._reach_budget(elapsed=True)
        hard_deadline = deadline + timedelta(seconds=HARD_DEADLINE_GRACE_SECONDS)
        await self._wait_active_deadline(hard_deadline)
        self._exit_on_deadline("runner_hard_deadline_exit")

    async def _watch_unprompted(self, started_at: datetime) -> None:
        deadline = started_at + timedelta(seconds=UNPROMPTED_TIMEOUT_SECONDS)
        await self._wait_active_deadline(deadline)
        if self._activation_started_at is None:
            self._exit_on_deadline("runner_unprompted_timeout")

    async def _wait_active_deadline(self, deadline: datetime) -> None:
        while True:
            paused, seconds = suspension_clock(self.journal.path.parent)
            remaining = (deadline - datetime.now(UTC)).total_seconds() + seconds
            if not paused and remaining <= 0:
                return
            await asyncio.sleep(1 if paused else remaining)

    def _exit_on_deadline(self, event_type: str) -> None:
        self.journal.append({"type": event_type}, durable=True)
        self._watchdog_exit = True
        self._stop_event.set()

    def pi_environment(self) -> dict[str, str]:
        """What Firestorm's extension in Pi reads: who it is, how to reach the bridge, its limits."""
        if self.profile.scope == "room":
            return {}  # No bridge credentials or tools in a tank.
        return {
            "FIRESTORM_ACTIVATION_ID": self.activation_id,
            "FIRESTORM_ROLE": self.session_class,  # Mixed releases still use this key.
            "FIRESTORM_CI_DIAGNOSTICS": "1" if self.ci_diagnostics else "0",
            "FIRESTORM_REVIEW_REPORT_CONTRACT": self.review_report_contract or "",
            "FIRESTORM_ACTIVATION_TOKEN": self.activation_token,
            "FIRESTORM_BRIDGE_URL": os.environ.get("FIRESTORM_BRIDGE_URL", "http://127.0.0.1:8765"),
            "FIRESTORM_MODEL_PARAMETERS": self.request_parameters_json,
            "FIRESTORM_TOOL_TIMEOUTS": json.dumps(self.tool_timeouts, sort_keys=True),
            **({"FIRESTORM_COMPACT_AT_TOKENS": str(self.compact_at_tokens)} if self.compact_at_tokens else {}),
            # The agent's id, for anything that claims work in its name: chit's `take` reads it.
            "FIRESTORM_AGENT_ID": self.assigned_name,
            "CHIT_AGENT": self.assigned_name,
            "FIRESTORM_COMMAND_GUARD": self.guard_json,
            **({"FIRESTORM_WORKER_CHECKS": self.checks_json} if self.checks_json is not None else {}),
            **(
                {"FIRESTORM_TEST_POLICY": self.test_policy, "FIRESTORM_TEST_BASE": self.test_base}
                if self.test_policy is not None
                else {}
            ),
            **({"FIRESTORM_TEST_TARGET": self.test_target} if self.test_target is not None else {}),
            # Actions the job's Stormfile adds to the head's tool.
            **({"FIRESTORM_ACTIONS_MANIFEST": self.actions_json} if self.actions_json is not None else {}),
        }

    async def start(self) -> None:
        if self._stop_command_id is not None:
            raise RuntimeError("a stopped activation cannot start a new Pi process")
        if self._ever_started and not self.allow_restart:
            raise RuntimeError("activation runner already started; reconnect to its sockets")
        if self._ever_started:
            for socket_path in (self.control_socket, self.events_socket, self.driver_socket):
                try:
                    _reader, writer = await asyncio.open_unix_connection(socket_path)
                except OSError:
                    continue
                writer.close()
                await writer.wait_closed()
                raise RuntimeError("activation runner is still serving; cannot resume it")
        for socket_path in (self.control_socket, self.events_socket, self.driver_socket):
            if len(os.fsencode(socket_path)) > 107:
                raise ValueError(f"Unix socket path exceeds Linux's 107-byte limit: {socket_path}")
        self.control_socket.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.control_socket.parent, 0o700)
        self.driver_socket.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        os.chmod(self.driver_socket.parent, 0o700)
        self.control_socket.unlink(missing_ok=True)
        self.events_socket.unlink(missing_ok=True)
        self.driver_socket.unlink(missing_ok=True)
        self.driver_socket.with_name("failure.json").unlink(missing_ok=True)
        try:
            await self._start()
        except BaseException as exc:
            self._phase = "failed"
            if isinstance(exc, Exception):
                # Report a bounded startup diagnosis, not Pi stderr or a traceback.
                detail = str(exc).splitlines()
                with suppress(OSError):
                    self._write_failure(startup_error=(detail[0] if detail else type(exc).__name__)[:240])
            for server in (self.control_server, self.events_server, self.driver_server):
                if server:
                    server.close()
            if self.rpc:
                await self.rpc.close(timeout=1)
                self.rpc = None
            raise
        self._monitor_pi()

    def _monitor_pi(self) -> None:
        if self.rpc is not None:
            self._process_monitor = asyncio.create_task(self._watch_pi_process(self.rpc))

    def _pi_sandbox(self, *, phase1: bool = False) -> ControlSandbox | None:
        extension_path = firestorm_extension(self.extra_args)
        if self.unsandboxed:
            return None
        readonly = phase1 and self.phase_handoff.phase1_readonly_workspace
        pin = self.driver_socket.with_name(CHECKOUT_PIN)
        refreshable = (
            self.profile.filesystem == "host_read_only" and self.profile.allows("stable_head")
            and not self.local_only and pin.is_file()
        )
        sandbox = prepare_session_sandbox(
            self.profile,
            self.session_dir,
            self.executable,
            worktree=self.cwd,
            bazel_cache_dir=self.bazel_cache_dir,
            artifact_dir=self.agent_artifacts,
            readable_paths=self.readable_paths,
            extension_path=extension_path,
            ledger_home=self.ledger_home,
            cache_root=self.cache_root,
            local_only=self.local_only,
            credentials_dir=self._credentials.path.parent,
            **(
                {"canonical_workspace": self.canonical_workspace, "activation_cache_dir": self.activation_cache_dir}
                if self.canonical_workspace or readonly
                else {}
            ),
            **({"readonly_workspace": True} if readonly else {}),
            **({"turn_fence": True} if phase1 and self.phase_handoff.mode == "first_write" else {}),
            **({"checkout_pin": pin} if refreshable else {}),
        )
        self._read_only_head = checkout_identity(self.cwd) if refreshable else None
        return sandbox

    async def _start(self) -> None:
        sandbox_failure = None
        try:
            sandbox = self._pi_sandbox(phase1=self._phase1)
        except (OSError, RuntimeError) as exc:
            if not self._phase1 or self.phase_handoff.mode != "plan":
                raise
            sandbox_failure = f"phase1_sandbox_{type(exc).__name__}"
            sandbox = None
        resume_session = self._ever_started and any(self.session_dir.glob("*.jsonl"))
        pi_cwd = sandbox.cwd if sandbox else self.cwd.resolve()
        started = self.journal.append(
            {"type": "runner_started", "cwd": str(self.cwd), "pi_cwd": str(pi_cwd)}, durable=True
        )
        write_birth_marker(
            self.driver_socket.parent / "birth.json",
            activation_id=self.activation_id,
            runner_sequence=started["sequence"],
            replace_stopped=self.allow_restart,
        )
        self._ever_started = True
        phase1_args = self.extra_args
        if self._phase1:
            handoff = self.phase_handoff
            if handoff.mode == "first_write":
                if not PHASE_HANDOFF_EXTENSION.is_file():
                    raise RuntimeError("Pi's phase handoff extension is unavailable")
                phase1_args += ("--extension", str(PHASE_HANDOFF_EXTENSION))
                self._workspace_dirty = await asyncio.to_thread(self._git_dirty)
            elif handoff.phase1_tools is not None:
                phase1_args = _without_pi_options(phase1_args, switches=set(), values={"--tools", "-t"})
                phase1_args += ("--tools", ",".join(handoff.phase1_tools)) if handoff.phase1_tools else ("--no-tools",)
        if sandbox_failure is not None:
            await self._replace_pi(failure=sandbox_failure)
        else:
            try:
                await self._launch_pi(sandbox, phase1_args, self.resume_pi_session_id, resume_session=resume_session)
            except (OSError, RuntimeError, TimeoutError) as exc:
                if not self._phase1 or self.phase_handoff.mode != "plan":
                    raise
                await self._replace_pi(failure=f"phase1_startup_{type(exc).__name__}")
        if resume_session and self._recovered_unsettled_turn and not self._state.get("isStreaming"):
            # The previous runner stopped mid-turn. Pi has resumed idle, so
            # give the dispatcher a durable settlement to drive forward.
            await self._on_pi_event({"type": "agent_settled", "aborted": True, "source": "runner_recovery"})
        self._reach_budget()
        started_at = datetime.fromisoformat(started["recorded_at"])
        if self.start_idle and "max_elapsed_seconds" in self.budget and self._activation_started_at is None:
            self._activation_started_at = started_at
        if self._activation_started_at is None and not self.start_idle:
            self._unprompted_watchdog = asyncio.create_task(self._watch_unprompted(started_at))
        elif self._activation_started_at is not None and "max_elapsed_seconds" in self.budget:
            self._budget_watchdog = asyncio.create_task(self._watch_budget_elapsed())
        self.control_server = await asyncio.start_unix_server(
            self._control_client, path=self.control_socket, limit=MAX_COMMAND_BYTES + 1
        )
        self.events_server = await asyncio.start_unix_server(
            self._events_client, path=self.events_socket, limit=MAX_COMMAND_BYTES + 1
        )
        self.driver_server = await asyncio.start_unix_server(
            self._driver_client, path=self.driver_socket, limit=MAX_DRIVER_COMMAND_BYTES
        )
        for path in (self.control_socket, self.events_socket, self.driver_socket):
            os.chmod(path, 0o600)
        self._arm_idle_compaction()

    async def _launch_pi(
        self,
        sandbox: ControlSandbox | None,
        args: tuple[str, ...],
        expected_id: str | None,
        *,
        resume_session: bool = False,
        phase2: bool = False,
    ) -> None:
        # Pi's ID lookup is scoped to the transcript header's cwd. Pass an
        # absolute file path, which also works inside the sandbox's same-path bind.
        transcript = worker_pi_transcript(self.session_dir, expected_id) if expected_id is not None else None
        # Capture the shared file boundary before Pi can append any entries for this activation.
        start_offset = complete_offset(transcript) if transcript is not None else 0
        pi_cwd = sandbox.cwd if sandbox else self.cwd.resolve()
        if phase2 and self._pi_cwd is not None and self._pi_cwd != pi_cwd:
            raise RuntimeError("phase handoff cannot change Pi's working directory")
        self._pi_cwd = pi_cwd
        # Separate from the installed extension used to construct the sandbox. These
        # paths are already included under the activation's read-only resource mount.
        resume_args = (*args, *(part for path in self.head_extensions for part in ("--extension", str(path))))
        resume_in_cwd = None
        if transcript is not None and expected_id is not None:
            saved_cwd = saved_transcript_cwd(transcript, expected_id)
            if saved_cwd and saved_cwd != str(pi_cwd):
                if phase2:
                    raise RuntimeError("phase handoff transcript has a different working directory")
                resume_in_cwd = transcript
            else:
                resume_args = (*resume_args, "--session", str(transcript))
        elif resume_session:
            resume_args = ("--continue", *resume_args)
        base_env = None
        if sandbox is not None:
            base_env = {**self.credential_env, **sandbox.env}
        elif self.unsandboxed:
            # Keep the runner's host environment and its activation-specific credentials.
            base_env = {**os.environ, **self.credential_env, "PI_CODING_AGENT_DIR": str(self._credentials.path.parent)}
            if self.ledger_home is not None:
                base_env["TATTLE_HOME"] = str(self.ledger_home.resolve())
        env = self.pi_environment()
        if sandbox and self._read_only_head is not None:
            env["FIRESTORM_CHECKOUT_PIN"] = str(self.driver_socket.with_name(CHECKOUT_PIN).resolve())
        if phase2:
            # Request overrides belong to the primary model, not the executor.
            env["FIRESTORM_MODEL_PARAMETERS"] = "{}"
        self.rpc = await PiRpcProcess.start(
            # Bubblewrap sets the guest cwd; the mount point need not exist on the host.
            cwd=self.cwd if self.canonical_workspace else pi_cwd,
            session_dir=self.session_dir.resolve() if sandbox else self.session_dir,
            on_event=self._on_pi_event,
            executable=sandbox.executable if sandbox else self.executable,
            extra_args=resume_args,
            command_prefix=sandbox.prefix if sandbox else (),
            base_env=base_env,
            env_overrides=env,
            resume_in_cwd=resume_in_cwd,
        )
        response = await self.rpc.command("get_state")
        if not response.get("success"):
            raise RuntimeError("Pi RPC get_state failed")
        self._state = response.get("data", {})
        if expected_id is not None and self._state.get("sessionId") != expected_id:
            raise RuntimeError("Pi opened a different session ID")
        opened = self._state.get("sessionFile")
        if transcript is not None and (not isinstance(opened, str) or Path(opened).resolve() != transcript):
            raise RuntimeError("Pi did not open the selected saved transcript")
        if phase2:
            model = self._state.get("model") or {}
            if (model.get("provider"), model.get("id")) != (
                self.phase_handoff.target_provider,
                self.phase_handoff.target_model,
            ):
                raise RuntimeError("Pi did not select the phase handoff target model")
        self._context_usage = None
        self._phase = "running"
        phase = (
            "running"
            if phase2 or self._state.get("isStreaming")
            else "settled"
            if self._last_settled_sequence
            else "idle"
        )
        self._summary.update(
            {
                "phase": "running",
                "agent_phase": phase,
                "pi_session_id": self._state.get("sessionId"),
                "is_streaming": bool(self._state.get("isStreaming", False)),
            }
        )
        ready = {"type": "runner_ready", "pi": self._state}
        if phase2:
            ready["phase_handoff_target"] = True
        if self.journal.compact:
            ready["native_summaries"] = True
            ready["pi"] = {key: self._state.get(key) for key in ("sessionId", "sessionFile", "thinkingLevel")}
            if isinstance(model := self._state.get("model"), dict):
                ready["pi"]["model"] = {key: model.get(key) for key in ("provider", "id", "contextWindow")}
        native_id = self._state.get("sessionId")
        if isinstance(opened, str) and valid_pi_session_id(native_id):
            path = Path(opened)
            if (
                path.is_absolute()
                and path.parent.resolve() == self.session_dir.resolve()
                and path.name.partition("_")[2] == f"{native_id}.jsonl"
                and not path.is_symlink()
            ):
                self._transcript_path = path.resolve()
                ready["transcript"] = {
                    "path": str(self._transcript_path),
                    "native_session_id": native_id,
                    "start_offset": start_offset,
                }
        if phase2 and self._transcript_path is None:
            raise RuntimeError("Pi did not expose a private phase handoff transcript")
        if self.start_idle:
            ready["start_idle"] = True
        ready_event = self.journal.append(ready, durable=True)
        if self.start_idle and phase == "idle":
            self._last_settled_sequence = ready_event["sequence"]
        await self._name_agent()

    def _held(self, sends: Any) -> None:
        """Record the sends Pi holds now, when they change: a page settles a held send as its key leaves them."""
        keys = list(sends)
        if keys == self._pi_queue_keys:
            return
        for gone in set(self._pi_queue_keys) - set(keys):
            self._steered.pop(gone, None)
        self._pi_queue_keys = keys
        self.journal.append({"type": "pi_queue", "command_ids": keys}, durable=True)

    def snapshot(self) -> dict[str, Any]:
        return {
            "activation_id": self.activation_id,
            "phase": self._phase,
            "is_streaming": bool(self._state.get("isStreaming", False)),
            "pi_session_id": self._state.get("sessionId"),
            "pi_session_file": self._state.get("sessionFile"),
            "last_sequence": self.journal.sequence,
            "capabilities": ["cancel_tool_call"] + (["live_transcript"] if self._transcript_path else []),
            "tool_timeouts": self.tool_timeouts,
            "chat_model": pi_chat_model(self._state),
            "compact_at_tokens": self.compact_at_tokens,
            "queued_prompts": list(self._pi_queue),
        }

    def driver_summary(self) -> dict[str, Any]:
        """Return only bounded operational fields; transcript text never enters this view."""
        fingerprint = self._auth_retry_fingerprint()
        result = dict(self._summary)
        result["usage"] = dict(self._summary["usage"])
        result["last_sequence"] = self.journal.sequence
        result["last_compaction_sequence"] = self._last_compaction_sequence
        result["phase"] = self._phase
        result["is_streaming"] = bool(self._state.get("isStreaming", False))
        result["active_tools"] = len(self._active_tools)
        result["compacting"] = bool(
            self._compaction_task or self._compaction_shutdown or self._state.get("isCompacting")
        )
        result["switching_model"] = self._model_switching
        result["pending_messages"] = self._has_unsettled_input()
        result["read_only_head"] = self._read_only_head
        result["pi_session_id"] = self._state.get("sessionId")
        result["role"] = self.session_class
        result["task_ref"] = self.task_ref
        result["interrupt"] = dict(self._interrupt) if self._interrupt else None
        # A ready conversation is intentionally unprompted, not missing its assignment.
        result["activation_started"] = self.start_idle or self._activation_started_at is not None
        result["start_idle"] = self.start_idle
        result["settled_sequence"] = self._last_settled_sequence
        if fingerprint and _auth_retry_id(self._last_settled_sequence, fingerprint) not in self._commands:
            result["auth_retry_fingerprint"] = fingerprint
        result["initial_status"] = "accepted" if self.start_idle and self._phase == "running" else self._initial_status()
        if self.journal.compact and self._transcript_path is not None:
            with suppress(OSError):
                result["native_committed_offset"] = complete_offset(self._transcript_path)
        return result

    def _initial_status(self) -> str:
        if self._initial_in_flight:
            return "sending"
        return self._commands.get(f"initial:{self.activation_id}", {}).get("status", "absent")

    async def _refresh_session_stats(self) -> None:
        self._context_usage = None
        if not self.rpc or self.rpc.process.returncode is not None:
            return
        try:
            response = await self.rpc.command("get_session_stats")
        except (RuntimeError, TimeoutError):
            return
        if not response.get("success"):
            return
        data = response.get("data") or {}
        context = data.get("contextUsage") or {}
        percent = context.get("percent")
        if isinstance(percent, (int, float)):
            self._summary["context_percent"] = float(percent)
        self._summary["session_tokens"] = data.get("tokens")
        tokens = context.get("tokens")
        window = context.get("contextWindow")
        self._context_usage = {
            "tokens": tokens if type(tokens) is int and tokens >= 0 else None,
            "context_window": window if type(window) is int and window > 0 else None,
            "percent": float(percent) if isinstance(percent, (int, float)) else None,
            "source": "pi",
        }

    def _track_compaction_activity(self, event: dict[str, Any]) -> None:
        kind = event["type"]
        if kind == "message_end":
            self._context_sequence = event["sequence"]
        elif (
            kind == "compaction_end"
            and (event.get("succeeded") or event.get("result"))
            and not (event.get("aborted") or event.get("errorMessage"))
        ):
            # Pi can also compact as part of a normal turn. It already covered these messages.
            self._compaction_checked = self._context_sequence
            self._last_compaction_sequence = event["sequence"]
        elif kind in {"auto_compaction_started", "auto_compaction_finished"}:
            # On replay, do not repeat an uncertain RPC or a recorded preflight failure.
            self._compaction_checked = max(self._compaction_checked, event["context_sequence"])

    def _has_unsettled_input(self) -> bool:
        # Pi may acknowledge before agent_start. "handled" normally completes a slash command,
        # but notice commands schedule a turn even when Pi reports that the command was handled.
        return (
            self._handoff_task is not None
            or bool(self._state.get("pendingMessageCount"))
            or any(
                command["status"] == "uncertain"
                or (
                    command["status"] == "accepted"
                    and command["intent_sequence"] > self._last_settled_sequence
                    and (command.get("triggers_turn") or (command.get("result") or {}).get("disposition") != "handled")
                )
                for command in self._commands.values()
            )
        )

    def _clear_model_error(self) -> None:
        self._summary.update(
            model_error=False, model_error_sequence=None, settled_model_error_sequence=None,
            model_error_provider=None, model_error_auth=False,
        )
        self._auth_provider = None
        self._auth_baseline = None

    def _observe_model_response(self, message: dict[str, Any]) -> None:
        self._clear_model_error()
        if message.get("stopReason") == "error":
            error = message.get("errorMessage")
            self._auth_provider = provider = _provider_key(message.get("provider"))
            self._summary.update(
                model_error=True,
                model_error_provider=provider.lower() if provider else None,
                model_error_auth=_is_model_auth_error(error),
            )

    def _settle_model_error(self, event: dict[str, Any], *, replay: bool = False) -> None:
        # Pi may retry before settling. Only the final response in this run counts.
        sequence = self._summary["model_error_sequence"]
        if event.get("aborted") or sequence is None or sequence <= self._last_settled_sequence:
            self._clear_model_error()
            return
        self._summary["settled_model_error_sequence"] = sequence
        if replay:
            # Compact journals don't retain the original provider response.
            # Older settlements without a classification never auto-retry.
            self._auth_provider = _provider_key(event.get("model_error_provider_key", event.get("model_error_provider")))
            self._summary["model_error_provider"] = self._auth_provider.lower() if self._auth_provider else None
            self._summary["model_error_auth"] = event.get("model_error_auth") is True
            self._restore_auth_baseline(event)
            return
        provider = self._auth_provider
        auth = self._summary["model_error_auth"]
        event.update(
            model_error_sequence=sequence, model_error_provider=self._summary["model_error_provider"],
            model_error_provider_key=provider, model_error_auth=auth,
        )
        if auth and provider and self.profile.lifecycle == "conversation":
            self._auth_baseline = self._credentials.settlement_baseline(provider)
            event.update(auth_baseline=self._auth_baseline, auth_cache_path=str(self._credentials.path))

    def _restore_auth_baseline(self, event: dict[str, Any]) -> None:
        # A restarted activation may have a different launch-bound cache.
        # Digests from the old directory cannot prove a rotation in the new one.
        if event.get("auth_cache_path") == str(self._credentials.path):
            self._auth_baseline = event.get("auth_baseline")

    def _auth_retry_fingerprint(self) -> str | None:
        provider = self._auth_provider
        current_provider = (self._state.get("model") or {}).get("provider")
        if (
            self.profile.lifecycle != "conversation"
            or self._phase != "running"
            or self._summary["agent_phase"] != "settled"
            or self._summary["settled_model_error_sequence"] is None
            or not self._summary["model_error_auth"]
            or not provider
            or (current_provider is not None and provider != _provider_key(current_provider))
            or self._state.get("isStreaming")
            or self._state.get("isCompacting")
            or self._compaction_task
            or self._compaction_shutdown
            or self._model_switching
            or self._stop_command_id
            or self._interrupt
            or self._pending_causal_command
            or self._active_tools
            or self._has_unsettled_input()
        ):
            return None
        current = self._credentials.fingerprint(provider)
        if self._auth_baseline is None:
            if current is not None:
                # No trustworthy pre-failure observation. The first valid read
                # only arms this settlement. Persist it so reopening can't miss
                # the next rotation by treating it as the first read again.
                self.journal.append(
                    {
                        "type": "auth_baseline_observed", "settled_sequence": self._last_settled_sequence,
                        "auth_cache_path": str(self._credentials.path), "auth_baseline": current,
                    },
                    durable=True,
                )
                self._auth_baseline = current
            return None
        return current if current and current != self._auth_baseline else None

    def _automatic_compaction_enabled(self) -> bool:
        # The bound lifecycle, not whether Pi opened a saved transcript, tells
        # us whether the activation is meant to stay available between turns.
        return self.profile.lifecycle == "conversation" and self.idle_compaction_seconds > 0

    def _can_compact(self, *, manual: bool = False) -> bool:
        return (
            (manual or (self._automatic_compaction_enabled() and self._context_sequence > self._compaction_checked))
            and self._phase == "running"
            and self.rpc is not None
            and self.rpc.process.returncode is None
            and (self._summary["agent_phase"] == "settled" or (manual and self._summary["agent_phase"] == "idle"))
            and (manual or self._summary["settled_model_error_sequence"] is None)
            and not self._state.get("isStreaming")
            and not self._active_tools
            and not self._pending_causal_command
            and not self._model_switching
            and not self._stop_command_id
            and not self._interrupt
            and self._summary["budget"]["state"] == "within"
            and not suspension_clock(self.journal.path.parent)[0]
            and not self._has_unsettled_input()
        )

    def _arm_idle_compaction(self) -> None:
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        if self._summary["agent_phase"] == "settled" and self._context_sequence <= self._compaction_checked:
            self._live_detach_pending = False
        if self._can_compact() and not self._compaction_task:
            delay, reason = (0, "detach") if self._live_detach_pending else (self.idle_compaction_seconds, "idle")
            self._idle_timer = asyncio.get_running_loop().call_later(delay, self._start_compaction, reason)

    def _start_compaction(self, reason: str) -> bool:
        if self._compaction_task:
            return True
        if not self._can_compact():
            return False
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None
        self._live_detach_pending = False
        self._compaction_task = asyncio.create_task(
            self._compact(reason, self._context_sequence, self._last_settled_sequence)
        )
        return True

    async def _compact(self, reason: str, sequence: int, settled_sequence: int) -> dict[str, Any]:
        rpc = self.rpc
        assert rpc is not None  # _start_compaction only schedules a live runner.
        fields = {"reason": reason, "context_sequence": sequence}
        compact_rpc: asyncio.Task[dict[str, Any]] | None = None
        result: dict[str, Any] = {"status": "skipped"}
        try:
            async with asyncio.timeout(COMPACTION_TIMEOUT_SECONDS):
                manual = reason == "owner"
                tokens = None
                if not manual:
                    stats = await rpc.command("get_session_stats")
                    tokens = ((stats.get("data") or {}).get("contextUsage") or {}).get("tokens")
                    if not stats.get("success") or type(tokens) is not int or tokens <= self.min_compaction_tokens:
                        return result
                state = await rpc.command("get_state")
                data = state.get("data") or {}
                # Pi's compact command aborts pending work. Check both Pi and the host just
                # before issuing it, and keep new prompts out until the RPC finishes.
                if (
                    not state.get("success")
                    or data.get("isStreaming") is not False
                    or data.get("isCompacting")
                    or data.get("pendingMessageCount")
                    or sequence != self._context_sequence
                    or settled_sequence != self._last_settled_sequence
                    or not self._can_compact(manual=manual)
                ):
                    return result
                await self._on_pi_event({"type": "auto_compaction_started", **fields, "context_tokens": tokens})
                # Keep the RPC pending across our deadline so abort can wait for its terminal response.
                compact_rpc = asyncio.create_task(rpc.command("compact", timeout=None))
                response = await asyncio.shield(compact_rpc)
                if response.get("success"):
                    data = response.get("data") or {}
                    result = {"status": "succeeded"}
                    for key in ("tokensBefore", "estimatedTokensAfter"):
                        if type(data.get(key)) is int:
                            result[key] = data[key]
                else:
                    result = {"status": "failed", "error": str(response.get("error", "Pi rejected compact"))[:300]}
        except TimeoutError:
            result = {"status": "timed_out"}
            if compact_rpc is not None and not compact_rpc.done():
                # Only the terminal compact response proves Pi can no longer write
                # the result. An abort acknowledgment alone is not that proof.
                try:
                    async with asyncio.timeout(COMPACTION_ABORT_TIMEOUT_SECONDS):
                        await rpc.command("abort")
                        await asyncio.shield(compact_rpc)
                except (OSError, RuntimeError, TimeoutError):
                    pass
        except (OSError, RuntimeError) as exc:
            result = {"status": "failed", "error": str(exc)[:300]}
        except asyncio.CancelledError:
            result = {"status": "cancelled"}
            raise
        finally:
            # Even a below-threshold check or a failed attempt consumes this context sequence.
            self._compaction_checked = max(sequence, self._compaction_checked)
            if compact_rpc is not None and (
                not compact_rpc.done() or compact_rpc.cancelled() or compact_rpc.exception() is not None
            ):
                # Losing the RPC response does not stop Pi. Fence prompts and
                # stop acknowledgments until the close path has reaped Pi.
                self._compaction_shutdown = True
                self._phase = "stopping"
                self._watchdog_exit = True
                result["recovery"] = "stopping_runner"
                compact_rpc.cancel()
            try:
                if self._compaction_shutdown and compact_rpc is not None:
                    await asyncio.gather(compact_rpc, return_exceptions=True)
                if compact_rpc is not None or result["status"] not in {"skipped", "cancelled"}:
                    await self._on_pi_event(
                        {"type": "auto_compaction_finished", **fields, "started": compact_rpc is not None, **result}
                    )
            finally:
                self._compaction_task = None
                if self._compaction_shutdown:
                    self._stop_event.set()
                else:
                    self._arm_idle_compaction()
        return result

    def _write_failure(self, **fields: Any) -> None:
        initial = self._commands.get(f"initial:{self.activation_id}")
        marker = self.driver_socket.with_name("failure.json")
        temporary = marker.with_name(f".failure.{os.getpid()}.json")
        with temporary.open("w") as stream:
            json.dump(
                {
                    "activation_id": self.activation_id,
                    "journal_sequence": self.journal.sequence,
                    "initial_status": initial["status"] if initial else "absent",
                    "runner_pid": os.getpid(),
                    **fields,
                },
                stream,
                separators=(",", ":"),
            )
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, 0o600)
        os.replace(temporary, marker)
        directory = os.open(marker.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    async def _watch_pi_process(self, rpc: PiRpcProcess) -> None:
        return_code = await rpc.process.wait()
        # The last turn fence can already be in the pipe when wait() returns.
        if self.phase_handoff is not None:
            await rpc.drain_events(timeout=4)
        if rpc is not self.rpc or self._retiring_pi or self._handoff_task is not None:
            return
        if self._phase1 and self.phase_handoff.mode == "plan" and self._begin_handoff("phase1_process_exit"):
            return
        if self._phase not in {"stopping", "exited"}:
            self._phase = "unknown"
            self._summary["phase"] = "unknown"
            self.journal.append({"type": "pi_process_exited", "return_code": return_code}, durable=True)
            try:
                self._write_failure(pi_returncode=return_code)
            finally:
                async with self._event_condition:
                    self._event_condition.notify_all()
                self._stop_event.set()

    def _git_dirty(self) -> bool | None:
        try:
            result = subprocess.run(
                ["git", "-c", "core.fsmonitor=false", "status", "--porcelain"],
                cwd=self.cwd,
                env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"},
                capture_output=True,
                timeout=3,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        return bool(result.stdout) if result.returncode == 0 else None

    async def _detect_shell_write(self) -> None:
        if self._turn_ran_shell and not self._turn_mutated:
            dirty = await asyncio.to_thread(self._git_dirty)
            self._turn_mutated = self._workspace_dirty is False and dirty is True
            self._workspace_dirty = dirty
        self._turn_ran_shell = False

    def _handoff_allowed(self) -> bool:
        return (
            self._phase1
            and self._phase == "running"
            and not self._stop_event.is_set()
            and not self._interrupt
            and self._summary["budget"]["state"] == "within"
        )

    def _capture_handoff_offset(self) -> None:
        if self._handoff_end_offset is None and self._transcript_path is not None:
            with suppress(OSError):
                self._handoff_end_offset = complete_offset(self._transcript_path)

    def _begin_handoff(self, failure: str | None = None) -> bool:
        if not self._handoff_allowed() or self._handoff_task is not None:
            return False
        self._capture_handoff_offset()
        self._retiring_pi = True  # Fence late events before yielding to the RPC reader.
        self._handoff_task = asyncio.create_task(self._drive_handoff(failure))
        return True

    async def _drive_handoff(self, failure: str | None) -> None:
        try:
            await self._replace_pi(failure=failure)
        except Exception as exc:  # noqa: BLE001 -- the supervisor must never abandon a fenced activation.
            self._phase = "unknown"
            self._stop_event.set()
            self.journal.append({"type": "phase_handoff_failed", "reason": type(exc).__name__}, durable=True)
            with suppress(OSError):
                detail = str(exc).partition("\n")[0][:180] or type(exc).__name__
                self._write_failure(startup_error=f"Phase handoff failed: {detail}")
        finally:
            self._handoff_task = None
            if not self._stop_event.is_set() and self.rpc is not None:
                self._monitor_pi()
                self._arm_idle_compaction()
            async with self._event_condition:
                self._event_condition.notify_all()

    async def _replace_pi(self, *, failure: str | None) -> None:
        handoff = self.phase_handoff
        old_model = pi_chat_model(self._state) or {}
        provider = old_model.get("provider") or _last_pi_option(self.extra_args, "--provider")
        model = old_model.get("model") or _last_pi_option(self.extra_args, "--model")
        event_fields = {
            "mode": handoff.mode,
            "from_model": f"{provider}/{model}" if provider and model else None,
            "to_model": f"{handoff.target_provider}/{handoff.target_model}",
        }
        self._retiring_pi = True
        # A cancellation already admitted against the planner must finish
        # inspecting that child, not accidentally abort or inspect its successor.
        async with self._tool_cancel_lock:
            if self.rpc is not None:
                await self.rpc.close(timeout=2)
            self.rpc = None
        if self._stop_event.is_set():
            return
        old_path = self._transcript_path
        end_offset = self._handoff_end_offset
        boundary = (
            {"transcript_end_offset": end_offset, "native_session_id": self._state.get("sessionId")}
            if end_offset is not None
            else {}
        )
        self._phase1 = False
        for tool_call_id in tuple(self._active_tools):
            self._finish_tool(tool_call_id)
        self._live_transcript = LiveTranscript()
        self._live_activity = None
        self._pending_native_anchor = self._first_output_at = None
        self._transcript_path = None
        self._clear_model_error()
        self._summary.update(settled_aborted=False, context_percent=None, session_tokens=None)
        forked_id = None
        if failure is None:
            try:
                if old_path is None or not end_offset:
                    raise ValueError("no committed private Phase 1 transcript")
                rewrite = handoff.rewrite_opening_user
                if rewrite is not None and self._phase1_opening is not None:
                    rewrite = self._phase1_opening["message"]  # Preserve expanded attachment references.
                forked_id = await asyncio.to_thread(self._fork_handoff_session, old_path, end_offset, rewrite)
            except (OSError, ValueError, RecursionError) as exc:
                failure = f"fork_{type(exc).__name__}"
        self.journal.append(
            {
                "type": "phase_handoff_started",
                **event_fields,
                **boundary,
                "forked_session_id": forked_id,
            },
            durable=True,
        )
        if failure is not None:
            self.journal.append({"type": "phase_handoff_fallback", **event_fields, "reason": failure}, durable=True)
        if self._stop_event.is_set():
            return
        if self._summary["budget"]["state"] != "within":
            self._retiring_pi = False
            await self._on_pi_event({"type": "agent_settled", "aborted": True, "source": "phase_handoff"})
            return
        args = _without_pi_options(self.extra_args, switches=set(), values={"--provider", "--model", "--thinking"})
        args += ("--provider", handoff.target_provider, "--model", handoff.target_model)
        if handoff.target_thinking is not None:
            args += ("--thinking", handoff.target_thinking)
        self._retiring_pi = False
        await self._launch_pi(self._pi_sandbox(), args, forked_id, phase2=True)
        fields = self._phase1_opening
        self._phase1_opening = None
        if fields is not None and not self._stop_event.is_set() and self._summary["budget"]["state"] == "within":
            if forked_id is not None:
                fields = {"message": handoff.continuation_prompt}
            elif handoff.mode == "first_write":
                fields = {
                    **fields,
                    "message": fields["message"]
                    + "\n\n"
                    + handoff.continuation_prompt
                    + "\nThe previous phase edited this worktree. Inspect the existing changes (git status and git diff) before continuing.",
                }
            self._pending_causal_command = f"initial:{self.activation_id}"
            response = await self.rpc.command("prompt", **fields)
            if not response.get("success") or (response.get("data") or {}).get("disposition") == "handled":
                raise RuntimeError("Pi did not accept the phase handoff prompt")
        elif fields is not None and not self._stop_event.is_set():
            await self._on_pi_event({"type": "agent_settled", "aborted": True, "source": "phase_handoff"})
        elif fields is None:
            # Phase 1 could not boot (or exited before the driver submitted input).
            # The ordinary initial admission will now prompt the fresh target.
            self._unforked_before_prompt = True
        self.journal.append(
            {"type": "phase_handoff_completed", **event_fields, "forked_session_id": forked_id}, durable=True
        )

    def _fork_handoff_session(self, source: Path, end_offset: int, rewrite: str | None) -> str:
        if source.is_symlink():
            raise ValueError("Pi handoff source must not be a symlink")
        with tempfile.TemporaryDirectory(dir=self.session_dir) as temp:
            staging = Path(temp) / "fork.jsonl"
            session_id = fork_pi_session(source, staging, source_end_offset=end_offset, rewrite_opening_user=rewrite)
            if saved_transcript_cwd(staging, session_id) != str(self._pi_cwd):
                raise ValueError("Pi handoff source changed its working directory")
            staging.rename(self.session_dir / f"fork_{session_id}.jsonl")
        return session_id

    async def _name_agent(self) -> None:
        """Keep the name the Pi session has; give it Firestorm's if it has none."""
        existing = self._state.get("sessionName")
        if isinstance(existing, str) and existing.strip():
            self._summary["agent_name"] = existing
            self.journal.append(
                {"type": "agent_named", "name": existing, "source": "pi", "agent_id": self.assigned_name}, durable=True
            )
            return
        # Set first, so Pi's echo of this very change is not taken for a name the agent chose.
        self._summary["agent_name"] = self.assigned_name
        response = await self.rpc.command("set_session_name", name=self.assigned_name)
        if not response.get("success"):
            self._summary.pop("agent_name", None)
            self.journal.append(
                {
                    "type": "runner_diagnostic",
                    "text": f"Pi refused the session name: {response.get('error', 'unknown')}"[:300],
                }
            )
            return
        self.journal.append(
            {"type": "agent_named", "name": self.assigned_name, "source": "firestorm", "agent_id": self.assigned_name},
            durable=True,
        )

    def _keep_file(self, name: str, digest: str, data: bytes) -> Path:
        """Keep an attachment beside the transcript, where the prompt that names it can always find it.

        Beside the transcript, not in this activation's artifacts: the prompt naming it outlives the activation (a
        chat that wakes resumes it under a new one), every sandbox policy mounts it read-only (control_sandbox.py), and
        a fork copies it. Named by content, so the same file sent twice is kept once."""
        folder = session_files(self.session_dir.resolve()) / "attachments"
        folder.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = folder / f"{digest[:12]}-{re.sub(r'[^A-Za-z0-9._-]', '_', name)[:120]}"
        if not path.exists():
            staging = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
            staging.write_bytes(data)
            os.chmod(staging, 0o600)
            os.replace(staging, path)
        return path

    def _attachment_block(self, name: str, digest: str, data: bytes, *, image: bool) -> str | None:
        """How one attachment reads in the prompt: its path, and text small enough to include, included.

        Every attachment is kept at a path the agent can open again (after compaction, or to hand to a tool). Text up
        to INLINE_TEXT_BYTES is in the prompt too; larger text is only at its path. An image reaches the model inline
        (Pi's images field), so its block only names where it is kept. A session with no tool to read a file gets no
        paths: small text inline, images inline, and larger text refused."""
        reads = self._reads_files()
        if image:
            if not reads:
                return None
            body = "Sent with this message as an image."
        else:
            text = decode_text(data)
            if len(data) > INLINE_TEXT_BYTES:
                if not reads:
                    raise ValueError(UNREADABLE_TEXT_ERROR)
                kib = len(data) / 1024
                size = f"{kib / 1024:.1f} MiB" if kib >= 1024 else f"{kib:.1f} KiB"
                body = f"Too large to include here ({size}): read it from its path with your tools."
            elif not reads:
                return f'<attached_file name="{escape(name)}">\n{text}{ATTACHED_FILE_END}'
            else:
                body = text
        path = self._keep_file(name, digest, data)
        return (
            f'<attached_file name="{escape(name)}" path="{escape(str(path))}" bytes="{len(data)}">\n'
            f"{body}{ATTACHED_FILE_END}"
        )

    def _reads_files(self) -> bool:
        """Whether this session's agent has a tool that reads a file: not text-only, nor a tool list without one."""
        args = list(self.extra_args)
        if "--no-tools" in args:
            return False
        if "--tools" in args:
            listed = args[args.index("--tools") + 1] if args.index("--tools") + 1 < len(args) else ""
            return bool({"read", "bash"} & set(listed.split(",")))
        return True

    def _public_user_message(self, message: dict[str, Any]) -> list[dict[str, Any]]:
        content = message.get("content")
        if isinstance(content, str):
            parts = [message]
            text_key = "content"
        elif isinstance(content, list):
            parts = [part for part in content if isinstance(part, dict)]
            text_key = "text"
        else:
            return []
        expanded_refs = []
        image_refs = []
        for part in parts:
            text = part.get(text_key)
            if isinstance(text, str) and (matched := attached_prompt(text)):
                part[text_key], expanded_refs = matched
            if part.get("type") == "image" and isinstance(part.get("data"), str):
                try:
                    digest = hashlib.sha256(base64.b64decode(part.pop("data"), validate=True)).hexdigest()
                except (ValueError, base64.binascii.Error):
                    continue
                if digest in self._image_refs:
                    image_refs.append(self._image_refs[digest])
        return expanded_refs or image_refs

    async def _on_pi_event(self, event: dict[str, Any]) -> None:
        event_type = str(event.get("type", "unknown"))
        if self._retiring_pi:
            return
        if (
            self.phase_handoff is not None
            and self.phase_handoff.mode == "first_write"
            and event_type == "extension_ui_request"
            and event.get("method") == "confirm"
            and event.get("title") == "firestorm:phase-handoff"
        ):
            if self._phase1:
                await self._detect_shell_write()
            fence = self._turn_mutated and self._handoff_allowed()
            if fence:
                # Aborting Pi can append a synthetic aborted response. Freeze
                # the complete tool batch, not that later, non-model turn.
                self._capture_handoff_offset()
            with suppress(ConnectionError):
                await self.rpc.respond_to_confirmation(event["id"], fence)
            return
        if self._phase1 and self.phase_handoff.mode == "first_write":
            tool = event.get("toolName")
            if event_type == "tool_execution_start" and tool in ("bash", "codemode"):
                self._turn_ran_shell = True
            elif event_type == "tool_execution_end":
                if tool in ("bash", "codemode"):
                    self._turn_ran_shell = True
                elif tool in ("edit", "write") and not event.get("isError"):
                    self._turn_mutated = True
        if event_type == "agent_settled" and self._phase1:
            if self.phase_handoff.mode == "plan":
                failure = "phase1_aborted" if event.get("aborted") else self._phase1_model_failure
                if self._begin_handoff(failure):
                    # The planner settled, not the activation. The handoff
                    # receipt seals its native bytes without publishing idle.
                    return
            self._phase1 = False  # A no-write or interrupted run settles normally; never re-arm.
            self._phase1_opening = None
        now = EventJournal._timestamp()
        self._summary["last_event_at"] = now
        if event_type.startswith("tool_execution_"):
            self._summary["last_tool_activity_at"] = now
        if self._transcript_path is not None:
            try:
                self._live_transcript.observe(event, self._transcript_path)
            except (OSError, UnicodeError):
                pass  # Disposable updates cannot take the durable runner offline.
        native_anchor = None
        if self.journal.compact:
            if event_type == "message_end" and (anchor := _message_anchor(event.get("message"))) is not None:
                self._pending_native_anchor = anchor
            elif event_type in {"turn_end", "agent_settled"}:
                native_anchor = self._pending_native_anchor
                self._pending_native_anchor = None
        projected = durable_runner_event(event)
        if projected is None:
            if self._first_output_at is None and is_assistant_delta(event):
                self._first_output_at = now
            # Coalesce to a single body-free activity snapshot. Do not allocate a
            # journal sequence or make Pi wait for any tail client to drain.
            if (activity := activity_for_event(event)) is not None:
                live = (self.journal.sequence, activity)
                if live != self._live_activity:
                    self._live_activity = live
                    async with self._event_condition:
                        self._event_condition.notify_all()
            return
        if self.journal.compact:
            event = projected.copy()
            if event_type == "message_end" and isinstance(message := event.get("message"), dict):
                event["message"] = message.copy()  # _bothash_event mutates its input.
        else:
            event = copy.deepcopy(projected)
        if event_type == "session_info_changed":
            name = event.get("name")
            if isinstance(name, str) and name.strip() and name != self._summary.get("agent_name"):
                # The agent named itself: that is its name from now on.
                self._summary["agent_name"] = name
                self.journal.append(
                    {"type": "agent_named", "name": name, "source": "pi", "agent_id": self.assigned_name}, durable=True
                )
        bothash = None
        if event_type in CLEAR_FIRST_OUTPUT_EVENTS:
            self._first_output_at = None
        if event_type == "agent_start":
            self._clear_model_error()
            self._summary["agent_phase"] = "running"
            event["causal_command_id"] = self._pending_causal_command
            self._pending_causal_command = None
        elif event_type == "agent_settled":
            self._summary["agent_phase"] = "settled"
            self._settle_model_error(event)
            self._summary["settled_aborted"] = bool(event.get("aborted"))
            # Pi's queues are not drained by settling: an aborted turn (a cancelled tool) can settle with steering
            # still held. Only Pi's own queue_update (a dequeue, or clear_queue) lets a held send go.
        elif event_type == "queue_update":
            self._pi_held = _queue_entries(event, self._steered, self._pi_held)
            entries = [entry for kind in ("steering", "followUp") for entry in self._pi_held.get(kind, [])]
            self._pi_queue = _queued_prompts(entries)
            self._held(send for send, _ in entries if send is not None)
        elif (
            event_type == "message_end"
            and isinstance(event.get("message"), dict)
            and event["message"].get("role") == "assistant"
        ):
            bothash = _bothash_event(event["message"])
            if self._first_output_at is not None:
                # Preserve first-output timing without persisting individual deltas.
                event["first_output_at"] = self._first_output_at
                self._first_output_at = None
            self._summary["last_model_response_at"] = now
            self._accumulate_usage(event["message"])
            stop_reason = event["message"].get("stopReason")
            self._observe_model_response(event["message"])
            if self._phase1:
                self._phase1_model_failure = (
                    f"phase1_model_{stop_reason}" if stop_reason in ("error", "length", "aborted") else None
                )
        if event_type == "agent_start":
            self._state["isStreaming"] = True
        elif event_type == "agent_settled":
            self._state["isStreaming"] = False
        message = event.get("message")
        if (
            not self.journal.compact
            and event_type in {"message_start", "message_end"}
            and isinstance(message, dict)
            and message.get("role") == "user"
        ):
            attachments = self._public_user_message(message)
            if attachments:
                event["attachments"] = attachments
        elif not self.journal.compact and event_type == "queue_update":
            for key in ("steering", "followUp"):
                queued = event.get(key)
                if isinstance(queued, list):
                    for index, text in enumerate(queued):
                        if isinstance(text, str) and (matched := attached_prompt(text)):
                            queued[index] = matched[0]
        try:
            if self.journal.compact:
                lifecycle = _pi_lifecycle(event)
                if lifecycle is None:
                    if (activity := activity_for_event(event)) is not None:
                        self._live_activity = (self.journal.sequence, activity)
                    async with self._event_condition:
                        self._event_condition.notify_all()
                    return
                if lifecycle["type"] in _NATIVE_FENCES and self._transcript_path is not None:
                    handoff_offset = self._handoff_end_offset if self._phase1 and event_type == "turn_end" else None
                    lifecycle["native_through"] = (
                        handoff_offset if handoff_offset is not None else complete_offset(self._transcript_path)
                    )
                    if self.phase_handoff is not None or self._recovered_handoff:
                        lifecycle["native_session_id"] = self._state.get("sessionId")
                    if native_anchor is not None:
                        lifecycle["native_anchor"] = native_anchor
            else:
                lifecycle = event
            record = self.journal.append(
                lifecycle, durable=event_type in _DURABLE_EVENTS or "native_through" in lifecycle
            )
            if bothash is not None:
                self.journal.append({**bothash, "message_sequence": record["sequence"]}, durable=True)
        except OSError:
            # A lost event breaks the sequence contract. End this runner so the
            # dispatcher can reconcile it instead of displaying a live stall.
            self._phase = "unknown"
            self._stop_event.set()
            raise
        tool_call_id = event.get("toolCallId")
        if event_type == "tool_execution_start" and isinstance(tool_call_id, str):
            tool_name = str(event.get("toolName") or "tool")
            self._active_tools[tool_call_id] = tool_name
            timeout = self.tool_timeouts.get(tool_name, self.tool_timeouts.get("default"))
            if timeout:
                self._tool_watchdogs[tool_call_id] = asyncio.create_task(
                    self._watch_tool_timeout(tool_call_id, timeout)
                )
        elif event_type == "tool_execution_end" and isinstance(tool_call_id, str):
            self._finish_tool(tool_call_id)
        if event_type == "turn_end" and self._phase1 and self.phase_handoff.mode == "first_write":
            await self._detect_shell_write()
            if self._turn_mutated and not self._active_tools:
                self._begin_handoff()
            self._turn_mutated = False
        if event_type == "message_end" and isinstance(message, dict) and message.get("role") == "assistant":
            self._summary["model_error_sequence"] = record["sequence"] if self._summary["model_error"] else None
        if event_type == "agent_settled":
            self._last_settled_sequence = record["sequence"]
        if event_type == "message_end":
            self._reach_budget()
        self._track_compaction_activity(record)
        if event_type in {"agent_start", "agent_settled", "message_end", "tool_execution_end"}:
            self._arm_idle_compaction()
        self._summary["last_sequence"] = self.journal.sequence
        async with self._event_condition:
            self._event_condition.notify_all()

    def _finish_tool(self, tool_call_id: str) -> None:
        self._active_tools.pop(tool_call_id, None)
        timeout = self._tool_watchdogs.pop(tool_call_id, None)
        if timeout:
            timeout.cancel()

    async def _watch_tool_timeout(self, tool_call_id: str, seconds: int) -> None:
        try:
            await asyncio.sleep(seconds)
            if tool_call_id in self._active_tools:
                asyncio.create_task(
                    self.cancel_tool_call(
                        tool_call_id,
                        f"timeout:{hashlib.sha256(tool_call_id.encode()).hexdigest()[:24]}",
                        reason="timeout",
                    )
                )
        except asyncio.CancelledError:
            return

    async def cancel_tool_call(self, tool_call_id: str, command_id: str, *, reason: str = "owner") -> dict[str, Any]:
        """Abort Pi's current turn only if this exact call is still pending."""
        if (
            not isinstance(tool_call_id, str)
            or not tool_call_id
            or len(tool_call_id) > 512
            or not isinstance(command_id, str)
            or not command_id
            or len(command_id) > 128
            or reason not in {"owner", "timeout"}
        ):
            raise ValueError("invalid tool cancellation request")
        async with self._tool_cancel_lock:
            if (
                not self.rpc
                or self._phase != "running"
                or self._interrupt
                or self._stop_command_id
                or self._handoff_task
            ):
                raise RuntimeError("activation is unavailable for tool cancellation")
            if tool_call_id not in self._active_tools:
                return {"command_id": command_id, "status": "already_finished"}
            tool_name = self._active_tools[tool_call_id]
            settled_before = self._last_settled_sequence
            self.journal.append(
                {
                    "type": "tool_cancel_requested",
                    "command_id": command_id,
                    "toolCallId": tool_call_id,
                    "toolName": tool_name,
                    "reason": reason,
                },
                durable=True,
            )
            try:
                response = await self.rpc.command("abort", request_id=command_id)
                if not response.get("success"):
                    raise RuntimeError(response.get("error", "Pi rejected abort"))
                state = await self.rpc.command("get_state")
                if not state.get("success") or state.get("data", {}).get("isStreaming") is not False:
                    raise RuntimeError("Pi did not confirm an idle turn")
                self._state = state["data"]
            except Exception as exc:
                self.journal.append(
                    {
                        "type": "tool_cancel_uncertain",
                        "command_id": command_id,
                        "toolCallId": tool_call_id,
                        "toolName": tool_name,
                        "error": str(exc)[:500],
                    },
                    durable=True,
                )
                return {"command_id": command_id, "status": "uncertain"}
            if self._last_settled_sequence == settled_before:
                await self._on_pi_event({"type": "agent_settled", "aborted": True, "source": "tool_cancel"})
            affected = list(self._active_tools.items())
            for active_id, active_name in affected:
                self.journal.append(
                    {
                        "type": "tool_cancel_confirmed",
                        "command_id": command_id,
                        "toolCallId": active_id,
                        "toolName": active_name,
                        "reason": reason,
                    },
                    durable=True,
                )
                self._finish_tool(active_id)
            self._summary["last_sequence"] = self.journal.sequence
            return {
                "command_id": command_id,
                "status": "confirmed",
                "tool_call_id": tool_call_id,
                "affected_tools": len(affected),
            }

    async def _pi_state(self) -> dict[str, Any]:
        if not self.rpc:
            raise RuntimeError("Pi is not available")
        try:
            response = await self.rpc.command("get_state", timeout=3)
        except TimeoutError as exc:
            raise RuntimeError("Pi timed out reporting session state") from exc
        data = response.get("data")
        if not response.get("success") or not isinstance(data, dict):
            raise RuntimeError(response.get("error") or "Pi did not report session state")
        self._state = data
        return data

    async def _slash_model(self, arguments: str) -> dict[str, Any]:
        assert self.rpc is not None
        before = pi_chat_model(await self._pi_state())
        if not before:
            raise RuntimeError("Pi did not report an active model")
        current = f"Active model: {before['provider']}/{before['model']} ({before['thinking'] or 'unknown'} effort)."
        if not arguments:
            return {"feedback": f"{current} {MODEL_USAGE}", "chat_model": before}
        try:
            provider, model, effort = parse_model_switch(arguments)
        except ValueError:
            return {"error": f"Invalid model selection. {current} {MODEL_USAGE}", "chat_model": before}
        if (
            self._phase != "running"
            or self._stop_command_id
            or self._interrupt
            or self._compaction_task
            or self._state.get("isStreaming") is not False
            or self._state.get("isCompacting")
            or self._active_tools
            or self._pending_causal_command
            or self._has_unsettled_input()
            or suspension_clock(self.journal.path.parent)[0]
        ):
            return {"error": f"Wait for Pi to be idle before switching models. {current}", "chat_model": before}

        error = None
        try:
            response = await self.rpc.command("set_model", provider=provider, modelId=model, timeout=5)
            selected = response.get("data") or {}
            if not response.get("success"):
                error = response.get("error") or "Pi rejected the model switch"
            elif (selected.get("provider"), selected.get("id")) != (provider, model):
                error = "Pi did not confirm the requested model"
            elif level := effort or before["thinking"]:
                # Pi's set_model may apply a per-model default instead of keeping the old effort.
                response = await self.rpc.command("set_thinking_level", level=level, timeout=5)
                if not response.get("success"):
                    error = response.get("error") or "Pi rejected the requested effort"
        except TimeoutError:
            error = "Pi model RPC timed out"
        except (OSError, RuntimeError) as exc:
            error = f"Pi model RPC failed: {exc}"

        after = pi_chat_model(await self._pi_state())
        if not after or not after["thinking"]:
            raise RuntimeError("Pi did not confirm the active model and effort after the switch attempt")
        details: dict[str, Any] = {"chat_model": after}
        if after != before or (not error and (after["provider"], after["model"]) == (provider, model)):
            self._context_usage = None
            details["model_sequence"] = self.journal.sequence + 1
            await self._on_pi_event(
                {
                    "type": "chat_model_changed",
                    "chat_model": after,
                    "context_window": self._state["model"].get("contextWindow"),
                }
            )
        active = f"Active model: {after['provider']}/{after['model']} ({after['thinking']} effort)."
        if not error and (after["provider"], after["model"]) != (provider, model):
            error = "Pi did not confirm the requested model"
        if not error and effort is not None and after["thinking"] != effort:
            error = f"Pi did not apply {effort} effort to this model"
        if error:
            return {"error": f"{error}. {active}", **details}
        return {"feedback": active, **details}

    async def _guarded_model_switch(self, arguments: str) -> dict[str, Any]:
        """Switch Pi's model the one way, for /model and the chat settings sheet alike: held under
        _slash_lock by the caller, and flagged so prompts, idle compaction and hibernation wait for it."""
        self._model_switching = True
        try:
            return await self._slash_model(arguments)
        finally:
            self._model_switching = False
            self._arm_idle_compaction()

    async def run_slash(self, request: dict[str, Any]) -> dict[str, Any]:
        message = request["message"]
        command = slash_command(message)
        if command is None or not self.rpc or self._phase != "running" or self._phase1 or self._handoff_task:
            raise ValueError("Slash commands need a live Pi session")
        name, arguments = command
        async with self._slash_lock:
            if self._phase != "running":
                raise ValueError("Slash commands need a live Pi session")
            if suspension_clock(self.journal.path.parent)[0] and not (name == "/model" and not arguments):
                raise RuntimeError("Play the storm before running this command")
            if name == "/model":
                return await self._guarded_model_switch(arguments)
            if name == "/compact":
                if arguments:
                    raise ValueError("Usage: /compact")
                if self._compaction_task or not self._can_compact(manual=True):
                    raise RuntimeError("Wait for Pi to be idle before compacting")
                self._compaction_task = asyncio.create_task(
                    self._compact("owner", self._context_sequence, self._last_settled_sequence)
                )
                result = await asyncio.shield(self._compaction_task)
                if result["status"] != "succeeded":
                    raise RuntimeError(result.get("error") or f"Pi did not complete compaction ({result['status']})")
                return {"feedback": "Pi compacted the session context."}
            if name in RESERVED:
                raise ValueError(f"{name} is not available in Pi")
            if name not in {
                command["name"] for command in runner_commands(await self.rpc.command("get_commands", timeout=3))
            }:
                raise ValueError(f"{name} is not loaded in this session. Use /help to list available commands.")
            message = f"{name} {arguments}" if arguments else name
            result = await self.send_message({"command_id": request["command_id"], "message": message}, pi_slash=True)
            outcome = result.get("result") or {}
            if result["status"] != "accepted":
                raise RuntimeError(outcome.get("error") or f"Pi did not confirm handling {name}")
            if outcome.get("disposition") == "handled":
                return {"feedback": f"Pi handled {name}."}
            return {"feedback": f"Pi accepted {name}; waiting for the conversation event."}

    async def _line(self, writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
        writer.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode() + b"\n")
        await writer.drain()

    async def _control_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            if not line or len(line) > MAX_COMMAND_BYTES:
                await self._line(writer, {"ok": False, "error": "invalid request size"})
                return
            request = json.loads(line)
            operation = request.get("operation")
            if operation == "snapshot":
                await self._line(writer, {"ok": True, "snapshot": self.snapshot()})
            elif operation == "live_transcript" and self._transcript_path is not None:
                await self._line(
                    writer, {"ok": True, "path": str(self._transcript_path), "frames": self._live_transcript.snapshot()}
                )
            elif operation == "commands":
                catalog = []
                if self.rpc and self._phase == "running":
                    try:
                        catalog = runner_commands(await self.rpc.command("get_commands", timeout=1))
                    except (OSError, RuntimeError):
                        pass
                await self._line(writer, {"ok": True, "slash_dispatch": self._phase == "running", "commands": catalog})
            elif operation == "run_slash":
                await self._line(writer, {"ok": True, **await self.run_slash(request)})
            elif operation == "context_usage":
                await self._refresh_session_stats()
                chat_model = pi_chat_model(self._state)
                if self.rpc:
                    try:
                        state = await asyncio.wait_for(self.rpc.command("get_state"), timeout=3)
                        if state.get("success"):
                            chat_model = pi_chat_model(state.get("data")) or chat_model
                    except (OSError, RuntimeError, TimeoutError):
                        pass
                await self._line(
                    writer,
                    {
                        "ok": True,
                        "context_usage": self._context_usage,
                        "chat_model": chat_model,
                        "compact_at_tokens": self.compact_at_tokens,
                    },
                )
            elif operation == "chat_settings":
                await self._line(writer, {"ok": True, **await self.apply_chat_settings(request)})
            elif operation in {"send_message", "send_mailbox_message", "send_causal_mailbox_message"}:
                if operation != "send_message" and request.get("expires_at") is None:
                    raise ValueError("mailbox messages require an admission deadline")
                result = await self.send_message(request)
                await self._line(writer, {"ok": True, **result})
            elif operation == "send_notice":
                result = await self.send_message(request, source="notice")
                await self._line(writer, {"ok": True, **result})
            elif operation == "cancel_tool_call":
                result = await self.cancel_tool_call(request.get("tool_call_id"), request.get("command_id"))
                await self._line(writer, {"ok": True, **result})
            else:
                await self._line(writer, {"ok": False, "error": "unsupported operation"})
        except (json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
            await self._line(writer, {"ok": False, "error": str(exc)})
        except ConnectionError:
            # A deadline-bound client may disconnect while compaction is still running.
            pass
        except Exception as exc:
            await self._line(writer, {"ok": False, "error": f"runner request failed: {exc}"})
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    async def apply_chat_settings(self, request: dict[str, Any]) -> dict[str, Any]:
        """Hand the director's model, effort or compaction threshold to the running Pi. Pi switches model
        and effort itself, as for /model; Firestorm's Pi extension owns the threshold and keeps it in the
        session."""
        if not self.rpc or self._phase != "running":
            raise RuntimeError("activation runner is not running")
        if self._phase1 or self._handoff_task:
            raise RuntimeError("wait for the phase handoff before changing Pi settings")
        if self.profile.scope == "room":
            raise ValueError("a tank's model is fixed")
        model, thinking = request.get("model"), request.get("thinking")
        if model is not None and (
            not isinstance(model, dict)
            or not all(isinstance(model.get(key), str) and 0 < len(model[key]) <= 200 for key in ("provider", "model"))
        ):
            raise ValueError("model needs a provider and a model")
        if thinking is not None and thinking not in EFFORT_LEVELS:
            raise ValueError(f"effort is one of {', '.join(EFFORT_LEVELS)}")
        compact = "compact_at_tokens" in request
        tokens = _compact_at(request.get("compact_at_tokens")) if compact else None
        if model is None and thinking is None and not compact:
            raise ValueError("change the model, the effort or the compaction threshold")
        if compact:
            available = await self.rpc.command("get_commands")
            if not any(
                entry.get("name") == "firestorm-compact-at" and entry.get("source") == "extension"
                for entry in (available.get("data") or {}).get("commands", [])
            ):
                raise RuntimeError("this session's Pi predates the compaction threshold")
        if model is not None or thinking is not None:
            # The sheet's model and effort go the way /model does: only while Pi is idle, verified, and
            # journaled as chat_model_changed, which the store keeps as a head's launch model.
            target = model or pi_chat_model(await self._pi_state())
            if not target:
                raise RuntimeError("Pi did not report an active model")
            async with self._slash_lock:
                switched = await self._guarded_model_switch(
                    f"{target['provider']}/{target['model']}" + (f" {thinking}" if thinking else "")
                )
            if "error" in switched:
                raise RuntimeError(switched["error"])
        if compact:
            # An extension command runs at once, even mid-run, and starts no turn.
            response = await self.rpc.command("prompt", message=f"/firestorm-compact-at {tokens or 'off'}")
            if not response.get("success"):
                raise RuntimeError(str(response.get("error") or "Pi refused the compaction threshold")[:300])
            self.compact_at_tokens = tokens
            self.journal.append({"type": "chat_settings_changed", "compact_at_tokens": tokens}, durable=True)
        return {"chat_model": pi_chat_model(self._state), "compact_at_tokens": self.compact_at_tokens}

    async def send_message(
        self, request: dict[str, Any], *, source: str = "owner", pi_slash: bool = False,
        auth_retry: tuple[int, str] | None = None,
    ) -> dict[str, Any]:
        if self._handoff_task is not None and source == "driver" and self._phase1_opening is None:
            await asyncio.shield(self._handoff_task)
        if not self._prompt_shutdown and (not self.rpc or self._phase != "running"):
            raise RuntimeError("activation runner is not running")
        if suspension_clock(self.journal.path.parent)[0]:
            raise RuntimeError("storm execution is suspended")
        command_id = request.get("command_id")
        message = request.get("message")
        attachments = request.get("attachments", [])
        expires_at = request.get("expires_at")
        expected_compaction = request.get("expected_compaction_sequence")
        if expected_compaction is not None and (
            source != "notice" or type(expected_compaction) is not int or expected_compaction < 0
        ):
            raise ValueError("expected_compaction_sequence must be a non-negative notice cursor")
        compaction_context = request.get("compaction_context")
        if compaction_context is not None and (
            expected_compaction is None or not isinstance(compaction_context, str) or not compaction_context.strip()
        ):
            raise ValueError("compaction_context must be nonempty text on a guarded notice")
        if expires_at is not None and (type(expires_at) not in (int, float) or not math.isfinite(expires_at)):
            raise ValueError("expires_at must be a finite epoch timestamp")
        if not isinstance(command_id, str) or not command_id or len(command_id) > 128:
            raise ValueError("command_id must be a non-empty string up to 128 characters")
        if not isinstance(attachments, list) or len(attachments) > MAX_ATTACHMENTS:
            raise ValueError("attach up to four files per message")
        if not isinstance(message, str) or (not message.strip() and not attachments):
            raise ValueError("message or attachment is required")
        if source == "owner" and (command := slash_command(message)) and (not pi_slash or command[0] in RESERVED):
            raise ValueError("Use the console's slash-command dispatch; no prompt was sent")
        if source == "notice" and attachments:
            raise ValueError("Firestorm updates contain text")
        images = []
        text_blocks = []
        public_attachments = []
        image_total = 0
        for attachment in attachments:
            if not isinstance(attachment, dict):
                raise ValueError("invalid attachment reference")
            artifact_id = attachment.get("id")
            mime_type = attachment.get("mime_type")
            name = str(attachment.get("name", "attachment"))[:180] or "attachment"
            if (
                not isinstance(artifact_id, str)
                or Path(artifact_id).name != artifact_id
                or not isinstance(mime_type, str)
            ):
                raise ValueError("invalid attachment metadata")
            suffix = Path(artifact_id).suffix
            is_image = mime_type in IMAGE_SUFFIXES
            expected_mime = TEXT_SUFFIXES.get(suffix)
            if (is_image and suffix != IMAGE_SUFFIXES[mime_type]) or (
                not is_image and (not expected_mime or expected_mime != mime_type)
            ):
                raise ValueError("attachment extension does not match MIME type")
            artifact_path = (self.artifact_root / artifact_id).resolve()
            if artifact_path.parent != self.artifact_root.resolve() or not artifact_path.is_file():
                raise ValueError("attachment artifact is unavailable to this runner")
            limit = min(MAX_IMAGE_BYTES, MAX_IMAGE_TOTAL_BYTES - image_total) if is_image else MAX_TEXT_BYTES
            with artifact_path.open("rb") as stream:
                data = stream.read(limit + 1)
            if len(data) > limit or (is_image and not data):
                raise ValueError(IMAGE_SIZE_ERROR if is_image else TEXT_SIZE_ERROR)
            digest = hashlib.sha256(data).hexdigest()
            if artifact_id != f"{digest}{suffix}":
                raise ValueError("attachment artifact failed its content hash check")
            if is_image:
                image_total += len(data)
                images.append({"type": "image", "data": base64.b64encode(data).decode("ascii"), "mimeType": mime_type})
            if (block := self._attachment_block(name, digest, data, image=is_image)) is not None:
                text_blocks.append(block)
            reference = {
                "id": artifact_id,
                "name": name,
                "mime_type": mime_type,
                "size": len(data),
                "sha256": digest,
                "url": f"/api/artifacts/{artifact_id}",
            }
            public_attachments.append(reference)
            if is_image:
                self._image_refs[digest] = reference
        notice_command = NOTICE_COMMAND
        if source == "notice" and not self._prompt_shutdown:
            available = await self.rpc.command("get_commands")
            commands = {
                entry.get("name")
                for entry in (available.get("data") or {}).get("commands", [])
                if entry.get("source") == "extension"
            }
            if not available.get("success") or notice_command not in commands:
                raise RuntimeError("Pi does not have the Firestorm notice command")
            if compaction_context is not None and CONTEXT_NOTICE_COMMAND in commands:
                notice_command = CONTEXT_NOTICE_COMMAND
        payload = {"message": message, "attachments": public_attachments}
        if source == "notice":
            payload["source"] = source
        if compaction_context is not None:
            payload["compaction_context"] = compaction_context
        if expires_at is not None:
            payload["expires_at"] = expires_at
        payload_hash = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

        def cached() -> dict[str, Any] | None:
            existing = self._commands.get(command_id)
            if existing is None:
                return None
            if existing["payload_hash"] != payload_hash:
                raise ValueError("command ID was reused with a different payload")
            return {"command_id": command_id, "status": existing["status"], "result": existing.get("result")}

        if prior := cached():
            return prior  # replay accepted/uncertain work even after its original deadline
        if expected_compaction is not None and (
            self._compaction_task is not None or expected_compaction != self._last_compaction_sequence
        ):
            # Do not journal a command intent: the same notice ID can be rendered again.
            return {"command_id": command_id, "status": "compaction_changed"}
        while self._compaction_task:
            await asyncio.shield(self._compaction_task)
        if self._prompt_shutdown:
            raise RuntimeError("runner is recovering; retry causal input when settled")
        if self._phase != "running":
            raise RuntimeError("activation runner is not running")
        if suspension_clock(self.journal.path.parent)[0]:
            raise RuntimeError("storm execution is suspended")
        if prior := cached():
            return prior  # another handler may have admitted it while compaction ran
        if self._handoff_task is not None or (self._phase1 and source != "driver"):
            raise RuntimeError("phase handoff owns the initial turn; retry input when it settles")
        if self._interrupt:
            raise RuntimeError("activation runner is interrupted; no new Pi command accepted")
        if self._summary["budget"]["state"] != "within":
            raise RuntimeError("activation budget reached; no new Pi command accepted")
        streaming = self.snapshot()["is_streaming"]
        if self._model_switching:
            raise RuntimeError("Pi is switching models; retry causal input when settled")
        if pi_slash and (streaming or self._active_tools or self._has_unsettled_input()):
            raise RuntimeError("Wait for Pi to be idle before invoking a loaded command")
        separate_turn = expires_at is not None or source == "notice" or command_id.startswith("review-repair:")
        if self._pending_causal_command is not None or (separate_turn and streaming):
            # These inputs have their own causal roots, not the in-flight turn's root.
            raise RuntimeError("runner is busy; retry causal input when settled")

        if auth_retry is not None and auth_retry != (self._last_settled_sequence, self._auth_retry_fingerprint()):
            return {"command_id": command_id, "status": "failure_changed"}

        if self._read_only_head is not None:
            # No await between checking the receipt and journaling intent. A
            # dispatcher holding LOCK_EX rechecks the summary before writing:
            # it sees this intent or this admission sees the published pin.
            try:
                with self.driver_socket.with_name(CHECKOUT_PIN).open() as pin:
                    fcntl.flock(pin, fcntl.LOCK_SH | fcntl.LOCK_NB)
                    if read_checkout_pin(pin) is None:
                        raise RuntimeError("read-only checkout is unverified; retry causal input when settled")
            except OSError:
                raise RuntimeError("read-only checkout is unavailable; retry causal input when settled") from None

        intent = self.journal.append(
            {"type": "command_intent", "command_id": command_id, "payload_hash": payload_hash}, durable=True
        )
        self._commands[command_id] = {
            "payload_hash": payload_hash,
            "status": "uncertain",
            "intent_sequence": intent["sequence"],
        }
        if expires_at is not None and datetime.now(UTC).timestamp() >= expires_at:
            result = {"error": "message expired before Pi admission"}
            self.journal.append(
                {"type": "command_result", "command_id": command_id, "status": "rejected", "result": result},
                durable=True,
            )
            self._commands[command_id].update(status="rejected", result=result)
            return {"command_id": command_id, "status": "rejected", "result": result}
        if compaction_context is not None and notice_command == NOTICE_COMMAND:
            # Old Pi extensions can start a notice turn but cannot add the snapshot after preflight.
            message += "\n\n" + compaction_context
        event_type = {"driver": "activation_prompt", "notice": "firestorm_notice", "owner": "owner_message"}[source]
        prompt_event = self.journal.append(
            {
                "type": event_type,
                "command_id": command_id,
                "role": "notice" if source == "notice" else "user",
                "message": message,
                "attachments": public_attachments,
            },
            durable=True,
        )
        if source == "driver" and self._activation_started_at is None:
            self._activation_started_at = datetime.fromisoformat(prompt_event["recorded_at"])
            if self._unprompted_watchdog:
                self._unprompted_watchdog.cancel()
            if "max_elapsed_seconds" in self.budget:
                self._budget_watchdog = asyncio.create_task(self._watch_budget_elapsed())
        if not streaming:
            self._pending_causal_command = command_id
        try:
            kind = "steer" if streaming else "prompt"
            fields: dict[str, Any] = {"message": message}
            rewrite = (
                self.phase_handoff.rewrite_opening_user
                if source == "driver" and (self._phase1 or self._unforked_before_prompt)
                else None
            )
            if self._unforked_before_prompt and rewrite is not None:
                fields["message"] = rewrite
            if public_attachments:
                if fields["message"].strip():
                    visible = fields["message"]
                elif images and len(images) == len(public_attachments):
                    visible = IMAGE_ONLY_PROMPT
                else:
                    visible = ""
                expanded = "\n\n".join([visible or "Attached files:", *text_blocks])
                # The original files can differ from Pi's stored payload (e.g. resized images).
                fields["message"] = prompt_with_attachment_refs(expanded, visible, public_attachments)
            if source == "notice":
                kind = "prompt"
                notice = (
                    {"message": message, "compactionContext": compaction_context}
                    if notice_command == CONTEXT_NOTICE_COMMAND
                    else message
                )
                fields["message"] = f"/{notice_command} " + json.dumps(notice, ensure_ascii=False)
            if images:
                fields["images"] = images
            if source == "driver":
                self._initial_in_flight = True
                if self._phase1:
                    self._phase1_opening = dict(fields)
                    if rewrite is not None:
                        self._phase1_opening["message"] = (
                            prompt_with_attachment_refs(
                                "\n\n".join([rewrite, *text_blocks]), rewrite, public_attachments
                            )
                            if public_attachments
                            else rewrite
                        )
            if kind == "steer":
                # Pi holds a steer until the agent's next turn, by its text: its key is known by that text.
                self._steered[command_id] = fields["message"]
                while len(self._steered) > MAX_QUEUED_PROMPTS:
                    self._steered.pop(next(iter(self._steered)))
            response = await self.rpc.command(
                kind, request_id=command_id, **({"expires_at": expires_at} if expires_at is not None else {}), **fields
            )
        except CommandExpired as exc:
            response = {"success": False, "error": str(exc)}
        except Exception as exc:
            if (
                source == "driver"
                and self.phase_handoff
                and self.phase_handoff.mode == "plan"
                and (self._handoff_task is not None or self._begin_handoff("phase1_prompt_failed"))
            ):
                await asyncio.shield(self._handoff_task)
                response = {"success": not self._stop_event.is_set()}
            else:
                return self._uncertain_prompt(command_id, exc)
        finally:
            if source == "driver":
                self._initial_in_flight = False
        if (
            source == "driver"
            and not response.get("success")
            and self._phase1
            and self.phase_handoff.mode == "plan"
            and (self._handoff_task is not None or self._begin_handoff("phase1_prompt_rejected"))
        ):
            await asyncio.shield(self._handoff_task)
            response = {"success": not self._stop_event.is_set()}
        disposition = (response.get("data") or {}).get("disposition")
        if disposition == "handled" and source != "notice" and self._pending_causal_command == command_id:
            self._pending_causal_command = None  # A Pi slash command need not start an agent turn.
        if not response.get("success") or (source == "notice" and disposition != "handled"):
            if self._pending_causal_command == command_id:
                self._pending_causal_command = None
            status = "rejected"
            result = {"error": response.get("error", "Pi rejected the command")}
        else:
            status = "accepted"
            result = {"disposition": disposition}
        self.journal.append(
            {"type": "command_result", "command_id": command_id, "status": status, "result": result}, durable=True
        )
        self._commands[command_id].update(status=status, result=result, triggers_turn=source == "notice")
        self._arm_idle_compaction()
        return {"command_id": command_id, "status": status, "result": result}

    def _uncertain_prompt(self, command_id: str, exc: Exception) -> dict[str, Any]:
        event = {"type": "command_uncertain", "command_id": command_id, "status": "uncertain", "error": str(exc)}
        if self._pending_causal_command == command_id:
            # Pi runs prompt preflight asynchronously. An idle get_state response
            # cannot rule out a late start. Retire this runner rather than reuse
            # that slot, and keep its attribution until Pi's event stream drains.
            self._prompt_shutdown = True
            self._phase = "stopping"
            self._watchdog_exit = True
            event["recovery"] = "stopping_runner"
            self._stop_event.set()
        self.journal.append(event, durable=True)
        return {"command_id": command_id, "status": "uncertain"}

    async def request_interrupt(self, command_id: str, outcome: str) -> dict[str, Any]:
        """Fence messages, clear Pi's queue, and confirm an owner checkpoint or cancellation."""
        if command_id != f"interrupt:{self.activation_id}" or outcome not in {"checkpoint", "cancelled"}:
            raise ValueError("interrupt request does not match this activation")
        if self._interrupt:
            if (self._interrupt["command_id"], self._interrupt["outcome"]) != (command_id, outcome):
                raise ValueError("activation already has a different interrupt request")
            return {"command_id": command_id, "status": self._interrupt["state"]}
        if not self.rpc or self._phase != "running" or self._stop_command_id:
            raise RuntimeError("activation runner is not available for interruption")
        if self._handoff_task:
            raise RuntimeError("wait for the phase handoff before interrupting")
        initial = self._commands.get(f"initial:{self.activation_id}")
        if not self.start_idle and (not initial or initial["status"] != "accepted"):
            raise RuntimeError("initial activation command is not accepted")
        if self._summary["outcome"] is not None:
            raise RuntimeError("activation already has an outcome")
        self.journal.append(
            {"type": "runner_interrupt_requested", "command_id": command_id, "outcome": outcome}, durable=True
        )
        self._interrupt = {"command_id": command_id, "outcome": outcome, "state": "uncertain"}
        try:
            for name in ("clear_queue", "abort"):
                response = await self.rpc.command(name)
                if not response.get("success"):
                    raise RuntimeError(f"Pi rejected {name}: {response.get('error', 'unknown')}")
            state = await self.rpc.command("get_state")
            if not state.get("success") or state.get("data", {}).get("isStreaming") is not False:
                raise RuntimeError("Pi did not confirm a stopped turn")
            self._state = state["data"]
        except Exception as exc:
            self.journal.append(
                {"type": "runner_interrupt_uncertain", "command_id": command_id, "error": str(exc)[:500]}, durable=True
            )
            return {"command_id": command_id, "status": "uncertain"}
        record = self.journal.append(
            {"type": "runner_interrupt_confirmed", "command_id": command_id, "outcome": outcome}, durable=True
        )
        self._interrupt["state"] = "confirmed"
        self._clear_model_error()
        self._summary["outcome"] = outcome
        self._summary["agent_phase"] = "settled"
        self._last_settled_sequence = record["sequence"]
        async with self._event_condition:
            self._event_condition.notify_all()
        return {"command_id": command_id, "status": "confirmed"}

    def request_stop_after_settled(
        self, command_id: str, *, hibernate_at: int | None = None, finish_handback: bool = False,
        reload_at: int | None = None,
    ) -> dict[str, Any]:
        """Fence new messages and durably request shutdown of a settled Pi turn."""
        if type(finish_handback) is not bool or (finish_handback and hibernate_at is None):
            raise ValueError("finish handback requires a hibernation sequence")
        if reload_at is not None and hibernate_at is not None:
            raise ValueError("reload and automatic hibernation are different stop modes")
        prefix = "hibernate" if hibernate_at is not None else "stop"
        if command_id != f"{prefix}:{self.activation_id}":
            raise ValueError("stop command ID must match activation")
        if self._stop_command_id:
            if self._stop_command_id != command_id:
                raise ValueError("stop command ID changed")
            return {"command_id": command_id, "status": "accepted"}
        if self._compaction_shutdown:
            return {"command_id": command_id, "status": "compacting"}
        if self._model_switching:
            raise RuntimeError("Pi is switching models; retry after it settles")
        initial = self._commands.get(f"initial:{self.activation_id}")
        if not self.start_idle and (not initial or initial["status"] != "accepted"):
            raise RuntimeError("initial activation command is not accepted")
        phase = self._summary["agent_phase"]
        settled = phase == "settled" or (self.start_idle and phase == "idle")
        if self._phase != "running" or not settled or self._state.get("isStreaming"):
            raise RuntimeError("Pi turn is not settled")
        # The dispatcher can safely retire a helper if it has already committed
        # the explicit finish receipt. It still needs all the usual idle fences.
        if hibernate_at is not None and not finish_handback and self._summary["settled_model_error_sequence"] is not None:
            raise RuntimeError("Pi model turn failed; cannot hibernate")
        if hibernate_at is not None and (
            type(hibernate_at) is not int
            or hibernate_at != self._last_settled_sequence
            or suspension_clock(self.journal.path.parent)[0]
        ):
            raise RuntimeError("Pi did not stay idle")
        if reload_at is not None and (
            type(reload_at) is not int
            or reload_at != self._last_settled_sequence
            or suspension_clock(self.journal.path.parent)[0]
            or self._active_tools
            or self._pending_causal_command
            or self._state.get("isCompacting")
            or self._summary["budget"]["state"] != "within"
        ):
            raise RuntimeError("Pi did not stay idle for /reload")
        if self._summary["budget"]["state"] == "stop_uncertain":
            raise RuntimeError("Pi budget stop is uncertain")
        if self._interrupt and self._interrupt["state"] != "confirmed":
            raise RuntimeError("Pi interruption is uncertain")
        if self._has_unsettled_input():
            raise RuntimeError("an accepted or uncertain message has not settled")
        # Do not accept the stop yet: the dispatcher may release the worktree and
        # resume this Pi session as soon as it gets an accepted response.
        if self._compaction_task:
            return {"command_id": command_id, "status": "compacting"}
        # Ordinary retirement may wait for a compact already in flight, but
        # only guarded hibernation can start a new one before stopping.
        if hibernate_at is not None and self._start_compaction("detach"):
            return {"command_id": command_id, "status": "compacting"}
        self.journal.append({"type": "runner_stop_requested", "command_id": command_id}, durable=True)
        self._stop_command_id = command_id
        self._phase = "stopping"
        return {"command_id": command_id, "status": "accepted"}

    async def _events_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            if not line or len(line) > MAX_COMMAND_BYTES:
                return
            request = json.loads(line)
            if request.get("operation") != "tail":
                await self._line(writer, {"type": "error", "detail": "unsupported operation"})
                return
            sequence = max(0, int(request.get("after", 0)))
            include_activity = request.get("activity") is True
            sent_activity = None
            while not writer.is_closing():
                if sequence < self.journal.sequence:
                    events = self.journal.read_after(sequence, limit=MAX_TAIL_BATCH)
                    for event in events:
                        await self._line(writer, event)
                        sequence = event["sequence"]
                    if events:
                        continue
                if self._phase in {"exited", "failed"} and sequence >= self.journal.sequence:
                    return
                live = self._live_activity
                if include_activity and live is not None and live[0] == sequence and live != sent_activity:
                    sent_activity = live
                    await self._line(
                        writer, {"type": "runner_activity", "after_sequence": sequence, "activity": live[1]}
                    )
                    continue
                try:
                    async with self._event_condition:
                        await asyncio.wait_for(self._event_condition.wait(), timeout=15)
                except TimeoutError:
                    await self._line(
                        writer, {"type": "heartbeat", "activation_id": self.activation_id, "sequence": sequence}
                    )
                if self._phase in {"exited", "failed"} and sequence >= self.journal.sequence:
                    return
        except (json.JSONDecodeError, ValueError, ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            await writer.wait_closed()

    def _check_driver_assignment(self, request: dict[str, Any]) -> None:
        if (
            request.get("role") != self.session_class
            or request.get("task_ref") != self.task_ref
            or request.get("task_revision") is not None
        ):
            raise ValueError("activation assignment does not match runner binding")

    async def _driver_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        stop_accepted = False
        try:
            line = await reader.readline()
            if not line or len(line) > MAX_DRIVER_COMMAND_BYTES:
                await self._line(writer, {"ok": False, "error": "invalid request size"})
                return
            request = json.loads(line)
            if request.get("operation") == "summary":
                await self._line(writer, {"ok": True, "summary": self.driver_summary()})
            elif request.get("operation") == "initial_status":
                command = self._commands.get(f"initial:{self.activation_id}")
                await self._line(
                    writer,
                    {
                        "ok": True,
                        "status": self._initial_status(),
                        "result": command.get("result") if command else None,
                    },
                )
            elif request.get("operation") == "start_activation":
                if self.start_idle:
                    raise ValueError("this conversation does not take an initial prompt")
                self._check_driver_assignment(request)
                if request.get("command_id") != f"initial:{self.activation_id}":
                    raise ValueError("initial command ID must match activation")
                message = request["message"]
                if request["command_id"] not in self._commands and self.snapshot()["is_streaming"]:
                    raise ValueError("activation is already streaming")
                if not isinstance(message, str) or not message.strip():
                    raise ValueError("activation prompt must be non-empty text")
                result = await self.send_message(
                    {
                        "command_id": request["command_id"],
                        "message": message,
                        **({"attachments": request["attachments"]} if request.get("attachments") else {}),
                    },
                    source="driver",
                )
                await self._line(writer, {"ok": True, **result})
            elif request.get("operation") == "retry_model_auth":
                settled, fingerprint = request.get("settled_sequence"), request.get("fingerprint")
                if (
                    type(settled) is not int or settled <= 0
                    or not isinstance(fingerprint, str) or not re.fullmatch(r"[a-f0-9]{64}", fingerprint)
                ):
                    raise ValueError("auth recovery requires a settlement and credential fingerprint")
                # Commands are scoped to this activation's journal. An accepted or
                # uncertain intent survives socket loss and runner restart.
                result = await self.send_message(
                    {"command_id": _auth_retry_id(settled, fingerprint), "message": _AUTH_RETRY_PROMPT},
                    auth_retry=(settled, fingerprint),
                )
                await self._line(writer, {"ok": True, **result})
            elif request.get("operation") == "compact_detached":
                if request.get("activation_id") != self.activation_id:
                    raise ValueError("detach request does not match this activation")
                if self._automatic_compaction_enabled() and not self._compaction_task:
                    self._live_detach_pending = True
                    self._arm_idle_compaction()
                await self._line(writer, {"ok": True})
            elif request.get("operation") == "stop_after_settled":
                result = self.request_stop_after_settled(
                    request.get("command_id"), hibernate_at=request.get("hibernate_at"),
                    finish_handback=request.get("finish_handback", False),
                    reload_at=request.get("reload_at"),
                )
                stop_accepted = result["status"] == "accepted"
                await self._line(writer, {"ok": True, **result})
            elif request.get("operation") == "interrupt_activation":
                self._check_driver_assignment(request)
                result = await self.request_interrupt(request.get("command_id"), request.get("outcome"))
                await self._line(writer, {"ok": True, **result})
            else:
                await self._line(writer, {"ok": False, "error": "unsupported driver operation"})
        except (json.JSONDecodeError, KeyError, ValueError, TypeError, RuntimeError) as exc:
            await self._line(writer, {"ok": False, "error": str(exc)})
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            finally:
                if stop_accepted:
                    self._stop_event.set()

    async def serve(self) -> None:
        if not self.rpc or not self.control_server or not self.events_server:
            raise RuntimeError("runner host has not started")
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self._stop_event.set)
            except NotImplementedError:
                pass
        await self._stop_event.wait()

    async def close(self) -> None:
        self._stop_event.set()
        if self._handoff_task is not None:
            await asyncio.gather(self._handoff_task, return_exceptions=True)
        self._phase = "stopping"
        if self._idle_timer is not None:
            self._idle_timer.cancel()
        tasks = [
            task
            for task in (self._unprompted_watchdog, self._budget_watchdog, self._budget_stop, self._compaction_task)
            if task
        ]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.events_server:
            self.events_server.close()
        if self.control_server and not self._prompt_shutdown:
            self.control_server.close()
        if self.driver_server and not self._compaction_shutdown:
            self.driver_server.close()
        if self.rpc:
            await self.rpc.close(timeout=1 if self._watchdog_exit else 10)
            pi_returncode = self.rpc.process.returncode
            self.rpc = None
        else:
            pi_returncode = None
        # Keep returning a retryable admission refusal while an unmatched prompt drains.
        if self.control_server and self._prompt_shutdown:
            self.control_server.close()
        # While an unconfirmed compaction might still write, a reachable driver
        # keeps returning `compacting`. Only close it after Pi has exited.
        if self.driver_server and self._compaction_shutdown:
            self.driver_server.close()
        self._phase = "exited"
        exit_event: dict[str, Any] = {"type": "runner_stopped", "stop_command_id": self._stop_command_id}
        if self._transcript_path is not None:
            try:
                exit_event["transcript_end_offset"] = complete_offset(self._transcript_path)
                if self.journal.compact:
                    exit_event["native_through"] = exit_event["transcript_end_offset"]
                    if self.phase_handoff is not None or self._recovered_handoff:
                        exit_event["native_session_id"] = self._state.get("sessionId")
            except OSError:
                pass  # The next activation can still close the slice at its starting boundary.
        stopped = self.journal.append(exit_event, durable=True)
        if self._stop_command_id:
            marker = self.driver_socket.with_name("exit.json")
            temporary = marker.with_name(f".exit.{os.getpid()}.json")
            with temporary.open("w") as stream:
                json.dump(
                    {
                        "activation_id": self.activation_id,
                        "stop_command_id": self._stop_command_id,
                        "journal_sequence": stopped["sequence"],
                        "pi_returncode": pi_returncode,
                        "runner_pid": os.getpid(),
                    },
                    stream,
                    separators=(",", ":"),
                )
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temporary, 0o600)
            os.replace(temporary, marker)
            directory = os.open(marker.parent, os.O_RDONLY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        async with self._event_condition:
            self._event_condition.notify_all()
        for server in (self.control_server, self.events_server, self.driver_server):
            if server:
                await server.wait_closed()
        if self._process_monitor:
            await asyncio.gather(self._process_monitor, return_exceptions=True)
        self.control_socket.unlink(missing_ok=True)
        self.events_socket.unlink(missing_ok=True)
        self.driver_socket.unlink(missing_ok=True)


async def run_host(host: RunnerHost) -> None:
    await host.start()
    try:
        await host.serve()
    finally:
        await host.close()
