"""Separate bounded dispatcher commands from owner chat and event access."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from firestorm.commands_catalog import Command

_CAUSAL_MAILBOX_OPERATION = "send_causal_mailbox_message"


def settled_model_failure(summary: dict[str, Any]) -> bool:
    """The final Pi response failed, not just an attempt that might be retried."""
    # Older resident runners only expose the last attempt. At settlement use
    # that as a conservative fallback; an explicit null on new runners wins.
    return (
        summary.get("agent_phase") == "settled"
        and not summary.get("is_streaming")
        and bool(summary.get("settled_model_error_sequence", summary.get("model_error")))
    )


def reload_idle_sequence(summary: dict[str, Any]) -> int:
    """Preflight only. The settled stop on the runner is the admission fence."""
    if summary.get("phase") != "running":
        raise ValueError("/reload needs a live Pi runner")
    if summary.get("execution_suspended"):
        raise ValueError("Play the storm before running /reload")
    if summary.get("budget", {}).get("state", "within") != "within":
        raise ValueError("/reload cannot restart a head that reached its activation budget")
    phase = summary.get("agent_phase")
    sequence = summary.get("settled_sequence", summary.get("last_sequence"))
    if (
        (phase != "settled" and not (phase == "idle" and summary.get("start_idle")))
        or any(
            summary.get(key)
            for key in ("is_streaming", "active_tools", "pending_messages", "compacting", "switching_model")
        )
        or type(sequence) is not int
        or sequence <= 0
    ):
        raise ValueError("Wait for Pi to be idle before reloading (no turn or compaction in progress)")
    return sequence


class RunnerNotConnected(OSError):
    """A mailbox attempt failed to connect before sending any command bytes."""


class RunnerRejected(RuntimeError):
    """The runner explicitly declined a command before accepting it."""


class RunnerUnsupported(RunnerRejected):
    """This resident definitively refused an operation before admitting any input."""


class RunnerSuspended(RunnerRejected):
    """A worker message is durable in web state and awaits an execution permit."""


class RunnerBusy(RunnerSuspended):
    """The runner definitively deferred a fresh input before admitting it."""


class DriverClient:
    """Only the runner's bounded operational interface is available here."""

    def __init__(self, driver_socket: Path) -> None:
        self.driver_socket = driver_socket

    async def _request(self, socket_path: Path, request: dict[str, Any], *, limit: int = 65536) -> dict[str, Any]:
        try:
            reader, writer = await asyncio.open_unix_connection(socket_path, limit=limit)
        except OSError as exc:
            if request.get("operation") == _CAUSAL_MAILBOX_OPERATION:
                raise RunnerNotConnected(exc.errno, exc.strerror, exc.filename) from exc
            raise
        try:
            writer.write(json.dumps(request, ensure_ascii=False).encode() + b"\n")
            await writer.drain()
            line = await reader.readline()
            if not line:
                raise ConnectionError("runner closed the command socket without a response")
            return json.loads(line)
        finally:
            writer.close()
            await writer.wait_closed()

    async def summary(self) -> dict[str, Any]:
        """Read the deliberately bounded driver projection, never the event stream."""
        result = await self._request(self.driver_socket, {"operation": "summary"})
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner summary failed"))
        return result["summary"]

    async def start_activation(
        self,
        *,
        activation_id: str,
        role: str,
        task_ref: str | None,
        task_revision: int | None = None,
        message: str,
        attachments: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Submit the one bounded initial prompt, and anything attached to it, to an activation-bound runner."""
        result = await self._request(
            self.driver_socket,
            {
                "operation": "start_activation",
                "command_id": f"initial:{activation_id}",
                "role": role,
                "task_ref": task_ref,
                "task_revision": task_revision,
                "message": message,
                **({"attachments": attachments} if attachments else {}),
            },
        )
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner rejected activation start"))
        return result

    async def retry_model_auth(self, settled_sequence: int, fingerprint: str) -> str:
        result = await self._request(
            self.driver_socket,
            {"operation": "retry_model_auth", "settled_sequence": settled_sequence, "fingerprint": fingerprint},
        )
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner rejected auth recovery"))
        return result["status"]

    async def initial_status(self) -> dict[str, Any]:
        """Read only the initial command disposition from the bounded driver socket."""
        result = await self._request(self.driver_socket, {"operation": "initial_status"})
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner initial status failed"))
        return {"status": result["status"], "result": result.get("result")}

    async def compact_detached(self, activation_id: str) -> None:
        """Ask a live detached session to compact as soon as it is idle."""
        result = await self._request(
            self.driver_socket, {"operation": "compact_detached", "activation_id": activation_id}
        )
        if not result.get("ok") and result.get("error") != "unsupported driver operation":
            raise RuntimeError(result.get("error", "runner rejected detach request"))

    async def stop_after_settled(
        self, activation_id: str, *, hibernate_at: int | None = None, finish_handback: bool = False,
        reload_at: int | None = None,
    ) -> dict[str, Any]:
        """Fence a settled turn; hibernation also pins which turn was observed idle."""
        result = await self._request(
            self.driver_socket,
            {
                "operation": "stop_after_settled",
                "command_id": f"hibernate:{activation_id}" if hibernate_at is not None else f"stop:{activation_id}",
                **({"hibernate_at": hibernate_at} if hibernate_at is not None else {}),
                **({"finish_handback": True} if finish_handback else {}),
                **({"reload_at": reload_at} if reload_at is not None else {}),
            },
        )
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner rejected stop request"))
        return {"command_id": result["command_id"], "status": result["status"]}

    async def interrupt_activation(
        self,
        *,
        activation_id: str,
        outcome: str,
        role: str,
        task_ref: str | None,
        task_revision: int | None = None,
    ) -> dict[str, Any]:
        """Fence a bound activation and ask Pi to clear queued work and abort its turn."""
        result = await self._request(
            self.driver_socket,
            {
                "operation": "interrupt_activation",
                "command_id": f"interrupt:{activation_id}",
                "outcome": outcome,
                "role": role,
                "task_ref": task_ref,
                "task_revision": task_revision,
            },
        )
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner rejected interrupt request"))
        return {"command_id": result["command_id"], "status": result["status"]}


class RunnerClient(DriverClient):
    """Owner-facing client with full event tail and message delivery access."""

    def __init__(self, control_socket: Path, events_socket: Path, driver_socket: Path | None = None) -> None:
        super().__init__(driver_socket or control_socket.with_name("driver.sock"))
        self.control_socket = control_socket
        self.events_socket = events_socket

    async def snapshot(self) -> dict[str, Any]:
        result = await self._request(self.control_socket, {"operation": "snapshot"})
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner snapshot failed"))
        return result["snapshot"]

    async def live_transcript(self) -> dict[str, Any]:
        # Pre-upgrade hosts answer with unsupported operation; their journal remains readable.
        return await self._request(self.control_socket, {"operation": "live_transcript"}, limit=512 << 10)

    async def commands(self) -> list[Command] | None:
        result = await self._request(self.control_socket, {"operation": "commands"})
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner command catalog unavailable"))
        return result["commands"] if result.get("slash_dispatch") else None

    async def context_usage(self) -> dict[str, Any] | None:
        return (await self.context_details()).get("context_usage")

    async def context_details(self) -> dict[str, Any]:
        result = await self._request(self.control_socket, {"operation": "context_usage"})
        if not result.get("ok"):
            raise RuntimeError(result.get("error", "runner context usage failed"))
        return result

    async def send_message(
        self,
        command_id: str,
        message: str,
        attachments: list[dict[str, Any]] | None = None,
        *,
        expires_at: float | None = None,
    ) -> dict[str, Any]:
        result = await self._request(
            self.control_socket,
            {
                # A legacy resident must not merge a mailbox input into an unrelated live turn.
                "operation": _CAUSAL_MAILBOX_OPERATION if expires_at is not None else "send_message",
                "command_id": command_id,
                "message": message,
                "attachments": attachments or [],
                **({"expires_at": expires_at} if expires_at is not None else {}),
            },
        )
        if not result.get("ok"):
            error = result.get("error", "runner command failed")
            if expires_at is not None and error == "unsupported operation":
                raise RunnerUnsupported(error)
            if any(
                reason in error
                for reason in (
                    "activation budget reached; no new Pi command accepted",
                    "activation runner is interrupted; no new Pi command accepted",
                    "activation runner is not running",
                )
            ):
                raise RunnerRejected(error)
            if "retry causal input when settled" in error:
                raise RunnerBusy(error)
            if "storm execution is suspended" in error:
                raise RunnerSuspended(error)
            raise RuntimeError(error)
        return result

    async def run_slash(self, command_id: str, message: str) -> dict[str, Any]:
        result = await self._request(
            self.control_socket,
            {
                "operation": "run_slash",
                "command_id": command_id,
                "message": message,
            },
        )
        if not result.get("ok"):
            error = result.get("error", "runner rejected the command")
            if error == "unsupported operation":
                error = "This runner predates slash-command dispatch; use a newly started session."
            raise RunnerRejected(error)
        return {key: value for key, value in result.items() if key != "ok"}

    async def send_notice(
        self,
        command_id: str,
        message: str,
        *,
        expected_compaction_sequence: int | None = None,
        compaction_context: str | None = None,
    ) -> dict[str, Any]:
        request: dict[str, Any] = {"operation": "send_notice", "command_id": command_id, "message": message}
        if expected_compaction_sequence is not None:
            request["expected_compaction_sequence"] = expected_compaction_sequence
        if compaction_context is not None:
            request["compaction_context"] = compaction_context
        result = await self._request(self.control_socket, request)
        if not result.get("ok"):
            if (
                result.get("error") == "unsupported operation"
                and expected_compaction_sequence is None
                and compaction_context is None
            ):
                # Existing runners stay up across a dispatcher release. Never drop a requested fence.
                return await self.send_message(command_id, message)
            raise RuntimeError(result.get("error", "runner rejected Firestorm update"))
        return result

    async def chat_settings(self, settings: dict[str, Any]) -> dict[str, Any]:
        """Change a running session's model, effort or compaction threshold; returns what it now has."""
        result = await self._request(self.control_socket, {"operation": "chat_settings", **settings})
        if not result.get("ok"):
            raise RunnerRejected(result.get("error", "runner refused the chat settings"))
        return result

    async def cancel_tool_call(self, command_id: str, tool_call_id: str) -> dict[str, Any]:
        result = await self._request(
            self.control_socket,
            {
                "operation": "cancel_tool_call",
                "command_id": command_id,
                "tool_call_id": tool_call_id,
            },
        )
        if not result.get("ok"):
            raise RunnerRejected(result.get("error", "runner rejected tool cancellation"))
        return result

    async def tail(self, after: int = 0, *, activity: bool = False) -> AsyncIterator[dict[str, Any]]:
        # Tool output can exceed asyncio's 64 KiB default line limit.
        reader, writer = await asyncio.open_unix_connection(self.events_socket, limit=(24 << 20) + 1)
        writer.write(json.dumps({"operation": "tail", "after": after, "activity": activity}).encode() + b"\n")
        await writer.drain()
        try:
            while line := await reader.readline():
                yield json.loads(line)
        finally:
            writer.close()
            await writer.wait_closed()
