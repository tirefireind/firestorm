"""Minimal async client for Firestorm-owned Pi JSONL RPC subprocesses."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

EventHandler = Callable[[dict[str, Any]], Awaitable[None]]
# Pi echoes a prompt's images back base64-encoded on one line: up to MAX_IMAGE_TOTAL_BYTES of them is 43 MiB.
MAX_RPC_LINE_BYTES = 64 * 1024 * 1024
RPC_COMMAND_TIMEOUT_SECONDS = 30


def pi_subprocess_environment(base_env: dict[str, str] | None = None) -> dict[str, str]:
    child_env = (base_env if base_env is not None else os.environ).copy()
    # Bazel's launcher configures its own interpreter. Pi may use a separate Python wrapper.
    for name in ("PYTHONHOME", "PYTHONPATH", "PYTHONEXECUTABLE", "PYTHONUSERBASE"):
        child_env.pop(name, None)
    child_env.pop("FIRESTORM_LANDING_TOKEN", None)
    return child_env


class CommandExpired(TimeoutError):
    """The command was never written to Pi because its admission deadline elapsed."""


class PiRpcProcess:
    """One Pi child; callers must keep reading its events."""

    def __init__(self, process: asyncio.subprocess.Process, on_event: EventHandler) -> None:
        self.process = process
        self.on_event = on_event
        self.pending: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._writer_lock = asyncio.Lock()
        self._reader = asyncio.create_task(self._read_stdout())
        self._stderr = asyncio.create_task(self._drain_stderr())

    @classmethod
    async def start(
        cls,
        *,
        cwd: Path,
        session_dir: Path,
        on_event: EventHandler,
        executable: str = "pi",
        extra_args: tuple[str, ...] = (),
        env_overrides: dict[str, str] | None = None,
        command_prefix: tuple[str, ...] = (),
        base_env: dict[str, str] | None = None,
        resume_in_cwd: Path | None = None,
    ) -> "PiRpcProcess":
        session_dir.mkdir(parents=True, exist_ok=True)
        child_env = pi_subprocess_environment(base_env)
        child_env.update(env_overrides or {})
        args = ("--mode", "rpc", "--session-dir", str(session_dir), *extra_args)
        command = (executable, *args)
        if resume_in_cwd is not None:
            # Like sandbox launches, use system Pi rather than a PATH-level agent wrapper
            # for this SDK entry. Read the launcher here so bwrap need not mount runner code.
            pi = shutil.which("/usr/bin/pi" if executable == "pi" else executable, path=child_env.get("PATH"))
            cli = Path(pi).resolve() if pi is not None else None
            if cli is None or cli.name != "cli.js":
                raise ValueError("cross-checkout resume requires a Pi Node CLI with a session cwd override")
            launcher = Path(__file__).with_name("pi_resume.mjs").read_text()
            command = ("/usr/bin/node", "--input-type=module", "--eval", launcher, "--", str(cli), str(resume_in_cwd), *args)
        proc = await asyncio.create_subprocess_exec(
            *command_prefix,
            *command,
            cwd=cwd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=MAX_RPC_LINE_BYTES,
            env=child_env,
        )
        return cls(proc, on_event)

    async def command(
        self, kind: str, *, request_id: str | None = None, timeout: float | None = RPC_COMMAND_TIMEOUT_SECONDS,
        expires_at: float | None = None, **fields: Any
    ) -> dict[str, Any]:
        if not self.process.stdin or self.process.returncode is not None:
            raise RuntimeError("Pi RPC process is not running")
        request_id = request_id or str(uuid.uuid4())
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        record = {"id": request_id, "type": kind, **fields}
        try:
            async with asyncio.timeout(timeout):
                await self._write(record, expires_at=expires_at)
                return await future
        finally:
            self.pending.pop(request_id, None)

    async def _write(self, record: dict[str, Any], *, expires_at: float | None = None) -> None:
        async with self._writer_lock:
            if expires_at is not None and time.time() >= expires_at:
                raise CommandExpired("message expired before Pi admission")
            self.process.stdin.write(json.dumps(record, ensure_ascii=False).encode() + b"\n")
            await self.process.stdin.drain()

    async def respond_to_confirmation(self, request_id: str, confirmed: bool) -> None:
        # UI replies are notifications; Pi sends no RPC response to wait for.
        await self._write({"type": "extension_ui_response", "id": request_id, "confirmed": confirmed})

    async def drain_events(self, *, timeout: float) -> None:
        await asyncio.wait((self._reader, self._stderr), timeout=timeout)

    async def send_owner_message(self, message: str, *, streaming: bool) -> dict[str, Any]:
        # Running agents receive an explicit steer; idle sessions get a prompt,
        # which starts a run instead of leaving a queued follow-up stranded.
        if streaming:
            return await self.command("steer", message=message)
        return await self.command("prompt", message=message)

    async def _read_stdout(self) -> None:
        assert self.process.stdout
        while True:
            try:
                line = await self.process.stdout.readline()
            except ValueError:
                await self.on_event({"type": "rpc_protocol_error", "detail": "Pi RPC record exceeded size limit"})
                continue
            if not line:
                break
            try:
                record = json.loads(line)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                await self.on_event({"type": "rpc_protocol_error", "detail": str(exc)})
                continue
            if not isinstance(record, dict) or not isinstance(record.get("type"), str):
                await self.on_event(
                    {"type": "rpc_protocol_error", "detail": "Pi RPC record must be an object with a type"}
                )
                continue
            if record.get("type") == "response" and record.get("id") in self.pending:
                future = self.pending[record["id"]]
                if not future.done():
                    future.set_result(record)
            else:
                await self.on_event(record)
        error = RuntimeError(f"Pi RPC process exited with code {self.process.returncode}")
        for future in self.pending.values():
            if not future.done():
                future.set_exception(error)

    async def _drain_stderr(self) -> None:
        assert self.process.stderr
        while True:
            try:
                line = await self.process.stderr.readline()
            except ValueError:
                await self.on_event({"type": "runner_diagnostic", "text": "Pi stderr line exceeded size limit"})
                continue
            if not line:
                break
            await self.on_event({"type": "runner_diagnostic", "text": line.decode(errors="replace").rstrip()})

    async def close(self, timeout: float = 10) -> None:
        if self.process.stdin and not self.process.stdin.is_closing():
            self.process.stdin.close()
        try:
            await asyncio.wait_for(self.process.wait(), timeout=timeout)
        except TimeoutError:
            with suppress(ProcessLookupError):
                self.process.terminate()
            try:
                await asyncio.wait_for(self.process.wait(), timeout=timeout)
            except TimeoutError:
                with suppress(ProcessLookupError):
                    self.process.kill()
                await self.process.wait()
        with suppress(TimeoutError):
            await asyncio.wait_for(asyncio.gather(self._reader, self._stderr, return_exceptions=True), timeout=timeout)
