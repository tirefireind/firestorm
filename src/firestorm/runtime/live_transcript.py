"""Disposable runner-side transcript snapshots; no subscriber is on Pi's write path."""

from __future__ import annotations

import json
import os
from collections import deque
from pathlib import Path
from typing import Any

LIVE_BYTES = 256 << 10
LIVE_FRAMES = 512
_TEXT_CHARS = 16384
# A running call's arguments, for the console to show what it runs before Pi commits the message that asked for it
# (a long command can run for minutes first). Larger arguments wait for the commit.
_CALL_CHARS = 65536


def complete_offset(path: Path) -> int:
    """Return the end of the last complete line, without reading its body."""
    try:
        with path.open("rb") as file:
            end = os.fstat(file.fileno()).st_size
            while end:
                start = max(0, end - 8192)
                block = os.pread(file.fileno(), end - start, start)
                if (newline := block.rfind(b"\n")) != -1:
                    return start + newline + 1
                end = start
    except FileNotFoundError:
        pass
    return 0


class LiveTranscript:
    """A byte- and frame-bounded ring of replacement frames, not a reliable delta queue."""

    def __init__(self) -> None:
        self._frames: deque[tuple[str, int, dict[str, Any]]] = deque()
        self._bytes = 0
        self._assistant = ""
        self._assistant_base: int | None = None
        self._file_size: int | None = None
        self._committed_offset = 0

    def _base(self, path: Path) -> int:
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            return 0
        if size != self._file_size:
            self._committed_offset = complete_offset(path)
            self._file_size = size
        return self._committed_offset

    def observe(self, event: dict[str, Any], path: Path) -> None:
        kind = event["type"]
        if kind in {"message_start", "message_end"} and (event.get("message") or {}).get("role") == "assistant":
            self._assistant = ""
            if kind == "message_start":
                self._discard("assistant")
                # Pin the preview to this message, not to the file tail at each delta.
                self._assistant_base = self._base(path)
            else:
                # Pi can emit message_end before appending. Keep the pinned frame so
                # web can show it up to the commit, or until Pi moves on to tools.
                self._assistant_base = None
        elif kind == "tool_execution_start":
            if self._assistant_base is None:
                self._discard("assistant")  # The completed assistant message precedes its tool calls.
            call, args = event.get("toolCallId"), event.get("args")
            if isinstance(call, str) and isinstance(args, dict):
                text = json.dumps(args, ensure_ascii=False, indent=2)
                if len(text) <= _CALL_CHARS:
                    self._append(f"call:{call}", self._base(path), text)
        elif kind in {"agent_settled", "pi_process_exited", "auto_retry_start"}:
            self._frames.clear()
            self._bytes = 0
            self._assistant = ""
            self._assistant_base = None
        elif kind == "message_update":
            update = event.get("assistantMessageEvent") or {}
            delta = update.get("delta")
            if update.get("type") != "text_delta" or not isinstance(delta, str) or not delta:
                return
            if self._assistant_base is None:
                self._assistant_base = self._base(path)
            text = self._assistant + delta[: _TEXT_CHARS - len(self._assistant)]
            if text != self._assistant:
                self._assistant = text
                self._append("assistant", self._assistant_base, text)
        elif kind == "tool_execution_end" and isinstance(call := event.get("toolCallId"), str):
            self._discard(f"tool:{call}")
        elif kind == "tool_execution_update" and isinstance(call := event.get("toolCallId"), str):
            result = event.get("partialResult") or {}
            parts = result.get("content") if isinstance(result, dict) else None
            if not isinstance(parts, list):
                return
            text = ""
            for part in parts:
                if isinstance(part, dict) and part.get("type") == "text" and isinstance(part.get("text"), str):
                    text += part["text"][: _TEXT_CHARS - len(text)]
                    if len(text) == _TEXT_CHARS:
                        break
            if text:
                self._append(f"tool:{call}", self._base(path), text)

    def _append(self, key: str, base: int, text: str) -> None:
        frame = {"key": key, "base_committed_offset": base, "text": text}
        size = len(json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode()) + 1
        if size > LIVE_BYTES:
            return
        self._frames.append((key, size, frame))
        self._bytes += size
        while self._bytes > LIVE_BYTES or len(self._frames) > LIVE_FRAMES:
            self._bytes -= self._frames.popleft()[1]

    def _discard(self, key: str) -> None:
        remaining = deque()
        for other_key, size, frame in self._frames:
            if other_key == key:
                self._bytes -= size
            else:
                remaining.append((other_key, size, frame))
        self._frames = remaining

    def snapshot(self) -> list[dict[str, Any]]:
        # Slow readers need only the most recent replacement for each live item.
        return list({key: frame for key, _, frame in self._frames}.values())
