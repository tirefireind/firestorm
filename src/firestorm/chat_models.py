"""Model settings for a director's conversation and Pi's available catalog."""

from __future__ import annotations

import asyncio
import re
import subprocess
import time
from collections.abc import Mapping
from typing import Any

from firestorm.runtime.pi_rpc import pi_subprocess_environment

EFFORT_LEVELS = ("off", "minimal", "low", "medium", "high", "xhigh", "max")
DEFAULT_CHAT_MODEL = {"provider": "openai", "model": "gpt-6.2-sol", "thinking": "high"}
_PROVIDER = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")
_MODEL = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/:@-]{0,199}")


def validate_chat_model(choice: Any) -> dict[str, str]:
    if (
        not isinstance(choice, Mapping)
        or choice.keys() != DEFAULT_CHAT_MODEL.keys()
        or not all(isinstance(choice[key], str) for key in DEFAULT_CHAT_MODEL)
        or not _PROVIDER.fullmatch(choice["provider"])
        or not _MODEL.fullmatch(choice["model"])
        or choice["thinking"] not in EFFORT_LEVELS
    ):
        raise ValueError("Choose a provider, model, and effort from the available options")
    return dict(choice)


MODEL_USAGE = "Usage: /model provider/model [effort] (" + ", ".join(EFFORT_LEVELS) + ")."


def parse_model_switch(arguments: str) -> tuple[str, str, str | None]:
    words = arguments.split()
    if len(words) not in (1, 2):
        raise ValueError(MODEL_USAGE)
    provider, _, model = words[0].partition("/")
    effort = words[1] if len(words) == 2 else None
    validate_chat_model({"provider": provider, "model": model, "thinking": effort or "off"})
    return provider, model, effort


def pi_chat_model(state: Any) -> dict[str, str | None] | None:
    model = state.get("model") if isinstance(state, dict) else None
    if not isinstance(model, dict):
        return None
    provider, identifier = model.get("provider"), model.get("id")
    if not isinstance(provider, str) or not isinstance(identifier, str) or not provider or not identifier:
        return None
    effort = state.get("thinkingLevel")
    return {"provider": provider, "model": identifier, "thinking": effort if effort in EFFORT_LEVELS else None}


class PiModelCatalog:
    def __init__(self, executable: str) -> None:
        self.executable = executable
        self._default = {key: DEFAULT_CHAT_MODEL[key] for key in ("provider", "model")}
        self._models = [self._default]
        self._refresh_at = 0.0
        self._lock = asyncio.Lock()

    def _list(self) -> list[dict[str, str]]:
        result = subprocess.run(
            [self.executable, "--offline", "--no-mcp", "--no-approve", "--list-models"],
            capture_output=True,
            check=True,
            text=True,
            timeout=15,
            env=pi_subprocess_environment(),
        )
        rows = {}
        for line in result.stdout.splitlines():
            cells = line.split()
            if len(cells) < 6:
                continue
            provider, model, _, _, thinking, images, *_ = cells
            if (
                _PROVIDER.fullmatch(provider)
                and _MODEL.fullmatch(model)
                and thinking in ("yes", "no")
                and images in ("yes", "no")
            ):
                rows[(provider, model)] = {"provider": provider, "model": model}
        if not rows:
            return []
        rows.setdefault((self._default["provider"], self._default["model"]), self._default)
        return [rows[key] for key in sorted(rows)]

    async def available(self) -> list[dict[str, str]]:
        async with self._lock:
            if time.monotonic() < self._refresh_at:
                return self._models
            try:
                listed = await asyncio.to_thread(self._list)
            except (OSError, subprocess.SubprocessError):
                listed = []
            if listed:
                self._models = listed
            self._refresh_at = time.monotonic() + (60 if listed else 10)
            return self._models


# The keys match the worker Pi extension's provider request allowlist.
PARAMETER_BOUNDS = {
    "temperature": (0, 2),
    "top_p": (0, 1),
    "top_k": (1, 1000),
    "max_tokens": (1, 131072),
    "max_output_tokens": (1, 131072),
    "presence_penalty": (-2, 2),
    "frequency_penalty": (-2, 2),
    "seed": (0, 2147483647),
}
