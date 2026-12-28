"""The live console's commands, plus the commands loaded by its Pi runner."""

from __future__ import annotations

import re
from typing import Literal, TypedDict


class Command(TypedDict):
    name: str
    insert: str
    kind: Literal["command", "skill"]
    description: str


_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}")
CONSOLE_COMMANDS = {
    "/reload": "Reload an idle conversation or storm head without starting a new turn.",
    "/compact": "Compact the conversation context with Pi.",
    "/model": "Show or switch the active model: /model provider/model [effort].",
    "/status": "Show the current session status.",
    "/help": "Show available commands and help.",
}
PRIME_COMMANDS = {
    "/goal": "Restate this prime’s goal and start a fresh session.",
    "/subgoal": "Add a numbered subgoal, or list, remove <n>, or clear subgoals.",
}
NOTICE_COMMAND = "firestorm-notice"
CONTEXT_NOTICE_COMMAND = "firestorm-context-notice"

# Never route a console command (even if not available here) or an internal extension to Pi's prompt RPC.
RESERVED = {*CONSOLE_COMMANDS, *PRIME_COMMANDS, "/clear", f"/{NOTICE_COMMAND}", f"/{CONTEXT_NOTICE_COMMAND}"}


def slash_command(message: str) -> tuple[str, str] | None:
    parts = message.split(maxsplit=1)
    if parts and parts[0].startswith("/") and _NAME.fullmatch(parts[0][1:]):
        return parts[0], parts[1].strip() if len(parts) == 2 else ""
    return None


def _entry(name: str, kind: Literal["command", "skill"], description: str) -> Command:
    text = "".join(char for char in " ".join(description.split()) if char.isprintable())
    return {"name": name, "insert": name + " ", "kind": kind, "description": text[:160]}


def console_commands(*, runner: bool, prime: bool) -> list[Command]:
    commands = {"/status": CONSOLE_COMMANDS["/status"], "/help": CONSOLE_COMMANDS["/help"]}
    if runner:
        commands.update(CONSOLE_COMMANDS)
    if prime:
        commands.update(PRIME_COMMANDS)
    return [_entry(name, "command", description) for name, description in commands.items()]


def runner_commands(response: dict) -> list[Command]:
    """Project Pi's get_commands into a bounded, path-free reply and dispatch allowlist."""
    data = response.get("data")
    if not response.get("success") or not isinstance(data, dict) or not isinstance(data.get("commands"), list):
        raise RuntimeError(response.get("error") or "Pi did not report its loaded commands")
    commands: dict[str, Command] = {}
    for raw in data["commands"][:64]:
        if not isinstance(raw, dict):
            continue
        name, source, description = raw.get("name"), raw.get("source"), raw.get("description")
        if not isinstance(name, str) or source not in ("extension", "prompt", "skill"):
            continue
        if source == "skill" and not name.startswith("skill:"):
            name = f"skill:{name}"
        if not _NAME.fullmatch(name) or f"/{name}" in RESERVED:
            continue
        commands.setdefault(
            f"/{name}",
            _entry(
                f"/{name}",
                "skill" if source == "skill" else "command",
                description[:512] if isinstance(description, str) else "",
            ),
        )
    return list(commands.values())
