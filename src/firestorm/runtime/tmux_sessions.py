"""Create and reconcile persistent activation tmux sessions with libtmux."""

from __future__ import annotations

import re
import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

import libtmux

_SAFE_ID = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")


@dataclass(frozen=True)
class TmuxActivation:
    activation_id: str
    session_name: str
    pane_id: str | None
    attached_command: tuple[str, ...]
    created: bool


class TmuxSessionManager:
    """Own a dedicated tmux server and leave its activation sessions intact."""

    def __init__(self, *, state_root: Path) -> None:
        self.state_root = state_root
        self.state_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.socket_path = self.state_root / "tmux.sock"
        self.server = libtmux.Server(socket_path=self.socket_path, config_file="/dev/null")

    @staticmethod
    def session_name(activation_id: str) -> str:
        if not _SAFE_ID.fullmatch(activation_id):
            raise ValueError("activation ID contains characters unsafe for a tmux session name")
        return f"firestorm-{activation_id}"

    def find(self, activation_id: str):
        name = self.session_name(activation_id)
        try:
            return self.server.sessions.get(session_name=name, default=None)
        except (FileNotFoundError, libtmux.exc.LibTmuxException):
            return None  # No binary or reachable tmux server.

    def launch(
        self,
        *,
        activation_id: str,
        command: Sequence[str],
        cwd: Path,
        environment: dict[str, str] | None = None,
    ) -> TmuxActivation:
        name = self.session_name(activation_id)
        if existing := self.server.sessions.get(session_name=name, default=None):
            pane = existing.active_window.active_pane if existing.active_window else None
            return TmuxActivation(activation_id, name, pane.pane_id if pane else None, self.attach_command(name), False)
        if not command:
            raise ValueError("runner command must not be empty")
        session = self.server.new_session(
            session_name=name,
            start_directory=cwd,
            window_name="runner",
            window_command=shlex.join(list(command)),
            environment=environment,
            attach=False,
        )
        session.set_option("@firestorm_activation_id", activation_id)
        pane = session.active_window.active_pane if session.active_window else None
        return TmuxActivation(activation_id, name, pane.pane_id if pane else None, self.attach_command(name), True)

    def list(self) -> list[dict[str, str | None]]:
        result = []
        for session in self.server.sessions:
            name = session.session_name or ""
            if not name.startswith("firestorm-"):
                continue
            window = session.active_window
            pane = window.active_pane if window else None
            result.append(
                {
                    "session_name": name,
                    "activation_id": name.removeprefix("firestorm-"),
                    "pane_id": pane.pane_id if pane else None,
                    "pane_dead": str(pane.pane_dead) if pane else None,
                }
            )
        return result

    def attach_command(self, session_name: str) -> tuple[str, ...]:
        return ("tmux", "-S", str(self.socket_path), "attach-session", "-t", session_name)
