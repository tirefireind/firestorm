"""Read Tattle through its validated TypeScript reducer and schema boundary."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator


class TattleError(RuntimeError):
    pass


class TattleUncertain(TattleError):
    """The append may have happened; reconcile using the same command ID."""


class TattleTracker:
    def __init__(
        self, *, ledger: Path, node: Path, cli: Path, schema: Path, writer: Path | None = None, timeout: float = 15
    ) -> None:
        self.ledger = ledger.resolve()
        self.node = node
        self.cli = cli
        self.writer = writer
        self.timeout = timeout
        self.validator = Draft202012Validator(json.loads(schema.read_text()))

    @property
    def capabilities(self) -> dict[str, bool]:
        return {"snapshot": True, "changes": True, "get_item": True, "apply_operation": self.writer is not None}

    def _read(self, kind: str, *, since: int | None = None) -> dict[str, Any]:
        command = [str(self.node), str(self.cli), kind, str(self.ledger)]
        if since is not None:
            if type(since) is not int or since < 0:
                raise ValueError("Tattle cursor must be a nonnegative line number")
            command.extend(["--since", str(since)])
        try:
            process = subprocess.run(command, capture_output=True, text=True, timeout=self.timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise TattleError(f"Tattle read failed: {exc}") from exc
        if process.returncode:
            raise TattleError(
                f"Tattle {kind} exited {process.returncode}: {(process.stderr or process.stdout).strip()[:500]}"
            )
        try:
            document = json.loads(process.stdout)
        except ValueError as exc:
            raise TattleError("Tattle returned invalid JSON") from exc
        errors = sorted(
            self.validator.iter_errors(document), key=lambda error: tuple(str(p) for p in error.absolute_path)
        )
        if errors:
            error = errors[0]
            location = "/".join(str(part) for part in error.absolute_path) or "document"
            raise TattleError(f"Tattle state.v1 violation at {location}: {error.message}")
        if document["kind"] != kind or Path(document["ledger"]).resolve() != self.ledger:
            raise TattleError("Tattle returned a document for a different request")
        return document

    def state(self) -> dict[str, Any]:
        """Every item as the ledger stands now: its status, holder and unmet dependencies."""
        return self._read("state")

    def snapshot(self) -> dict[str, Any]:
        return self._read("snapshot")

    def changes(self, cursor: int) -> dict[str, Any]:
        return self._read("events", since=cursor)

    def get_item(self, item_ref: str) -> dict[str, Any] | None:
        return next((item for item in self._read("state")["items"] if item["id"] == item_ref), None)

    def apply_operation(
        self, command_id: str, expected_revision: int, operation: dict[str, Any], *, actor: str = "firestorm-dispatch"
    ) -> dict[str, Any]:
        if self.writer is None:
            raise TattleError("Tattle writer bridge is not configured; tracker writes are unavailable")
        request = {
            "command_id": command_id,
            "expected_revision": expected_revision,
            "actor": actor,
            "operation": operation,
        }
        env = os.environ.copy()
        env["FIRESTORM_TATTLE_LOCK_HELD"] = "1"
        command = [
            "flock",
            "-x",
            "-w",
            str(self.timeout),
            str(self.ledger) + ".firestorm.lock",
            str(self.node),
            str(self.writer),
            str(self.ledger),
        ]
        try:
            process = subprocess.run(
                command,
                input=json.dumps(request),
                capture_output=True,
                text=True,
                timeout=self.timeout + 2,
                check=False,
                env=env,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise TattleUncertain(f"Tattle writer result is uncertain; reconcile command {command_id}: {exc}") from exc
        try:
            result = json.loads(process.stdout)
        except ValueError as exc:
            raise TattleUncertain(f"Tattle writer result is uncertain; reconcile command {command_id}") from exc
        if process.returncode or not result.get("ok"):
            raise TattleError(str(result.get("error", "Tattle writer failed")))
        if result.get("command_id") != command_id or result.get("status") not in {"applied", "duplicate"}:
            raise TattleUncertain("Tattle writer returned an invalid command result")
        return result


def ensure_plan_default(home: Path) -> None:
    """Give a Firestorm plan a default name without replacing a user's Tattle configuration."""
    try:
        with (home / "tattle.json").open("x") as stream:
            stream.write('{"default": "plan"}\n')
    except FileExistsError:
        pass


def packaged_tracker(ledger: Path, *, writes: bool = False) -> TattleTracker:
    """A reader for `ledger` through the tattle that ships beside Firestorm, in the source tree and in
    a release's runfiles alike."""
    tattle = Path(__file__).resolve().parents[4] / "tattle"
    runtime = os.environ.get("TATTLE_NODE") or shutil.which("node")
    if not runtime:
        raise RuntimeError("Node is unavailable")
    return TattleTracker(
        ledger=ledger,
        node=Path(runtime),
        cli=tattle / "ctl/tattlectl.ts",
        schema=tattle / "schema/state.v1.schema.json",
        # Firestorm's own writer, appending under the ledger's lock.
        writer=tattle.parent / "firestorm" / "writer" / "src" / "main.ts" if writes else None,
    )
