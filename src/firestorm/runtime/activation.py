"""Start and adopt per-activation runner hosts in Firestorm's tmux server."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import signal
import socket
import struct
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER, LEDGER_ROLES, SEARCH, SOURCE_ROLES
from firestorm.runtime.boot_identity import current_boot_id, read_birth_marker
from firestorm.runtime.command_guard import validate as validate_command_guard
from firestorm.runtime.paths import driver_directory, valid_pi_session_id, worker_pi_transcript
from firestorm.runtime.pidfd import open_pidfd, signal_pidfd
from firestorm.runtime.roles import RUNNER_ROLES, TANK_READER, TANK_ROLES, TANK_WRITER
from firestorm.runtime.suspension import resume_activation, suspend_activation
from firestorm.runtime.tmux_sessions import TmuxActivation, TmuxSessionManager
from firestorm.runtime.worker_checks import check_packet, default_ship_when_green_packet

ORPHAN_STOP_GRACE_SECONDS = 15
PI_EXTENSION = Path(__file__).resolve().parents[3] / "pi" / "src" / "index.ts"

#: tattle's tools, as its Pi extension registers them.
LEDGER_TOOLS = (
    "ledger_queue,ledger_claim,ledger_checkpoint,ledger_discover,ledger_block,ledger_release,ledger_integrate,"
    "ledger_discard,ledger_rows,ledger_read"
)
AGENT_WAKE_TOOLS = "firestorm_wake_in,firestorm_cancel_wake"
ROLE_TOOLS: dict[str, str] = {
    "critic": "read,bash,grep,find,ls,codemode,firestorm_log,firestorm_submit_review,firestorm_directions",
    "mender": "read,bash,edit,write,grep,find,ls,codemode,firestorm_log,firestorm_submit_repair,firestorm_directions",
    INTERACTIVE_IMPLEMENTER: "read,bash,edit,write,grep,find,ls,codemode,firestorm_log,firestorm_look,firestorm_supervise,firestorm_bundles,firestorm_consult,firestorm_directions",
    "supervisor": "read,grep,find,ls,codemode,firestorm_log,firestorm_look,firestorm_supervise,firestorm_bundles,firestorm_consult,firestorm_directions",
    "watchdog": "read,grep,find,ls,firestorm_log,firestorm_look,firestorm_watchdog",
    SEARCH: "read,grep,find,ls",
    TANK_READER: "read,grep,find,ls",
    TANK_WRITER: "read,grep,find,ls,edit,write",
}


def prime_harness_digests(
    extension: Path = PI_EXTENSION,
    actions: Path | None = None,
) -> tuple[str | None, str | None]:
    """Hash the Firestorm Pi tool code and its action manifest independent of the release path."""

    def digest(path: Path) -> str | None:
        try:
            return hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            return None

    tool_digest = digest(extension)
    if tool_digest is not None:
        # The entrypoint imports the worker battery from the same immutable
        # release directory. A plugin-only change is a harness change too.
        modules = sorted(extension.parent.glob("*.ts"))
        tool_digest = hashlib.sha256(json.dumps([(path.name, digest(path)) for path in modules]).encode()).hexdigest()
    return tool_digest, digest(actions or (extension.parent.parent / "actions.json"))


@dataclass(frozen=True)
class ManagedActivation:
    activation_id: str
    runner_root: Path
    journal: Path
    control_socket: Path
    events_socket: Path
    driver_socket: Path
    token_file: Path
    tmux: TmuxActivation


class ActivationManager:
    """Resolve stable activation paths and ask libtmux to create or adopt a runner."""

    def __init__(
        self,
        *,
        instance_root: Path,
        runner_command: Sequence[str],
        artifact_root: Path | None = None,
        workspace_root: Path | None = None,
    ) -> None:
        if not runner_command:
            raise ValueError("runner command must not be empty")
        self.instance_root = instance_root
        self.instance_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.runner_command = tuple(str(part) for part in runner_command)
        self.workspace_root = workspace_root.resolve() if workspace_root else None
        self.artifact_root = artifact_root or instance_root / "artifacts"
        self.artifact_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.tmux = TmuxSessionManager(state_root=instance_root / "tmux")
        self._orphan_stops: dict[str, tuple[int, float]] = {}

    @staticmethod
    def _bound_runner_fields(activation_id: str, runner_root: Path, pid: int) -> dict[str, str] | None:
        proc = Path(f"/proc/{pid}")
        args = [os.fsdecode(part) for part in (proc / "cmdline").read_bytes().split(b"\0")]
        fields = dict(zip(args, args[1:]))
        if fields.get("--activation-id") != activation_id:
            return None
        cwd = (proc / "cwd").resolve(strict=True)
        for key, path in (("--control-socket", "control.sock"), ("--journal", "events.jsonl")):
            value = fields.get(key)
            if not value or (cwd / value).resolve() != (runner_root / path).resolve():
                return None
        return fields

    @staticmethod
    def _bound_runner(activation_id: str, runner_root: Path, pid: int) -> bool:
        return ActivationManager._bound_runner_fields(activation_id, runner_root, pid) is not None

    def prime_harness(self, activation_id: str) -> tuple[str | None, str | None] | None:
        """Read tool digests from the exact resident prime, where immutable launch files still exist."""
        root = self.instance_root / "activations" / activation_id
        marker = read_birth_marker(driver_directory(root.parent, activation_id) / "birth.json", activation_id)
        if not marker or marker["boot_id"] != current_boot_id():
            return None
        try:
            fields = self._bound_runner_fields(activation_id, root, marker["runner_pid"])
        except OSError:
            return None
        if not fields or fields.get("--role") != "supervisor":
            return None
        extension = next(
            (
                Path(arg.removeprefix("--pi-arg="))
                for arg in fields
                if arg.startswith("--pi-arg=/") and arg.endswith("/pi/src/index.ts")
            ),
            None,
        )
        if extension is None:
            return None
        actions = fields.get("--actions-manifest")
        tool_digest, action_digest = prime_harness_digests(extension, Path(actions) if actions else None)
        if actions and not Path(actions).name.startswith("actions-"):
            action_digest = None  # Earlier dispatcher releases reused a mutable actions.json path.
        return tool_digest, action_digest

    def _stop_bound_process(self, activation_id: str, runner_root: Path, pid: int) -> bool | None:
        """False while stopping, True after exit, and None if the process has a different identity."""
        try:
            pidfd = open_pidfd(pid)
        except ProcessLookupError:
            self._orphan_stops.pop(activation_id, None)
            return True
        try:
            if not self._bound_runner(activation_id, runner_root, pid):
                return None
            now = time.monotonic()
            previous = self._orphan_stops.get(activation_id)
            if previous and previous[0] == pid:
                if now >= previous[1]:
                    signal_pidfd(pidfd, signal.SIGKILL)
            else:
                signal_pidfd(pidfd, signal.SIGTERM)
                self._orphan_stops[activation_id] = (pid, now + ORPHAN_STOP_GRACE_SECONDS)
            return False
        except (FileNotFoundError, ProcessLookupError):
            self._orphan_stops.pop(activation_id, None)
            return True
        finally:
            os.close(pidfd)

    def stop_orphaned(self, activation_id: str) -> bool:
        """Stop a finished watch activation when its driver socket no longer answers."""
        self.tmux.session_name(activation_id)
        runner_root = self.instance_root / "activations" / activation_id
        driver_root = driver_directory(runner_root.parent, activation_id)
        marker = read_birth_marker(driver_root / "birth.json", activation_id)
        if marker is not None and marker["boot_id"] != current_boot_id():
            marker = None
        if marker is not None and self._stop_bound_process(activation_id, runner_root, marker["runner_pid"]) is False:
            return False

        # Check for a surviving peer even if the recorded PID exited or was recycled.
        control = runner_root / "control.sock"
        if control.is_socket():
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                connection.settimeout(1)
                try:
                    connection.connect(str(control))
                except (FileNotFoundError, ConnectionRefusedError):
                    pass
                else:
                    pid, uid, _gid = struct.unpack(
                        "3i", connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
                    )
                    if uid != os.geteuid() or pid <= 0:
                        return False  # Cannot verify this peer.
                    if self._stop_bound_process(activation_id, runner_root, pid) is False:
                        return False

        if marker is None:
            try:
                receipt = json.loads((driver_root / "exit.json").read_text())
            except (FileNotFoundError, ValueError):
                receipt = None
            if (
                isinstance(receipt, dict)
                and receipt.get("activation_id") == activation_id
                and isinstance(receipt.get("stop_command_id"), str)
                and receipt["stop_command_id"]
                and type(receipt.get("runner_pid")) is int
                and receipt["runner_pid"] > 0
            ):
                if self._stop_bound_process(activation_id, runner_root, receipt["runner_pid"]) is False:
                    return False
            # Without a birth or exit record, tmux may still own a starting runner.
            elif (runner_root / "activation.token").is_file():
                session = self.tmux.find(activation_id)
                pane = session.active_window.active_pane if session and session.active_window else None
                if pane is not None and str(pane.pane_dead).lower() not in {"1", "true", "yes"}:
                    return bool(self._stop_bound_process(activation_id, runner_root, int(pane.pane_pid)))

        self._orphan_stops.pop(activation_id, None)
        return True

    def pause_activation(self, activation_id: str) -> bool:
        self.tmux.session_name(activation_id)
        root = self.instance_root / "activations" / activation_id
        marker = read_birth_marker(driver_directory(root.parent, activation_id) / "birth.json", activation_id)
        if not marker or marker["boot_id"] != current_boot_id():
            return False
        pid = marker["runner_pid"]
        try:
            descriptor = open_pidfd(pid)
        except ProcessLookupError:
            return True
        try:
            if not self._bound_runner(activation_id, root, pid):
                return False
            return suspend_activation(root, pid, descriptor)
        except FileNotFoundError:
            return True
        finally:
            os.close(descriptor)

    def resume_activation(self, activation_id: str) -> bool:
        self.tmux.session_name(activation_id)
        return resume_activation(self.instance_root / "activations" / activation_id)

    def launch(
        self,
        *,
        activation_id: str,
        cwd: Path,
        pi: str = "pi",
        campaign_id: str | None = None,
        role: str = "mender",
        task_ref: str | None = None,
        model_config: dict | None = None,
        worker_session_root: str | None = None,
        worker_pi_session_id: str | None = None,
        recover_only: bool = False,
        start_idle: bool = False,
        bazel_cache_dir: Path | None = None,
        readable_paths: Sequence[Path] = (),
        forge_file: Path | None = None,
        local_only: bool = False,
        unsandboxed: bool = False,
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
        skill_paths: Sequence[Path] = (),
        system_prompt: str | None = None,
        text_only: bool = False,
        compact_at_tokens: int | None = None,
    ) -> ManagedActivation:
        self.tmux.session_name(activation_id)  # validate before deriving any filesystem path
        if role not in RUNNER_ROLES:
            raise ValueError("invalid activation role")
        if unsandboxed and (role not in {"supervisor", INTERACTIVE_IMPLEMENTER} or local_only or text_only):
            raise ValueError("only a director's head can run unsandboxed")
        if text_only and (
            role != "supervisor"
            or any((readable_paths, forge_file, ledger_home, ci_diagnostics, actions_manifest, skill_paths))
        ):
            raise ValueError("a text-only activation cannot take tools, credentials, or extra paths")
        if role in TANK_ROLES and readable_paths:
            raise ValueError("a tank cannot mount extra readable paths")
        if bazel_cache_dir is None or (forge_file and role not in SOURCE_ROLES):
            raise ValueError("watch activations require a Bazel cache, and only source roles take a forge credential")
        if local_only and forge_file is not None:
            raise ValueError("local-only fork activations cannot receive forge credentials")
        if ledger_home is not None and role not in LEDGER_ROLES:
            raise ValueError("a ledger home is for a supervisor, mender, or interactive chat")
        if actions_manifest is not None and role not in {"supervisor", INTERACTIVE_IMPLEMENTER}:
            raise ValueError("an actions manifest is for a supervisor or interactive chat")
        if system_prompt is not None and role not in {"critic", "supervisor", INTERACTIVE_IMPLEMENTER, *TANK_ROLES}:
            raise ValueError("an appended system prompt is for a critic, supervisor, or interactive room")
        if worker_session_root is not None:
            # A mender resumes the repair it opened a pull request for;
            # a supervisor's head, lost with its runner, resumes itself.
            if (
                role not in {"mender", "supervisor", INTERACTIVE_IMPLEMENTER}
                or worker_session_root == activation_id
                or not valid_pi_session_id(worker_pi_session_id)
            ):
                raise ValueError("invalid worker session continuation")
            self.tmux.session_name(worker_session_root)
            prior = self.tmux.find(worker_session_root)
            pane = prior.active_window.active_pane if prior and prior.active_window else None
            if pane and str(pane.pane_dead).lower() not in {"1", "true", "yes"}:
                raise ValueError("previous worker session is still running")
        elif worker_pi_session_id is not None:
            raise ValueError("worker Pi session ID needs a source activation")
        if model_config is not None and (
            set(model_config)
            not in (
                {"template", "provider", "model", "thinking", "parameters", "budget"},
                {"template", "provider", "model", "thinking", "parameters", "budget", "tool_timeouts"},
            )
            or not all(isinstance(model_config[key], str) for key in ("provider", "model", "thinking"))
            or not isinstance(model_config["parameters"], dict)
            or not isinstance(model_config["budget"], dict)
            or not isinstance(model_config.get("tool_timeouts", {}), dict)
        ):
            raise ValueError("invalid workflow actor model configuration")
        runner_root = self.instance_root / "activations" / activation_id
        runner_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        driver_root = self.instance_root / "driver" / activation_id
        if driver_root.is_symlink():
            raise ValueError("driver directory must not be a symlink")
        legacy_runner = any((runner_root / name).exists() for name in ("driver.sock", "birth.json", "events.jsonl"))
        if not driver_root.exists() and legacy_runner:
            driver_root = runner_root
        else:
            driver_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        session_dir = (
            self.instance_root / "activations" / worker_session_root / "pi-session"
            if worker_session_root
            else runner_root / "pi-session"
        )
        if worker_pi_session_id is not None:
            worker_pi_transcript(session_dir, worker_pi_session_id)
        journal = runner_root / "events.jsonl"
        control = runner_root / "control.sock"
        events = runner_root / "events.sock"
        driver = driver_root / "driver.sock"
        if any(len(os.fsencode(path)) >= 108 for path in (control, events, driver)):
            raise ValueError("activation socket path exceeds Linux's 107-byte limit; use a shorter instance-root alias")
        token_file = runner_root / "activation.token"
        if not token_file.exists():
            token_file.write_text(secrets.token_urlsafe(32) + "\n")
            token_file.chmod(0o600)
        resume_runner = False
        if recover_only and not journal.is_file():
            raise ValueError("runner recovery requires an existing journal")
        if journal.exists() and journal.stat().st_size:
            marker = read_birth_marker(driver_root / "birth.json", activation_id)
            if marker is None:
                raise ValueError("existing activation lacks a valid runner birth marker")
            try:
                os.kill(marker["runner_pid"], 0)
            except ProcessLookupError:
                prior_running = False
            else:
                prior_running = True
            if prior_running:
                session = self.tmux.find(activation_id)
                pane = session.active_window.active_pane if session and session.active_window else None
                if (
                    pane is None
                    or str(pane.pane_dead).lower() in {"1", "true", "yes"}
                    or int(pane.pane_pid) != marker["runner_pid"]
                ):
                    raise ValueError("previous runner process is still alive outside its tmux pane")
            else:
                with journal.open("rb") as stream:
                    last = stream.readlines()[-1]
                try:
                    stopped = json.loads(last)
                except (ValueError, UnicodeDecodeError) as exc:
                    raise ValueError("existing activation journal has an invalid tail") from exc
                if (
                    stopped.get("activation_id") != activation_id
                    or stopped.get("type") != "runner_stopped"
                    or stopped.get("stop_command_id") is not None
                ):
                    raise ValueError("existing activation was not interrupted for runner recovery")
                resume_runner = True
        if recover_only and (not resume_runner or not any(session_dir.glob("*.jsonl"))):
            raise ValueError("runner recovery requires a stopped runner and saved Pi session")
        command = [
            *self.runner_command,
            "--activation-id",
            activation_id,
            "--role",
            role,
            "--cwd",
            str(cwd.resolve()),
            "--session-dir",
            str(session_dir),
            "--journal",
            str(journal),
            "--control-socket",
            str(control),
            "--events-socket",
            str(events),
            "--driver-socket",
            str(driver),
            "--activation-token-file",
            str(token_file),
            "--artifact-root",
            str(self.artifact_root.resolve()),
            "--pi",
            pi,
            "--pi-arg=--no-extensions",
            "--pi-arg=--no-mcp",
            "--pi-arg=--no-skills",
            "--pi-arg=--no-prompt-templates",
        ]
        if text_only:
            # Untrusted findings go to the model with an empty toolset, even on resume.
            command.extend(["--pi-arg=--no-tools", "--pi-arg=--no-context-files"])
        elif role in TANK_ROLES:
            # A cold tmux server can inherit the dispatcher's Bazel runfiles.
            # The independently built runner must resolve its own runfiles.
            command[:0] = ["/usr/bin/env", "-u", "RUNFILES_DIR", "-u", "RUNFILES_MANIFEST_FILE"]
            # File editing is the writable room's only additional capability.
            # Do not load any project-local config or generic execution tools.
            command.extend(
                [
                    "--pi-arg=--no-context-files",
                    "--pi-arg=--no-approve",
                    "--pi-arg=--no-themes",
                    "--pi-arg=--offline",
                    "--pi-arg=--extension",
                    "--pi-arg=" + str(PI_EXTENSION.with_name("tank-files.ts")),
                ]
            )
        else:
            command.extend(["--pi-arg=--extension", "--pi-arg=" + str(PI_EXTENSION)])
        if not text_only and role in SOURCE_ROLES:
            command.extend(
                [
                    "--pi-arg=--extension",
                    "--pi-arg=builtin:codemode",
                    "--cache-root",
                    str(self.instance_root.resolve() / "cache"),
                ]
            )
        if guard_json is not None:
            validate_command_guard(json.loads(guard_json))
            command.extend(["--command-guard", guard_json])
        if ship_when_green:
            if role != "mender":
                raise ValueError("only an implementer is governed to ship when green")
            checks_json = checks_json or default_ship_when_green_packet()
        if checks_json is not None:
            if role != "mender":
                raise ValueError("worker checks require a mender")
            check_packet(json.loads(checks_json))
            command.extend(["--worker-checks", checks_json])
        if test_policy is not None:
            if role != "mender" or test_base is None:
                raise ValueError("a test policy requires a mender and its pinned Git base")
            command.extend(["--test-policy", test_policy, "--test-base", test_base])
            if test_target is not None:
                command.extend(["--test-target", test_target])
        for skill_path in skill_paths:
            local_skill = (cwd / skill_path).resolve()
            if role != "mender" or skill_path.is_absolute() or not local_skill.is_relative_to(cwd.resolve()):
                raise ValueError("an explicit mender skill must be inside its checkout")
            command.extend(["--pi-arg=--skill", f"--pi-arg={local_skill}"])
        if resume_runner:
            command.append("--resume-runner")
        if start_idle:
            command.append("--start-idle")
        if unsandboxed:
            command.append("--unsandboxed")
        if not text_only:
            tools = ROLE_TOOLS[role]
            if unsandboxed and role == "supervisor":
                tools += ",bash"
            if role in {"critic", "supervisor", "mender", INTERACTIVE_IMPLEMENTER}:
                tools += ",checkpoint,rewind"
            if role in {"critic", "mender", INTERACTIVE_IMPLEMENTER}:
                tools += ",ast_grep"
            if role in {"mender", INTERACTIVE_IMPLEMENTER}:
                tools += ",ast_edit,lsp"
            if ledger_home is not None:
                tools = f"{tools},{LEDGER_TOOLS}"
                command.extend(["--ledger-home", str(ledger_home)])
            if ci_diagnostics and role in SOURCE_ROLES:
                tools += ",firestorm_ci_diagnostics"
                command.append("--ci-diagnostics")
            if role in SOURCE_ROLES:
                tools = f"{tools},{AGENT_WAKE_TOOLS}"
                if role != "mender":
                    tools += ",firestorm_notify"
            command.extend(["--pi-arg=--tools", f"--pi-arg={tools}"])
        command.extend(["--bazel-cache-dir", str(bazel_cache_dir)])
        for path in readable_paths:
            command.extend(["--readable-path", str(path)])
        if actions_manifest is not None:
            command.extend(["--actions-manifest", str(actions_manifest)])
        if forge_file is not None:
            command.extend(["--forge-file", str(forge_file)])
        if local_only:
            command.append("--local-only")
        for flag, val in (("--agent-id", agent_id), ("--task-ref", task_ref)):
            if val is not None:
                command.extend([flag, val])
        if model_config is not None:
            command.extend(
                [
                    "--pi-arg=--provider",
                    f"--pi-arg={model_config['provider']}",
                    "--pi-arg=--model",
                    f"--pi-arg={model_config['model']}",
                    "--pi-arg=--thinking",
                    f"--pi-arg={model_config['thinking']}",
                    "--request-parameters-json",
                    json.dumps(model_config["parameters"], sort_keys=True),
                    "--budget-json",
                    json.dumps(model_config["budget"], sort_keys=True),
                    "--tool-timeouts-json",
                    json.dumps(model_config.get("tool_timeouts", {}), sort_keys=True),
                ]
            )
        if compact_at_tokens is not None:
            if type(compact_at_tokens) is not int:
                raise ValueError("a compaction threshold is a whole number of tokens")
            command.extend(["--compact-at-tokens", str(compact_at_tokens)])
        if worker_pi_session_id is not None:
            command.extend(["--resume-pi-session-id", worker_pi_session_id])
        if system_prompt is not None:
            # Repository instructions can exceed tmux's packed command size limit.
            prompt_file = runner_root / "system-prompt.txt"
            with tempfile.NamedTemporaryFile(dir=runner_root, delete=False) as temporary:
                staging = Path(temporary.name)
                try:
                    temporary.write(system_prompt.encode("utf-8"))
                    temporary.flush()
                    staging.replace(prompt_file)
                finally:
                    staging.unlink(missing_ok=True)
            command.extend(["--system-prompt-file", str(prompt_file.absolute())])
        # The tmux server outlives broker and runner releases. Pass the current
        # service paths; the py_venv_binary runner resolves its own imports.
        runner_environment = {
            key: os.environ[key]
            for key in (
                "PATH",
                "FIRESTORM_BRIDGE_URL",
                "FIRESTORM_WORKSPACE_ROOT",
                "FIRESTORM_IDLE_COMPACTION_SECONDS",
                "FIRESTORM_MIN_COMPACTION_TOKENS",
            )
            if key in os.environ
        }
        tmux_activation = self.tmux.launch(
            activation_id=activation_id,
            command=command,
            cwd=(self.workspace_root or cwd).resolve(),
            environment=runner_environment,
        )
        return ManagedActivation(
            activation_id, runner_root, journal, control, events, driver, token_file, tmux_activation
        )
