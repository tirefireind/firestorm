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
from typing import NotRequired, Sequence, TypedDict

from firestorm.plugins.agent import PROFILES, RUNNER_DEFAULT_SESSION_CLASS, goal_session_routing, profile_for
from firestorm.runtime.boot_identity import birth_marker_pid_absent, current_boot_id, read_birth_marker
from firestorm.runtime.command_guard import validate as validate_command_guard
from firestorm.runtime.handoff import PhaseHandoff, validate_handoff_tools
from firestorm.runtime.journal import LIFECYCLE_LOG, last_complete_line, runner_journal_path
from firestorm.runtime.paths import CANONICAL_WORKSPACE, driver_directory, valid_pi_session_id, worker_pi_transcript
from firestorm.runtime.pi_credentials import auth_path
from firestorm.runtime.pi_resources import HeadPiResources, stage_head_pi_resources
from firestorm.runtime.pi_session_fork import fork_pi_session
from firestorm.runtime.pidfd import open_pidfd, signal_pidfd
from firestorm.runtime.suspension import resume_activation, suspend_activation
from firestorm.runtime.tmux_sessions import TmuxActivation, TmuxSessionManager
from firestorm.runtime.worker_checks import resolve_worker_checks, validate_test_policy


class SessionFork(TypedDict):
    source_transcript: Path
    cut_turn: NotRequired[int | None]
    rewrite_opening_user: NotRequired[str | None]
    redact_paths: NotRequired[tuple[tuple[str, str], ...]]


def _write_private_launch_file(path: Path, content: str) -> None:
    # The bootstrap packet can exceed tmux's packed command size limit.
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as temporary:
        staging = Path(temporary.name)
        try:
            temporary.write(content.encode("utf-8"))
            temporary.flush()
            staging.replace(path)
        finally:
            staging.unlink(missing_ok=True)


def prepare_pi_fork(activation_root: Path, options: SessionFork, cwd: Path, canonical_workspace: bool) -> str:
    """Materialize a private Pi session before dispatch, returning its new resume ID."""
    session_dir = activation_root / "pi-session"
    if session_dir.is_symlink() or session_dir.parent.is_symlink():
        raise ValueError("Pi fork session path must not be a symlink")
    activation_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    session_dir.mkdir(mode=0o700, exist_ok=True)
    journal = runner_journal_path(activation_root)
    if (journal.exists() and journal.stat().st_size) or any(session_dir.glob("*.jsonl")):
        raise ValueError("a Pi session fork requires a fresh activation session")
    host_cwd = str(cwd.resolve())
    session_cwd = str(CANONICAL_WORKSPACE) if canonical_workspace else host_cwd
    paths = options.get("redact_paths", ())
    if canonical_workspace and not any(source == host_cwd for source, _ in paths):
        paths = (*paths, (host_cwd, session_cwd))
    with tempfile.TemporaryDirectory(dir=session_dir) as temporary:
        staging = Path(temporary) / "fork.jsonl"
        session_id = fork_pi_session(
            options["source_transcript"],
            staging,
            cut_turn=options.get("cut_turn"),
            rewrite_opening_user=options.get("rewrite_opening_user"),
            canonical_cwd=session_cwd,
            redact_paths=paths,
        )
        staging.rename(session_dir / f"fork_{session_id}.jsonl")
    return session_id


ORPHAN_STOP_GRACE_SECONDS = 15
PI_EXTENSION = Path(__file__).resolve().parents[3] / "pi" / "src" / "index.ts"

#: tattle's tools, as its Pi extension registers them.
LEDGER_TOOLS = (
    "ledger_queue,ledger_claim,ledger_checkpoint,ledger_discover,ledger_block,ledger_release,ledger_integrate,"
    "ledger_discard,ledger_rows,ledger_read"
)
AGENT_WAKE_TOOLS = "firestorm_wake_in,firestorm_cancel_wake"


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
        credentials_path: Path | None = None,
    ) -> None:
        if not runner_command:
            raise ValueError("runner command must not be empty")
        self.instance_root = instance_root
        self.instance_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.runner_command = tuple(str(part) for part in runner_command)
        self.workspace_root = workspace_root.resolve() if workspace_root else None
        # Bind through argv, not the environment of a possibly older tmux server.
        self.credentials_path = auth_path(credentials_path)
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
        control, journal = fields.get("--control-socket"), fields.get("--journal")
        if not control or (cwd / control).resolve() != (runner_root / "control.sock").resolve():
            return None
        if not journal or (cwd / journal).resolve() not in {
            (runner_root / name).resolve() for name in ("events.jsonl", LIFECYCLE_LOG)
        }:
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
        if not fields:
            return None
        profile = PROFILES.get(fields.get("--role", ""))
        if profile is None or not profile.allows("stable_head"):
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
        role: str = RUNNER_DEFAULT_SESSION_CLASS,
        task_ref: str | None = None,
        model_config: dict | None = None,
        worker_session_root: str | None = None,
        worker_pi_session_id: str | None = None,
        fork_from_session: SessionFork | None = None,
        phase_handoff: PhaseHandoff | None = None,
        prepared_fork_id: str | None = None,
        canonical_workspace: bool = False,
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
        head_resources: HeadPiResources | None = None,
        system_prompt: str | None = None,
        text_only: bool = False,
        compact_at_tokens: int | None = None,
        review_report_contract: str | None = None,
    ) -> ManagedActivation:
        self.tmux.session_name(activation_id)  # validate before deriving any filesystem path
        profile = profile_for(role)
        if unsandboxed and (not profile.allows_unsandboxed(local_only=local_only) or text_only):
            raise ValueError("only a director's head can run unsandboxed")
        if text_only and (
            not profile.allows("text_only")
            or any((readable_paths, forge_file, ledger_home, ci_diagnostics, actions_manifest, skill_paths))
        ):
            raise ValueError("a text-only activation cannot take tools, credentials, or extra paths")
        if head_resources is not None and (
            text_only
            or canonical_workspace
            or task_ref != f"goal:{campaign_id}"
            or not goal_session_routing(role).receiver
        ):
            raise ValueError("Explicit head Pi resources require a non-text-only resident goal session")
        if review_report_contract is not None and (text_only or "firestorm_submit_review" not in profile.tools):
            raise ValueError("a review report contract requires a review tool")
        if profile.scope == "room" and readable_paths:
            raise ValueError("a tank cannot mount extra readable paths")
        if bazel_cache_dir is None or (forge_file and not profile.allows("source_credentials")):
            raise ValueError("watch activations require a Bazel cache, and only source roles take a forge credential")
        if local_only and forge_file is not None:
            raise ValueError("local-only fork activations cannot receive forge credentials")
        if ledger_home is not None and not profile.allows("ledger"):
            raise ValueError("a ledger home is for a supervisor, mender, or interactive chat")
        if actions_manifest is not None and not profile.allows("action_manifest"):
            raise ValueError("an actions manifest is for a supervisor or interactive chat")
        if system_prompt is not None and not profile.allows("system_prompt"):
            raise ValueError("an appended system prompt is for a critic, supervisor, or interactive room")
        if canonical_workspace and (profile.filesystem != "source_read_only" or unsandboxed or text_only):
            raise ValueError("a canonical workspace requires a sandboxed read-only source worktree")
        if (
            start_idle
            and profile.lifecycle != "conversation"
            and not (
                profile.allows("stable_head") and task_ref.startswith("goal:") and worker_pi_session_id is not None
            )
        ):
            raise ValueError("only conversations and continuing goal heads can start idle")
        new_fork = fork_from_session is not None or prepared_fork_id is not None
        if phase_handoff is not None:
            phase_handoff.validate_launch(
                continuing=new_fork
                or worker_session_root is not None
                or worker_pi_session_id is not None
                or recover_only,
                start_idle=start_idle,
                canonical_workspace=canonical_workspace,
                unsandboxed=unsandboxed,
                filesystem=profile.filesystem,
            )
        if new_fork and (worker_session_root is not None or worker_pi_session_id is not None or recover_only):
            raise ValueError("a Pi session fork cannot continue or recover an existing session")
        if fork_from_session is not None and prepared_fork_id is not None:
            raise ValueError("a Pi session fork must be requested or prepared, not both")
        if worker_session_root is not None:
            # A mender resumes the repair it opened a pull request for;
            # a supervisor's head, lost with its runner, resumes itself.
            if (
                not profile.allows("continue_session")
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
        pi_session_id = worker_pi_session_id
        if pi_session_id is not None:
            worker_pi_transcript(session_dir, pi_session_id)
        journal = runner_journal_path(runner_root)
        if phase_handoff is not None and (
            (journal.exists() and journal.stat().st_size) or any(session_dir.glob("*.jsonl"))
        ):
            raise ValueError("phase handoff requires a fresh activation session")
        if new_fork and journal.exists() and journal.stat().st_size:
            raise ValueError("a Pi session fork requires a fresh activation session")
        if prepared_fork_id is not None:
            # Preflight may have copied into this child's directory before recording the
            # final prompt. It must never open a worker continuation or a historical run.
            if runner_root.is_symlink() or session_dir.is_symlink():
                raise ValueError("Pi fork session path must not be a symlink")
            worker_pi_transcript(session_dir, prepared_fork_id)
            if [path.name for path in session_dir.glob("*.jsonl")] != [f"fork_{prepared_fork_id}.jsonl"]:
                raise ValueError("a prepared Pi fork must be the only saved session in the new activation")
            pi_session_id = prepared_fork_id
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
            birth = driver_root / "birth.json"
            marker = read_birth_marker(birth, activation_id)
            if marker is None:
                raise ValueError("existing activation lacks a valid runner birth marker")
            if marker["boot_id"] == current_boot_id() and not birth_marker_pid_absent(marker, birth_path=birth):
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
                    last = last_complete_line(stream, journal.stat().st_size) or b"{}"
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
        if fork_from_session is not None:
            pi_session_id = prepare_pi_fork(runner_root, fork_from_session, cwd, canonical_workspace)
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
            "--pi-credentials",
            str(self.credentials_path),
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
        elif profile.scope == "room":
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
        if not text_only and profile.allows("codemode"):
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
        worker_checks_allowed = profile.allows("worker_checks")
        checks_json = resolve_worker_checks(
            # The launcher historically defaults an empty packet when shipping when green.
            (checks_json or None) if ship_when_green else checks_json,
            allowed=worker_checks_allowed,
            ship_when_green=ship_when_green,
            ship_grant_error="only an implementer is governed to ship when green",
            packet_grant_error="worker checks require a mender",
        )
        if checks_json is not None:
            command.extend(["--worker-checks", checks_json])
        validate_test_policy(
            test_policy,
            test_base,
            test_target,
            allowed=worker_checks_allowed,
            strict=False,
            invalid_policy_error="a test policy requires a mender and its pinned Git base",
        )
        if test_policy is not None:
            assert test_base is not None  # Validated together with test_policy above.
            command.extend(["--test-policy", test_policy, "--test-base", test_base])
            if test_target is not None:
                command.extend(["--test-target", test_target])
        for skill_path in skill_paths:
            local_skill = (cwd / skill_path).resolve()
            if not profile.allows("explicit_skills") or skill_path.is_absolute() or not local_skill.is_relative_to(cwd.resolve()):
                raise ValueError("an explicit mender skill must be inside its checkout")
            command.extend(["--pi-arg=--skill", f"--pi-arg={local_skill}"])
        if head_resources is not None:
            mount, resource_args = stage_head_pi_resources(
                head_resources,
                cwd,
                runner_root,
                instance_root=self.instance_root,
            )
            command.extend(resource_args)
            if mount is not None:
                readable_paths = (*readable_paths, mount)
        if resume_runner:
            command.append("--resume-runner")
        if start_idle:
            command.append("--start-idle")
        if unsandboxed:
            command.append("--unsandboxed")
        if canonical_workspace:
            command.append("--canonical-workspace")
        if not text_only:
            tools = list(profile.tools)
            if unsandboxed and profile.allows("unsandboxed_shell"):
                tools.append("bash")
            if ledger_home is not None:
                tools.extend(LEDGER_TOOLS.split(","))
                command.extend(["--ledger-home", str(ledger_home)])
            if ci_diagnostics and profile.allows("ci_diagnostics"):
                tools.append("firestorm_ci_diagnostics")
                command.append("--ci-diagnostics")
            if profile.allows("wake"):
                tools.extend(AGENT_WAKE_TOOLS.split(","))
            if profile.allows("notify"):
                tools.append("firestorm_notify")
            command.extend(["--pi-arg=--tools", "--pi-arg=" + ",".join(tools)])
        else:
            tools = []
        if phase_handoff is not None:
            validate_handoff_tools(phase_handoff, set(tools))
            spec_path = runner_root / "phase-handoff.json"
            _write_private_launch_file(spec_path, phase_handoff.to_json())
            command.extend(["--phase-handoff-file", str(spec_path.absolute())])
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
        if pi_session_id is not None:
            command.extend(["--resume-pi-session-id", pi_session_id])
        if review_report_contract is not None:
            command.extend(["--review-report-contract", review_report_contract])
        if system_prompt is not None:
            prompt_file = runner_root / "system-prompt.txt"
            _write_private_launch_file(prompt_file, system_prompt)
            command.extend(["--system-prompt-file", str(prompt_file.absolute())])
        # The tmux server outlives broker and runner releases. Pass the current
        # service paths and compaction overrides (including "0"); the runner
        # owns the defaults and decides whether its lifecycle is eligible.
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
