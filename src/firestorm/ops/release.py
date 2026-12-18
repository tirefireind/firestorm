"""Activate one staged Firestorm release and recover the previous selection on failure."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import shlex
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from firestorm.ops.online_restart import clean_exited_sessions, http_healthy, protected_processes, verify_survival

LAUNCHERS = {
    "WEB": "firestorm",
    "DISPATCH": "dispatch",
    "RUNNER": "runner",
    "MIGRATE": "migrate",
}
SELECTION = re.compile(r"(?m)^FIRESTORM_(" + "|".join(LAUNCHERS) + r")_BIN=(.*)$")


class ReleaseLockBusy(RuntimeError):
    """Another activator holds the instance release lock."""


def environment_values(content: str, keys: set[str]) -> dict[str, str]:
    values = {}
    for line in content.splitlines():
        key, _, value = line.partition("=")
        if key in keys:
            parsed = shlex.split(value)
            if key in values or len(parsed) != 1:
                raise ValueError(f"expected one value for {key}")
            values[key] = parsed[0]
    return values


def release_selection(content: str) -> Path:
    keys = {f"FIRESTORM_{name}_BIN" for name in LAUNCHERS}
    values = environment_values(content, keys)
    if not keys <= values.keys():
        raise ValueError("missing one or more Firestorm launcher paths")
    paths = [
        (Path(value), LAUNCHERS[key.removeprefix("FIRESTORM_").removesuffix("_BIN")]) for key, value in values.items()
    ]
    if any(not path.is_absolute() or path.name != launcher for path, launcher in paths):
        raise ValueError("launcher paths must name the absolute staged files")
    releases = {path.parent.resolve() for path, _ in paths}
    if len(releases) != 1:
        raise ValueError("the configured launchers must come from one release")
    return releases.pop()


def publish(path: Path, content: str, *, mode: int) -> None:
    """Replace a file on its own filesystem, keeping its old contents visible until the rename."""
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}-", delete=False
    ) as file:
        pending = Path(file.name)
        try:
            os.fchmod(file.fileno(), mode)
            file.write(content)
            file.flush()
            os.fsync(file.fileno())
            os.replace(pending, path)
        finally:
            pending.unlink(missing_ok=True)
    sync_directory(path.parent)


def sync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def preflight(release: Path) -> None:
    environ = {
        key: value
        for key, value in os.environ.items()
        if key
        not in {
            "PYTHONPATH",
            "PYTHONHOME",
            "RUNFILES_DIR",
            "RUNFILES_MANIFEST_FILE",
            "JAVA_RUNFILES",
        }
    }
    for name in LAUNCHERS.values():
        launcher = release / name
        if not launcher.is_file() or launcher.is_symlink() or not (release / f"{name}.runfiles").is_dir():
            raise ValueError(f"incomplete release: {launcher}")
        subprocess.run([str(launcher), "--help"], check=True, stdout=subprocess.DEVNULL, timeout=20, env=environ)


def systemctl(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["systemctl", "--user", *args], text=True, capture_output=True, check=check, timeout=120)


def starts(instance: str, component: str, release: Path, url: str, timeout: float) -> None:
    name = f"firestorm-{component}@{instance}.service"
    systemctl("reset-failed", name, check=False)
    systemctl("--no-block", "start", name)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = systemctl("show", "--property=MainPID", "--property=SubState", "--value", name).stdout.splitlines()
        pid = int(next((part for part in data if part.isdecimal()), "0"))
        if "failed" in data or "auto-restart" in data:
            raise RuntimeError(f"{name} failed starting {release.name}")
        try:
            if pid and Path(f"/proc/{pid}/exe").resolve(strict=True).is_relative_to(release):
                if component == "web":
                    http_healthy(url)
                else:
                    lines = subprocess.check_output(
                        ["journalctl", "--user", f"_PID={pid}", "--no-pager", "-o", "cat", "-n", "50"],
                        text=True,
                        timeout=10,
                    )
                    if not any(marker in lines for marker in ('"ready": "dispatch"', '"sweep"', '"watch"')):
                        raise OSError("dispatcher is still starting")
                print(f"{component} ready on {release.name} (PID {pid})", flush=True)
                return
        except (OSError, subprocess.SubprocessError):
            pass
        time.sleep(1)
    raise RuntimeError(f"{name} did not become ready on {release.name} within {timeout:g}s")


def activate(instance: str, env: Path, release: Path, url: str, timeout: float) -> None:
    content = env.read_text()
    keys = {"FIRESTORM_INSTANCE_ROOT", "FIRESTORM_CONFIG", "FIRESTORM_TMUX_SOCKET"}
    values = environment_values(content, keys)
    root = Path(values["FIRESTORM_INSTANCE_ROOT"])
    socket = Path(values["FIRESTORM_TMUX_SOCKET"])
    config = Path(values["FIRESTORM_CONFIG"])
    if not (root.is_absolute() and socket.is_absolute() and config.is_absolute()):
        raise ValueError("instance paths must be absolute")
    rollback = root / "release-rollback.json"
    mode = env.stat().st_mode & 0o777

    def unit(component: str) -> str:
        return f"firestorm-{component}@{instance}.service"

    def select(next_content: str) -> None:
        current = release_selection(next_content)
        systemctl("stop", *(unit(component) for component in ("dispatch", "web")))
        publish(env, next_content, mode=mode)
        starts(instance, "web", current, url, timeout)
        starts(instance, "dispatch", current, url, timeout)

    with (root / "release.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ReleaseLockBusy(f"another activator holds {lock.name}") from exc
        content = env.read_text()
        if environment_values(content, keys) != values:
            raise ValueError("instance paths changed while acquiring the release lock")
        if rollback.exists():
            old = json.loads(rollback.read_text())
            if old["instance"] != instance or old["env"] != str(env):
                raise ValueError("stored release recovery belongs to a different instance")
            select(old["content"])
            rollback.unlink()
            sync_directory(root)
            content = old["content"]
            print("Recovered the previous release after an interrupted update.", flush=True)
        previous = release_selection(content)
        if previous == release:
            return
        preflight(release)
        next_content = SELECTION.sub(
            lambda match: f"FIRESTORM_{match[1]}_BIN={shlex.quote(str(release / LAUNCHERS[match[1]]))}", content
        )
        owners: dict[int, str] = {}
        before = protected_processes(socket, owners)
        publish(
            rollback,
            json.dumps({"instance": instance, "env": str(env), "content": content}),
            mode=0o600,
        )
        try:
            select(next_content)
            after_owners: dict[int, str] = {}
            after = protected_processes(socket, after_owners)
            verify_survival(
                before,
                after,
                ({}, {}),
                ({}, {}),
                before_owners=owners,
                clean_exits=clean_exited_sessions(root, owners, after_owners),
            )
        except BaseException:
            select(content)
            rollback.unlink()
            sync_directory(root)
            print(f"Restored {previous.name}.", flush=True)
            raise
        rollback.unlink()
        sync_directory(root)
        print(f"Activated {release.name} for {instance}.", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("instance")
    parser.add_argument("release", type=Path)
    parser.add_argument("--url", required=True, help="URL of this instance's web health check")
    parser.add_argument("--env-file", type=Path, help="defaults to ~/.config/firestorm/INSTANCE.env")
    parser.add_argument("--timeout", type=float, default=240, help="seconds to await each service")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.instance) or args.instance.startswith("-") or args.timeout <= 0:
        parser.error("invalid instance name or timeout")
    env = args.env_file or Path.home() / ".config/firestorm" / f"{args.instance}.env"

    def interrupted(_signum, _frame):
        raise InterruptedError("release activation interrupted")

    signal.signal(signal.SIGTERM, interrupted)
    try:
        activate(args.instance, env.expanduser().resolve(), args.release.expanduser().resolve(), args.url, args.timeout)
    except ReleaseLockBusy as exc:
        parser.exit(os.EX_TEMPFAIL, f"{exc}\n")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError, KeyError) as exc:
        parser.exit(1, f"{exc}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
