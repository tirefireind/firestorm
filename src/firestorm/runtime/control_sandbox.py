"""Narrow mount namespaces for Firestorm-owned Pi processes."""

from __future__ import annotations

import os
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ControlSandbox:
    prefix: tuple[str, ...]
    executable: str
    cwd: Path
    env: dict[str, str]


def shared_tool_cache(cache_root: Path, name: str) -> Path:
    directory = cache_root / name
    if cache_root.is_symlink() or directory.is_symlink():
        raise RuntimeError("tool caches must be directories in the instance")
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    return directory.resolve()


def prepare_control_sandbox(
    session_dir: Path,
    executable: str,
    *,
    readable_worktree: Path | None = None,
    writable_worktree: Path | None = None,
    bazel_cache_dir: Path | None = None,
    artifact_dir: Path | None = None,
    extension_path: Path | None = None,
    git_store_readonly: bool = False,
    extra_readable: tuple[Path, ...] = (),
    ledger_home: Path | None = None,
    cache_root: Path | None = None,
) -> ControlSandbox:
    """Expose Pi, its session, and only the worktree access allowed for this role."""
    if git_store_readonly and writable_worktree is None:
        raise ValueError("a read-only Git store applies to a writable worktree")
    if readable_worktree is not None and writable_worktree is not None:
        raise ValueError("a Pi worktree cannot be both read-only and writable")
    if (writable_worktree is None) != (bazel_cache_dir is None):
        raise ValueError("Bazel cache must be explicit for a writable worktree")
    bwrap = shutil.which("bwrap")
    if not bwrap:
        raise RuntimeError("control personas require bubblewrap for filesystem isolation")
    # The host's `pi` may be an agent-wrapper symlink with a broader runtime.
    # Use the pinned system CLI directly for the default, and bind explicit test/custom binaries.
    pi = Path("/usr/bin/pi") if executable == "pi" else Path(shutil.which(executable) or executable)
    pi = pi.resolve()
    if not pi.is_file() or not os.access(pi, os.X_OK):
        raise RuntimeError(f"control Pi executable is unavailable: {pi}")
    if session_dir.is_symlink() or session_dir.parent.is_symlink():
        raise RuntimeError("control session path must not be a symlink")
    session_dir = session_dir.resolve()
    session_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    private_cwd = session_dir.parent / "control-cwd"
    if writable_worktree is None:
        if private_cwd.is_symlink():
            raise RuntimeError("control working directory must not be a symlink")
        private_cwd.mkdir(mode=0o700, exist_ok=True)
    extension_entry = (extension_path or Path(__file__).resolve().parents[3] / "pi/src/index.ts").resolve()
    if extension_entry.name != "index.ts" or extension_entry.parent.name != "src" or not extension_entry.is_file():
        raise RuntimeError("Firestorm Pi extension is unavailable to the control sandbox")
    extension = extension_entry.parent.parent
    home = Path.home()
    config = home / ".pi/agent"
    # Pi's OAuth refresh takes an auth.json.lock directory beside auth.json and
    # writes rotated tokens to auth.json. Share that directory with host Pi so
    # proper-lockfile serializes refreshes, then cover every unrelated entry.
    if config.is_symlink():
        raise RuntimeError("Pi agent directory must not be a symlink")
    allowed_config = {"auth.json", "auth.json.lock", "models.json", "models-store.json"}
    config_masks: list[tuple[Path, bool]] = []
    if config.is_dir():
        neutral = session_dir.parent / "empty-config.json"
        if neutral.is_symlink():
            raise RuntimeError("neutral Pi configuration must not be a symlink")
        neutral.write_text("{}\n")
        neutral.chmod(0o600)
        for entry in config.iterdir():
            if entry.is_symlink():
                raise RuntimeError("Pi agent directory contains a symlink")
            if entry.name not in allowed_config:
                config_masks.append((entry, entry.is_dir()))
    mounts: list[tuple[Path, Path, str]] = [(session_dir, session_dir, "--bind"), (extension, extension, "--ro-bind")]
    if config.is_dir():
        mounts.append((config, config, "--bind"))
        for name in ("models.json", "models-store.json"):
            path = config / name
            if path.is_file():
                mounts.append((path, path, "--ro-bind"))
    if writable_worktree is None:
        mounts.insert(0, (private_cwd, private_cwd, "--bind"))
    if readable_worktree is not None:
        readable_worktree = readable_worktree.resolve()
        if not readable_worktree.is_dir():
            raise RuntimeError("read-only worktree is unavailable")
        mounts.append((readable_worktree, readable_worktree, "--ro-bind"))
    if writable_worktree is None:
        # A reading role's own paths beyond its worktree; a writing role's are checked below,
        # against the worktree and Git store it may write.
        for path in extra_readable:
            if path.is_symlink() or not path.is_absolute() or not path.exists():
                raise RuntimeError(f"extra readable path is unavailable: {path}")
            mounts.append((path.resolve(), path.resolve(), "--ro-bind"))
    cwd = private_cwd
    cache_env: dict[str, str] = {}
    if writable_worktree is not None:
        if writable_worktree.is_symlink():
            raise RuntimeError("worker worktree must not be a symlink")
        writable_worktree = writable_worktree.resolve()
        if not writable_worktree.is_dir():
            raise RuntimeError("worker worktree is unavailable")
        try:
            common = Path(
                subprocess.check_output(
                    ["git", "-C", str(writable_worktree), "rev-parse", "--path-format=absolute", "--git-common-dir"],
                    text=True,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                ).strip()
            ).resolve()
        except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            raise RuntimeError("worker worktree has no usable Git common directory") from exc
        if not common.is_dir():
            raise RuntimeError("worker Git common directory is unavailable")
        mounts.append((writable_worktree, writable_worktree, "--bind"))
        if git_store_readonly:
            # A critic reads history and keeps its own index; it never moves a ref.
            try:
                private = Path(
                    subprocess.check_output(
                        ["git", "-C", str(writable_worktree), "rev-parse", "--absolute-git-dir"],
                        text=True,
                        stderr=subprocess.DEVNULL,
                        timeout=10,
                    ).strip()
                ).resolve()
            except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
                raise RuntimeError("critic worktree has no usable Git directory") from exc
            if common.is_relative_to(writable_worktree) or private == common or not private.is_relative_to(common):
                raise RuntimeError("a read-only Git store needs a linked worktree")
            mounts.append((common, common, "--ro-bind"))
            mounts.append((private, private, "--bind"))
        elif not common.is_relative_to(writable_worktree):
            mounts.append((common, common, "--bind"))
        # A shared Bazel output root can reconnect to a host daemon outside this
        # mount namespace. Keep the server and its action cache activation-local.
        # A resumed worker shares the previous Pi session directory, but owns a
        # new activation. The previous activation's cache may be reclaimed as
        # soon as its runner stops; never mount that cache into the new Pi.
        assert bazel_cache_dir is not None
        bazel_cache = bazel_cache_dir
        if bazel_cache.is_symlink():
            raise RuntimeError("worker Bazel cache must not be a symlink")
        bazel_cache = bazel_cache.resolve()
        if bazel_cache.is_relative_to(writable_worktree) or bazel_cache.is_relative_to(common):
            raise RuntimeError("worker Bazel cache must be outside the worktree and Git store")
        bazel_cache.mkdir(parents=True, mode=0o700, exist_ok=True)
        mounts.append((bazel_cache, home / ".cache/bazel", "--bind"))
        if cache_root is not None:
            for name, target, variable in (
                ("dotslash", home / ".cache/dotslash", "DOTSLASH_CACHE"),
                ("cohesion", home / ".cache/contact-light/cohesion", "COHESION_CACHE_DIR"),
            ):
                shared = shared_tool_cache(cache_root, name)
                if shared.is_relative_to(writable_worktree) or shared.is_relative_to(common):
                    raise RuntimeError("shared tool caches must be outside the worktree and Git store")
                mounts.append((shared, target, "--bind"))
                cache_env[variable] = str(target)
        for path in (
            home / ".local",
            home / ".gitconfig",
            home / ".config/git",
            common.parent.parent / "docs",
            common.parent.parent / "scratch",
        ):
            if path.exists() and not path.is_symlink():
                mounts.append((path, path, "--ro-bind"))
        for path in extra_readable:
            if path.is_symlink() or not path.is_absolute() or not path.exists():
                raise RuntimeError(f"extra readable path is unavailable: {path}")
            path = path.resolve()
            if path.is_relative_to(writable_worktree) or path.is_relative_to(common):
                raise RuntimeError("extra readable path overlaps the worktree or Git store")
            mounts.append((path, path, "--ro-bind"))
        if artifact_dir is None or artifact_dir.is_symlink():
            raise RuntimeError("worker activation artifact directory is unavailable")
        artifact_dir = artifact_dir.resolve()
        if artifact_dir.is_relative_to(writable_worktree) or artifact_dir.is_relative_to(common):
            raise RuntimeError("worker artifacts must be outside the worktree and Git store")
        artifact_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        mounts.append((artifact_dir, artifact_dir, "--bind"))
        cwd = writable_worktree
    # Tattle beside Firestorm's extension, read-only, for every role: the extension's Pi entry imports
    # it whether or not the role works ledgers, so a Pi without it fails before it starts.
    tattle = extension_entry.parents[3] / "tattle" / "pi"
    if not (tattle / "src" / "extension.ts").is_file():
        raise RuntimeError("tattle is unavailable beside the Firestorm extension")
    mounts.append((tattle.resolve(), tattle.resolve(), "--ro-bind"))
    if ledger_home is not None:
        # The job's tattle ledgers, writable. The home belongs to the job: no activation's ending removes it.
        if ledger_home.is_symlink() or not ledger_home.is_absolute() or not ledger_home.is_dir():
            raise RuntimeError(f"ledger home is unavailable: {ledger_home}")
        mounts.append((ledger_home.resolve(), ledger_home.resolve(), "--bind"))
    if not pi.is_relative_to("/usr"):
        mounts.append((pi, pi, "--ro-bind"))
    resolver = Path("/etc/resolv.conf").resolve()
    if resolver.is_relative_to("/run") and resolver.is_file():
        mounts.append((resolver.parent, resolver.parent, "--ro-bind"))
    parents = {parent for _src, target, _kind in mounts for parent in target.parents if parent != Path("/")}
    parents.add(config)
    cache = home / ".cache"
    parents.add(cache)
    args = [
        bwrap,
        "--die-with-parent",
        "--new-session",
        "--unshare-pid",
        "--unshare-ipc",
        "--ro-bind",
        "/usr",
        "/usr",
        "--symlink",
        "usr/bin",
        "/bin",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib",
        "/lib64",
        "--ro-bind",
        "/etc",
        "/etc",
        "--dev-bind",
        "/dev",
        "/dev",
        "--proc",
        "/proc",
        "--tmpfs",
        "/tmp",
    ]
    covered = {
        Path("/usr"),
        Path("/etc"),
        Path("/dev"),
        Path("/proc"),
        Path("/tmp"),
        Path("/bin"),
        Path("/lib"),
        Path("/lib64"),
    }
    populated = covered - {Path("/tmp")}
    for parent in sorted(parents, key=lambda path: (len(path.parts), str(path))):
        if parent not in covered and not any(parent.is_relative_to(root) for root in populated):
            args.extend(("--dir", str(parent)))
    for source, target, kind in mounts:
        args.extend((kind, str(source), str(target)))
    for entry, directory in config_masks:
        if directory:
            args.extend(("--tmpfs", str(entry)))
        else:
            args.extend(("--ro-bind", str(neutral), str(entry)))
    args.extend(("--setenv", "HOME", str(home), "--chdir", str(cwd), "--"))
    # An agent that builds finds Firestorm's guard as its bazel first, whatever process runs bazel.
    path = (
        f"{extension / 'bin'}:{writable_worktree / 'bin'}:{home}/.local/bin:/usr/bin:/bin"
        if writable_worktree is not None
        else "/usr/bin:/bin"
    )
    env = {"PATH": path, "HOME": str(home), "LANG": os.environ.get("LANG", "C.UTF-8"), **cache_env}
    if artifact_dir is not None:
        env["CL_SHOT_ARTIFACT_ROOT"] = str(artifact_dir)
    if ledger_home is not None:
        env["TATTLE_HOME"] = str(ledger_home.resolve())
    return ControlSandbox(tuple(args), str(pi), cwd, env)


def prepare_critic_sandbox(
    session_dir: Path,
    executable: str,
    *,
    worktree: Path,
    bazel_cache_dir: Path,
    artifact_dir: Path,
    readable_paths: tuple[Path, ...] = (),
    extension_path: Path | None = None,
    cache_root: Path | None = None,
) -> ControlSandbox:
    """Let a reviewing Pi build and test one checkout without moving any Git ref."""
    return prepare_control_sandbox(
        session_dir,
        executable,
        writable_worktree=worktree,
        bazel_cache_dir=bazel_cache_dir,
        artifact_dir=artifact_dir,
        extension_path=extension_path,
        git_store_readonly=True,
        extra_readable=readable_paths,
        cache_root=cache_root,
    )


def prepare_mender_sandbox(
    session_dir: Path,
    executable: str,
    *,
    worktree: Path,
    bazel_cache_dir: Path,
    artifact_dir: Path,
    readable_paths: tuple[Path, ...] = (),
    extension_path: Path | None = None,
    ledger_home: Path | None = None,
    cache_root: Path | None = None,
) -> ControlSandbox:
    """Let a repairing Pi commit in one checkout of its watch's own clone. The clone is
    writable, as a worker's is: a commit and a branch are objects and refs in it."""
    return prepare_control_sandbox(
        session_dir,
        executable,
        writable_worktree=worktree,
        bazel_cache_dir=bazel_cache_dir,
        artifact_dir=artifact_dir,
        extension_path=extension_path,
        extra_readable=readable_paths,
        ledger_home=ledger_home,
        cache_root=cache_root,
    )


def prepare_supervisor_sandbox(
    session_dir: Path,
    executable: str,
    *,
    worktree: Path,
    readable_paths: tuple[Path, ...] = (),
    extension_path: Path | None = None,
    ledger_home: Path | None = None,
) -> ControlSandbox:
    """Let a supervisor's head read one checkout and its readable paths, and write nothing
    but its own session and its job's ledgers: it implements nothing, so it needs no build
    cache and no Git store."""
    return prepare_control_sandbox(
        session_dir,
        executable,
        readable_worktree=worktree,
        extension_path=extension_path,
        extra_readable=readable_paths,
        ledger_home=ledger_home,
    )


def forge_environment(forge: dict[str, str]) -> dict[str, str]:
    """What a source's agent is given of a forge account, as its process environment.

    `token`, `host` and `repo` make `fj` work unconfigured. With `user`, `name` and
    `email` as well, Git commits as that author and pushes to that host over HTTPS as
    that account, whatever the mounted Git configuration says: the credential helper
    reads the token from the environment, so it is in no file and on no command line.
    """
    if (
        set(forge) - {"token", "host", "repo", "user", "name", "email"}
        or not all(isinstance(value, str) and value and "\n" not in value for value in forge.values())
        or bool(forge) != ({"token", "host", "repo"} <= set(forge))
        or len({"user", "name", "email"} & set(forge)) not in (0, 3)
    ):
        raise ValueError("invalid forge credential file")
    env = {f"FORGEJO_{key.upper()}": forge[key] for key in ("token", "host", "repo", "user") if key in forge}
    if "user" in forge:
        env.update(
            {
                "GIT_AUTHOR_NAME": forge["name"],
                "GIT_AUTHOR_EMAIL": forge["email"],
                "GIT_COMMITTER_NAME": forge["name"],
                "GIT_COMMITTER_EMAIL": forge["email"],
                "GIT_TERMINAL_PROMPT": "0",
                "GIT_CONFIG_COUNT": "2",
                # An empty helper first clears any the mounted configuration set for this host.
                "GIT_CONFIG_KEY_0": f"credential.{forge['host'].rstrip('/')}.helper",
                "GIT_CONFIG_VALUE_0": "",
                "GIT_CONFIG_KEY_1": f"credential.{forge['host'].rstrip('/')}.helper",
                "GIT_CONFIG_VALUE_1": (
                    '!f() { test "$1" = get && printf "username=%s\\npassword=%s\\n" '
                    '"$FORGEJO_USER" "$FORGEJO_TOKEN"; }; f'
                ),
            }
        )
    return env
