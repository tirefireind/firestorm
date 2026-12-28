"""Narrow mount namespaces for Firestorm-owned Pi processes."""

from __future__ import annotations

import json
import logging
import os
import shutil
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from firestorm.runtime.paths import CANONICAL_WORKSPACE, ROOM_CONTEXT_FILE, control_cwd, session_files

if TYPE_CHECKING:
    from firestorm.plugins.agent import CapabilityProfile

_LOG = logging.getLogger(__name__)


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


def project_scratch_path(project_root: Path) -> Path | None:
    """Return only the checkout's own .tmp directory, never a symlink to another host path."""
    scratch = project_root / ".tmp"
    if scratch.is_absolute() and not scratch.is_symlink() and scratch.is_dir() and scratch.resolve() == scratch:
        return scratch
    return None


def _extra_readable_source(path: Path) -> Path | None:
    """Resolve an optional mount, tolerating disappearance but not invalid paths."""
    if not path.is_absolute():
        raise RuntimeError(f"extra readable path is unavailable: {path}")
    try:
        if stat.S_ISLNK(path.lstat().st_mode):
            raise RuntimeError(f"extra readable path is unavailable: {path}")
        return path.resolve(strict=True)
    except FileNotFoundError:
        _LOG.warning("Skipping missing extra readable path: %s", path)
        return None


def _compaction_reserves(settings: Path) -> dict:
    """Import only Pi's per-model numeric reserves, never packages or executable settings."""
    try:
        document = json.loads(settings.read_text())
    except (OSError, ValueError):
        return {}
    compaction = document.get("compaction") if isinstance(document, dict) else None
    overrides = compaction.get("modelOverrides") if isinstance(compaction, dict) else None
    if not isinstance(overrides, dict):
        return {}
    reserves = {}
    for model, options in overrides.items():
        value = options.get("reserveTokens") if isinstance(options, dict) else None
        if "/" in model and type(value) is int and 0 <= value < 2**53:
            reserves[model] = {"reserveTokens": value}
    return {"compaction": {"modelOverrides": reserves}} if reserves else {}


def _git_directory(worktree: Path, arg: str) -> Path:
    try:
        path = Path(
            subprocess.check_output(
                ["git", "-C", str(worktree), "rev-parse", "--path-format=absolute", arg],
                text=True,
                stderr=subprocess.DEVNULL,
                timeout=10,
            ).strip()
        )
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
        raise RuntimeError(f"worktree has no usable Git directory ({arg})") from exc
    if not path.is_absolute() or not path.is_dir():
        raise RuntimeError("worktree Git directory is unavailable")
    return path.resolve()


def _linked_worktree_head(worktree: Path) -> Path | None:
    """Find a registered linked worktree's HEAD without following Git metadata symlinks."""
    gitfile = worktree / ".git"
    try:
        if not stat.S_ISREG(gitfile.lstat().st_mode):
            return None
        marker, _, pointer = gitfile.read_bytes().rstrip(b"\r\n").partition(b": ")
        if marker != b"gitdir" or not pointer:
            return None
        private = worktree / os.fsdecode(pointer)
        if any(path.is_symlink() for path in (private, *private.parents)):
            return None
        private = private.resolve(strict=True)
        if private.parent.name != "worktrees":
            return None
        backlink = private / "gitdir"
        if not stat.S_ISREG(backlink.lstat().st_mode):
            return None
        if Path(os.path.abspath(private / os.fsdecode(backlink.read_bytes().rstrip(b"\r\n")))) != gitfile:
            return None
        head = private / "HEAD"
        return head if stat.S_ISREG(head.lstat().st_mode) else None
    except (OSError, ValueError):
        return None


def _overlap(path: Path, other: Path) -> bool:
    return path.is_relative_to(other) or other.is_relative_to(path)


PHASE_HANDOFF_EXTENSION = (Path(__file__).resolve().parents[3] / "pi/src/phase-handoff.ts").resolve()


def prepare_control_sandbox(
    session_dir: Path,
    executable: str,
    *,
    readable_worktree: Path | None = None,
    checkout_pin: Path | None = None,
    writable_worktree: Path | None = None,
    bazel_cache_dir: Path | None = None,
    artifact_dir: Path | None = None,
    extension_path: Path | None = None,
    git_store_readonly: bool = False,
    turn_fence: bool = False,
    local_only: bool = False,
    extra_readable: tuple[Path, ...] = (),
    ledger_home: Path | None = None,
    cache_root: Path | None = None,
    isolated_worktree: bool = False,
    canonical_workspace: bool = False,
    readonly_workspace: bool = False,
    activation_cache_dir: Path | None = None,
    credentials_dir: Path | None = None,
) -> ControlSandbox:
    """Expose Pi, its session, and only the requested worktree access."""
    if canonical_workspace and (readable_worktree is None or writable_worktree or isolated_worktree or ledger_home):
        raise ValueError("a canonical workspace requires a sandboxed read-only source worktree")
    if checkout_pin is not None and (readable_worktree is None or canonical_workspace or isolated_worktree):
        raise ValueError("a checkout pin requires a host read-only worktree")
    if readonly_workspace and (writable_worktree is None or canonical_workspace or isolated_worktree):
        raise ValueError("a same-path read-only workspace requires a source worktree")
    if activation_cache_dir is not None and not (canonical_workspace or readonly_workspace):
        raise ValueError("activation cache override requires a read-only workspace")
    if isolated_worktree and (
        extra_readable or git_store_readonly or ledger_home or cache_root or bazel_cache_dir or artifact_dir
    ):
        raise ValueError("an isolated worktree cannot borrow paths or Git storage from the host")
    if git_store_readonly and writable_worktree is None:
        raise ValueError("a read-only Git store applies to a writable worktree")
    if readable_worktree is not None and writable_worktree is not None:
        raise ValueError("a Pi worktree cannot be both read-only and writable")
    if not isolated_worktree and bool(writable_worktree or canonical_workspace) != (bazel_cache_dir is not None):
        raise ValueError("Bazel cache must be explicit for a buildable worktree")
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
    private_cwd = control_cwd(session_dir)
    if writable_worktree is None and not isolated_worktree and not canonical_workspace:
        if private_cwd.is_symlink():
            raise RuntimeError("control working directory must not be a symlink")
        private_cwd.mkdir(mode=0o700, exist_ok=True)
    entry_name = "tank-files.ts" if isolated_worktree else "index.ts"
    extension_entry = (extension_path or Path(__file__).resolve().parents[3] / "pi/src" / entry_name).resolve()
    if extension_entry.name != entry_name or extension_entry.parent.name != "src" or not extension_entry.is_file():
        raise RuntimeError("Firestorm Pi extension is unavailable to the control sandbox")
    extension = extension_entry.parent.parent
    home = Path.home()
    config = home / ".pi/agent"  # Pi's default location inside the sandbox.
    host_config = config if isolated_worktree or credentials_dir is None else credentials_dir
    # Pi's OAuth refresh takes an auth.json.lock directory beside auth.json and
    # writes rotated tokens to auth.json. Share that directory with host Pi so
    # proper-lockfile serializes refreshes, then cover every unrelated entry.
    if host_config.is_symlink():
        raise RuntimeError("Pi agent directory must not be a symlink")
    allowed_config = {"auth.json", "auth.json.lock", "models.json", "models-store.json"}
    config_masks: list[tuple[Path, bool]] = []
    if not isolated_worktree:
        # The sandbox must see future auth-file creation as well as replacement.
        # Never start Pi with a private empty config in place of the shared bind.
        try:
            host_config.mkdir(parents=True, exist_ok=True, mode=0o700)
        except OSError as exc:
            raise RuntimeError("cannot establish the shared Pi agent directory") from exc
        neutral = session_dir.parent / "empty-config.json"
        if neutral.is_symlink():
            raise RuntimeError("neutral Pi configuration must not be a symlink")
        neutral.write_text("{}\n")
        neutral.chmod(0o600)
        for entry in host_config.iterdir():
            if entry.is_symlink():
                raise RuntimeError("Pi agent directory contains a symlink")
            if entry.name not in allowed_config:
                config_masks.append((config / entry.name, entry.is_dir()))
    mounts: list[tuple[Path, Path, str]] = [(session_dir, session_dir, "--bind")]
    # The transcript's kept files (attachments it names by path), read-only to every policy: the runner writes them.
    kept = session_files(session_dir)
    if kept.is_symlink():
        raise RuntimeError("session files must not be a symlink")
    kept.mkdir(mode=0o700, exist_ok=True)
    mounts.append((kept, kept, "--ro-bind"))
    tank_config = Path("/tmp/firestorm-fish-config")
    settings = host_config / "settings.json"
    if settings.is_symlink():
        raise RuntimeError("Pi settings must not be a symlink")
    if settings.is_file() and (reserves := _compaction_reserves(settings)):
        snapshot = session_dir.parent / "compaction-settings.json"
        if snapshot.is_symlink():
            raise RuntimeError("compaction settings must not be a symlink")
        snapshot.write_text(json.dumps(reserves))
        snapshot.chmod(0o600)
        config_masks = [(entry, directory) for entry, directory in config_masks if entry.name != settings.name]
        destination = (tank_config if isolated_worktree else config) / "settings.json"
    else:
        snapshot = None
    if isolated_worktree:
        mounts.append((extension_entry, extension_entry, "--ro-bind"))
        # Pi locks the auth file even to read a valid credential. Keep the parent
        # in this runner's private /tmp, and bind only the trusted files read-only.
        for name in ("auth.json", "models.json", "models-store.json"):
            source = config / name
            if source.is_symlink():
                raise RuntimeError("tank provider configuration must not be a symlink")
            if source.is_file():
                mounts.append((source, tank_config / name, "--ro-bind"))
    else:
        mounts.append((extension, extension, "--ro-bind"))
        mounts.append((host_config, config, "--bind"))
        for name in ("models.json", "models-store.json"):
            path = host_config / name
            if path.is_file():
                mounts.append((path, config / name, "--ro-bind"))
        if writable_worktree is None and not canonical_workspace:
            mounts.insert(0, (private_cwd, private_cwd, "--bind"))
    if turn_fence:
        if not PHASE_HANDOFF_EXTENSION.is_file():
            raise RuntimeError("Pi's phase handoff extension is unavailable")
        mounts.append((PHASE_HANDOFF_EXTENSION, PHASE_HANDOFF_EXTENSION, "--ro-bind"))
    if snapshot is not None:
        mounts.append((snapshot, destination, "--ro-bind"))
    linked_head = None
    if readable_worktree is not None:
        if isolated_worktree and readable_worktree.is_symlink():
            raise RuntimeError("isolated worktree must not be a symlink")
        readable_worktree = readable_worktree.resolve()
        if not readable_worktree.is_dir():
            raise RuntimeError("read-only worktree is unavailable")
        if not canonical_workspace:
            mounts.append((readable_worktree, readable_worktree, "--ro-bind"))
            if not isolated_worktree:
                linked_head = _linked_worktree_head(readable_worktree)
        if checkout_pin is not None:
            # A mutable checkout uses the receipt, never a bind of Git's HEAD
            # inode. Still find the store to keep it out of all other mounts.
            if linked_head is None:
                raise ValueError("a checkout pin requires a registered linked worktree")
            receipt = _extra_readable_source(checkout_pin)
            if receipt is None or not receipt.is_file() or _overlap(receipt, readable_worktree):
                raise ValueError("checkout pin must be a regular file outside its worktree")
            mounts.append((receipt, receipt, "--ro-bind"))
    if writable_worktree is None and not canonical_workspace:
        # A reading role's own paths beyond its worktree; a writing role's are checked below,
        # against the worktree and Git store it may write.
        for extra in extra_readable:
            if (path := _extra_readable_source(extra)) is not None:
                mounts.append((path, path, "--ro-bind"))
    cwd = readable_worktree if isolated_worktree and readable_worktree is not None else private_cwd
    cache_env: dict[str, str] = {}
    runtime_dir = None
    if writable_worktree is not None:
        if writable_worktree.is_symlink():
            raise RuntimeError("worker worktree must not be a symlink")
        writable_worktree = writable_worktree.resolve()
        if not writable_worktree.is_dir():
            raise RuntimeError("worker worktree is unavailable")
        if isolated_worktree:
            # Never consult the tank's writable .git to decide which host paths to mount.
            mounts.append((writable_worktree, writable_worktree, "--bind"))
            cwd = writable_worktree
    build_worktree = readable_worktree if canonical_workspace else writable_worktree
    if build_worktree is not None and not isolated_worktree:
        common = _git_directory(build_worktree, "--git-common-dir")
        if local_only:
            assert bazel_cache_dir is not None
            expected = bazel_cache_dir.parent / "repo.git"
            if expected.is_symlink() or common != expected.resolve():
                raise RuntimeError("a local-only fork must use its independent Git store")
        cwd = CANONICAL_WORKSPACE if canonical_workspace else build_worktree
        mounts.append((build_worktree, cwd, "--ro-bind" if canonical_workspace or readonly_workspace else "--bind"))
        if readonly_workspace:
            private = _git_directory(build_worktree, "--absolute-git-dir")
            for git_dir in dict.fromkeys((common, private)):
                if build_worktree.is_relative_to(git_dir):
                    raise ValueError("read-only workspace cannot be inside its Git storage")
                mounts.append((git_dir, git_dir, "--ro-bind"))
        elif git_store_readonly or canonical_workspace:
            private = _git_directory(build_worktree, "--absolute-git-dir")
            if _overlap(common, build_worktree) or private == common or not private.is_relative_to(common):
                raise RuntimeError("a read-only Git store needs a linked worktree")
            if canonical_workspace:
                gitfile = build_worktree / ".git"
                # Relative or aliased Git paths would no longer resolve after relocation.
                if gitfile.is_symlink() or gitfile.read_bytes().rstrip(b"\r\n") != b"gitdir: " + os.fsencode(private):
                    raise ValueError("canonical workspace requires a stable absolute Git worktree pointer")
            # The gitfile resolves the private directory at its original path. Git discovers
            # the working tree from cwd, not from the private directory's gitdir backlink.
            mounts.append((common, common, "--ro-bind"))
            mounts.append((private, private, "--ro-bind" if canonical_workspace else "--bind"))
        elif not common.is_relative_to(build_worktree):
            mounts.append((common, common, "--bind"))
        # A shared Bazel output root can reconnect to a host daemon outside this
        # mount namespace. Keep the server and its action cache activation-local.
        # A resumed worker shares the previous Pi session directory, but owns a
        # new activation. The previous activation's cache may be reclaimed as
        # soon as its runner stops; never mount that cache into the new Pi.
        assert bazel_cache_dir is not None
        bazel_cache = activation_cache_dir or bazel_cache_dir
        if bazel_cache.is_symlink():
            raise RuntimeError("worker Bazel cache must not be a symlink")
        bazel_cache = bazel_cache.resolve()
        if bazel_cache.is_relative_to(build_worktree) or bazel_cache.is_relative_to(common):
            raise RuntimeError("worker Bazel cache must be outside the worktree and Git store")
        bazel_cache.mkdir(parents=True, mode=0o700, exist_ok=True)
        mounts.append((bazel_cache, home / ".cache/bazel", "--bind"))
        if cache_root is not None:
            for name, target, variable in (("dotslash", home / ".cache/dotslash", "DOTSLASH_CACHE"),):
                shared = shared_tool_cache(cache_root, name)
                if shared.is_relative_to(build_worktree) or shared.is_relative_to(common):
                    raise RuntimeError("shared tool caches must be outside the worktree and Git store")
                mounts.append((shared, target, "--bind"))
                cache_env[variable] = str(target)
        for path in (
            home / ".local",
            *((home / ".gitconfig", home / ".config/git") if not local_only and not canonical_workspace else ()),
            *((common.parent.parent / "docs", common.parent.parent / "scratch") if not local_only and not canonical_workspace else ()),
        ):
            if path.exists() and not path.is_symlink():
                mounts.append((path, path, "--ro-bind"))
        for extra in extra_readable:
            if (path := _extra_readable_source(extra)) is None:
                continue
            if path.is_relative_to(build_worktree) or path.is_relative_to(common):
                raise RuntimeError("extra readable path overlaps the worktree or Git store")
            mounts.append((path, path, "--ro-bind"))
        if artifact_dir is None or artifact_dir.is_symlink():
            raise RuntimeError("worker activation artifact directory is unavailable")
        artifact_dir = artifact_dir.resolve()
        if artifact_dir.is_relative_to(build_worktree) or artifact_dir.is_relative_to(common):
            raise RuntimeError("worker artifacts must be outside the worktree and Git store")
        artifact_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        mounts.append((artifact_dir, artifact_dir, "--bind"))
        # libdrm follows sysfs links from DRM classes and device numbers to PCI devices.
        for name in ("/sys/class/drm", "/sys/dev/char", "/sys/devices", "/sys/bus/pci"):
            path = Path(name)
            if path.exists():
                mounts.append((path, path, "--ro-bind"))
        runtime_dir = "/tmp/xdg-runtime"
    # Tattle beside Firestorm's extension, read-only, for every role: the extension's Pi entry imports
    # it whether or not the role works ledgers, so a Pi without it fails before it starts.
    if not isolated_worktree:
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
        *(["--dev", "/dev"] if isolated_worktree else ["--dev-bind", "/dev", "/dev"]),
        "--proc",
        "/proc",
        "--tmpfs",
        "/tmp",
        *(["--perms", "0700", "--dir", runtime_dir] if runtime_dir else []),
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
    if readonly_workspace:
        assert build_worktree is not None
        protected = (build_worktree, common, private)
        if any(
            kind == "--bind" and any(_overlap(source, path) or _overlap(target, path) for path in protected)
            for source, target, kind in mounts
        ) or any(_overlap(path, Path("/dev")) for path in protected):
            raise ValueError("read-only workspace or Git storage overlaps a writable sandbox mount")
    if canonical_workspace:
        assert readable_worktree is not None
        # Reject aliases of the workspace and overlapping writable mounts of Git storage.
        for source, target, kind in mounts:
            if (source, target, kind) == (readable_worktree, cwd, "--ro-bind"):
                continue
            if (
                _overlap(source, readable_worktree)
                or _overlap(target, readable_worktree)
                or _overlap(target, cwd)
                or (kind == "--bind" and (_overlap(source, common) or _overlap(target, common)))
            ):
                raise ValueError("canonical workspace overlaps another sandbox mount")
        if any(_overlap(readable_worktree, path) or _overlap(common, path) for path in populated):
            raise ValueError("canonical workspace or Git store overlaps a system mount")
    if linked_head is not None:
        # Do not let another mount expose the Git store. For fixed checkouts
        # only, HEAD may enter at <common>/worktrees/<slot>/HEAD below.
        store = linked_head.parents[2]
        if any(_overlap(store, path) for path in populated) or any(
            _overlap(store, source) or _overlap(store, target) for source, target, _kind in mounts
        ):
            raise ValueError("linked worktree Git storage overlaps another sandbox mount")
        if checkout_pin is None:
            mounts.append((linked_head, linked_head, "--ro-bind"))
    parents = {parent for _src, target, _kind in mounts for parent in target.parents if parent != Path("/")}
    parents.update((tank_config if isolated_worktree else config, home / ".cache"))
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
        f"{extension / 'bin'}:{cwd / 'bin'}:{home}/.local/bin:/usr/bin:/bin"
        if build_worktree is not None and not isolated_worktree
        else "/usr/bin:/bin"
    )
    env = {
        "PATH": path,
        "HOME": str(home),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "PI_CODING_AGENT_DIR": str(config),
        **cache_env,
    }
    if runtime_dir:
        env["XDG_RUNTIME_DIR"] = runtime_dir
    if isolated_worktree:
        env.update(PI_CODING_AGENT_DIR=str(tank_config), FIRESTORM_TANK_CONTEXT=str(session_dir / ROOM_CONTEXT_FILE))
    if local_only or canonical_workspace:
        env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null", GIT_TERMINAL_PROMPT="0")
    if canonical_workspace or readonly_workspace:
        env["GIT_OPTIONAL_LOCKS"] = "0"
    if artifact_dir is not None:
        env["CL_SHOT_ARTIFACT_ROOT"] = str(artifact_dir)
    if ledger_home is not None:
        env["TATTLE_HOME"] = str(ledger_home.resolve())
    return ControlSandbox(tuple(args), str(pi), cwd, env)


def prepare_session_sandbox(
    profile: CapabilityProfile,
    session_dir: Path,
    executable: str,
    *,
    worktree: Path,
    checkout_pin: Path | None = None,
    bazel_cache_dir: Path | None = None,
    artifact_dir: Path | None = None,
    readable_paths: tuple[Path, ...] = (),
    turn_fence: bool = False,
    extension_path: Path | None = None,
    ledger_home: Path | None = None,
    cache_root: Path | None = None,
    local_only: bool = False,
    canonical_workspace: bool = False,
    readonly_workspace: bool = False,
    activation_cache_dir: Path | None = None,
    credentials_dir: Path | None = None,
) -> ControlSandbox:
    """Translate installed filesystem policy into the mounts for this session."""
    filesystem = profile.filesystem
    if checkout_pin is not None and filesystem != "host_read_only":
        raise ValueError("a checkout pin requires a host read-only filesystem")
    if readonly_workspace and (canonical_workspace or filesystem not in {"source_read_only", "source_writable"}):
        raise ValueError("a same-path read-only workspace requires a source worktree")
    # Keep legacy mount requests unchanged when optional bindings are absent.
    turn_mount = {"turn_fence": True} if turn_fence else {}
    host_mount = turn_mount | ({"credentials_dir": credentials_dir} if credentials_dir is not None else {})
    if canonical_workspace:
        if filesystem != "source_read_only":
            raise ValueError("a canonical workspace requires a sandboxed read-only source worktree")
        return prepare_control_sandbox(
            session_dir,
            executable,
            readable_worktree=worktree,
            bazel_cache_dir=bazel_cache_dir,
            artifact_dir=artifact_dir,
            extension_path=extension_path,
            extra_readable=readable_paths,
            cache_root=cache_root,
            local_only=local_only,
            canonical_workspace=True,
            activation_cache_dir=activation_cache_dir,
            **host_mount,
        )
    if filesystem in {"room_read_only", "room_writable"}:
        return prepare_control_sandbox(
            session_dir,
            executable,
            readable_worktree=worktree if filesystem == "room_read_only" else None,
            writable_worktree=worktree if filesystem == "room_writable" else None,
            extension_path=extension_path,
            isolated_worktree=True,
            **turn_mount,
        )
    if filesystem == "host_read_only":
        return prepare_control_sandbox(
            session_dir,
            executable,
            readable_worktree=worktree,
            extension_path=extension_path,
            extra_readable=readable_paths,
            ledger_home=ledger_home,
            **({"checkout_pin": checkout_pin} if checkout_pin is not None else {}),
            **host_mount,
        )
    if filesystem in {"source_read_only", "source_writable"}:
        # Both can build and test in the checkout. Only the writable policy can move Git refs.
        return prepare_control_sandbox(
            session_dir,
            executable,
            writable_worktree=worktree,
            bazel_cache_dir=bazel_cache_dir,
            artifact_dir=artifact_dir,
            extension_path=extension_path,
            git_store_readonly=filesystem == "source_read_only",
            local_only=local_only,
            extra_readable=readable_paths,
            ledger_home=ledger_home if filesystem == "source_writable" else None,
            cache_root=cache_root,
            **({"readonly_workspace": True} if readonly_workspace else {}),
            **({"activation_cache_dir": activation_cache_dir} if activation_cache_dir is not None else {}),
            **host_mount,
        )
    raise ValueError(f"unknown sandbox filesystem policy: {filesystem}")


def _forge_ssh_origin(worktree: Path, host: str, repo: str) -> str | None:
    """Recognize only an SSH origin for this credential's Forgejo repository."""
    result = subprocess.run(
        ["git", "config", "--local", "--get", "remote.origin.url"],
        cwd=worktree,
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    origin = result.stdout.strip()
    if result.returncode or not origin or "\n" in origin:
        return None
    https = urlsplit(host)
    if https.scheme != "https" or not https.hostname:
        return None
    if origin.startswith("ssh://"):
        ssh = urlsplit(origin)
        hostname, path = ssh.hostname, ssh.path.lstrip("/")
    elif ":" in origin and "://" not in origin:
        authority, path = origin.split(":", 1)
        hostname = authority.rsplit("@", 1)[-1].lower()
    else:
        return None
    if hostname == https.hostname and path in {repo, f"{repo}.git"}:
        return origin
    return None


def forge_environment(forge: dict[str, str], *, worktree: Path | None = None) -> dict[str, str]:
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
        if worktree is not None and (origin := _forge_ssh_origin(worktree, forge["host"], forge["repo"])):
            # Use the provisioned HTTPS identity, not the host's SSH keys or system SSH config.
            # The override is activation-local; the shared clone keeps its SSH origin for the dispatcher.
            url = f"{forge['host'].rstrip('/')}/{forge['repo']}.git"
            env.update(GIT_CONFIG_COUNT="3", GIT_CONFIG_KEY_2=f"url.{url}.insteadOf", GIT_CONFIG_VALUE_2=origin)
    return env
