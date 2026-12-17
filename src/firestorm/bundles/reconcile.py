"""Reconcile project Stormfiles from each registered project's trusted branch (`trunk`).

Each registered project can configure `stormfile_path` as a file or directory
(an empty string means zero storms). Firestorm maintains bare mirrors under
`<instance>/mirrors` keyed by clone identity and fetches `trusted_ref` from the project's
current origin. When `trunk` advances and the Stormfile changes, Firestorm evaluates it
hermetically with `storm.current_repo()` bound to the project, installs the content-addressed
bundle, and retires any standing watches removed from `trunk`.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
import os
import re
import signal
import subprocess
import tempfile
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from firestorm import storms
from firestorm.bundles.manifest import BundleError, build_stormfile, deactivate, digest, install, op_read
from firestorm.bundles.stormfile import WEBHOOK_SOURCE_KIND, is_stormfile_name
from firestorm.directions import DirectionProject, DirectionSource
from firestorm.watch.commands import _project_repo_spec
from firestorm.watch.timer import TimerSource

_LOG = logging.getLogger(__name__)


def _git(root: Path, *args: str, timeout: int = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", "-C", str(root), *args],
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def project_clone_id(project: Mapping[str, Any]) -> str:
    """Identify the configured origin without persisting the clone URL in reconcile state."""
    return digest(project.get("clone") or "")


def _mirror_git(*args: str, timeout: int = 60) -> int:
    # Git can spawn an SSH/HTTP helper; a deadline must stop the transport too.
    command = ["git", *args]
    with subprocess.Popen(
        command, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ) as process:
        try:
            return process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass  # The process group exited at the deadline.
            raise


def _sync_mirror(instance_root: Path, project: dict[str, Any]) -> tuple[Path, str] | None:
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", project["name"]).strip("_") or "project"
    identity = project_clone_id(project).removeprefix("sha256:")
    return _fetch_mirror(instance_root / "mirrors" / f"{slug}-{identity}.git", project)


def _fetch_mirror(mirror: Path, project: dict[str, Any]) -> tuple[Path, str] | None:
    """Fetch and pin exactly the current project's trusted ref, never a previous origin's ref."""
    clone_url = project.get("clone")
    trusted_ref = project["trusted_ref"]
    if not clone_url:
        return None
    mirror.parent.mkdir(parents=True, exist_ok=True)
    if not mirror.is_dir():
        clone = ("clone", "--bare", "--quiet")
        # Fall back without partial clone if the remote does not support it.
        if _mirror_git(*clone, "--filter=blob:none", "--", clone_url, str(mirror)) and _mirror_git(
            *clone, "--", clone_url, str(mirror)
        ):
            return None
    origin = _git(mirror, "config", "--get", "remote.origin.url")
    if origin.returncode != 0 or origin.stdout.strip() != clone_url:
        return None
    ref = f"refs/remotes/origin/{trusted_ref}"
    if _mirror_git("-C", str(mirror), "fetch", "--quiet", "origin", f"+refs/heads/{trusted_ref}:{ref}"):
        return None
    resolved = _git(mirror, "--no-lazy-fetch", "rev-parse", "--verify", f"{ref}^{{commit}}", timeout=5)
    tip = resolved.stdout.strip()
    return (mirror, tip) if resolved.returncode == 0 and tip else None


def project_direction_source(project: dict[str, Any], instance_root: Path, *, refresh: bool = False) -> DirectionSource:
    """Use only the registered project's fetched remote branch, never a working checkout or local ref."""
    scope = DirectionProject(project["forge"], project["name"])
    identity = {**scope.bindings(), "clone_id": project_clone_id(project)}
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    # Separate this optional cache from Stormfile reconciliation: a fetch failure can
    # withhold all advice without taking a project's standing policy offline.
    mirror = (instance_root / "mirrors" / "directions" / f"{key}.git").absolute()
    ready = mirror.with_suffix(".ready")
    source = DirectionSource(scope, mirror, f"refs/remotes/origin/{project['trusted_ref']}", ready=ready)
    if not refresh:
        return source

    try:
        mirror.parent.mkdir(parents=True, exist_ok=True)
        with mirror.with_suffix(".lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise ValueError("a direction refresh is already in progress; retry later") from exc
            # Invalidate advice before trying the remote. Git may leave its old ref intact on
            # failure; only a completed refresh can publish a tip for recall or expiry.
            ready.unlink(missing_ok=True)
            if mirror.is_dir():
                synced = _fetch_mirror(mirror, project)
            else:
                # A killed clone must not leave a partial mirror to poison the next retry.
                with tempfile.TemporaryDirectory(dir=mirror.parent) as tmp:
                    synced = _fetch_mirror(Path(tmp) / "repo.git", project)
                    if synced is not None:
                        synced[0].replace(mirror)
            if synced is not None:
                _, tip = synced
                pending = ready.with_suffix(".pending")
                pending.write_text(f"{source.ref}\n{tip}\n")
                pending.replace(ready)
                return source
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError("could not refresh the project's trusted branch for directions") from exc
    raise ValueError("could not refresh the project's trusted branch for directions")


def refresh_project_directions(web_store: Any, project: dict[str, Any], instance_root: Path) -> None:
    """Refresh and expire advice independently of installing any Stormfiles."""
    if not project.get("forge") or project.get("error"):
        return
    scope = DirectionProject(project["forge"], project["name"])
    if not web_store.directions.has_recallable(scope):
        return
    try:
        source = project_direction_source(project, instance_root, refresh=True)
    except ValueError as exc:
        _LOG.warning("%s: %s", project["name"], exc)
    else:
        web_store.directions.expire_stale(source)


def _trusted_commit(repo_dir: Path, trusted_ref: str) -> str | None:
    """Resolve `origin/<trusted_ref>` if present, else `<trusted_ref>`."""
    for ref in (f"refs/remotes/origin/{trusted_ref}", f"refs/heads/{trusted_ref}", trusted_ref):
        done = _git(repo_dir, "rev-parse", "--verify", f"{ref}^{{commit}}")
        if done.returncode == 0 and done.stdout.strip():
            return done.stdout.strip()
    return None


def _remote_trusted_tip(checkout: Path, project: dict[str, Any]) -> str | None:
    """A project without a Stormfile needs only the ref, not a bare clone and objects."""
    origin = project.get("clone")
    if not origin:
        return None
    ref = f"refs/heads/{project['trusted_ref']}"
    try:
        done = _git(checkout, "ls-remote", "--exit-code", "--refs", origin, ref, timeout=10)
    except subprocess.TimeoutExpired:
        return None
    if done.returncode == 0:
        sha, _, found = done.stdout.strip().partition("\t")
        if found == ref and re.fullmatch(r"[0-9a-f]{40}([0-9a-f]{24})?", sha):
            return sha
    return None


def _tree_entries(repo_dir: Path, tree: str, *paths: str) -> dict[str, tuple[bytes, str]]:
    """Read Git tree entries as mode and object ID, independent of archive attributes."""
    done = subprocess.run(
        ["git", "-C", str(repo_dir), "--literal-pathspecs", "ls-tree", "--full-tree", "-z", tree, "--", *paths],
        capture_output=True,
        timeout=30,
        check=False,
    )
    if done.returncode != 0:
        raise BundleError([f"failed to list tree {tree} from {repo_dir}: {os.fsdecode(done.stderr).strip()}"])
    entries = {}
    for record in done.stdout.split(b"\0")[:-1]:
        metadata, name = record.split(b"\t", 1)
        mode, _, oid = metadata.split()
        entries[os.fsdecode(name)] = (mode, oid.decode("ascii"))
    return entries


def _trusted_stormfiles(repo_dir: Path, commit: str, path: Path) -> list[Path]:
    """Find the committed entrypoints before staging, so export-ignore cannot hide them."""
    if path == Path("."):
        tree = commit
    else:
        entry = _tree_entries(repo_dir, commit, path.as_posix()).get(path.as_posix())
        if entry is None:
            return []
        mode, tree = entry
        if mode in (b"100644", b"100755", b"120000"):
            # An explicitly configured single file may be a symlink within the repository.
            return [path]
        if mode != b"040000":
            return []
    return sorted(
        path / name
        for name, (mode, _) in _tree_entries(repo_dir, tree).items()
        if mode in (b"100644", b"100755") and is_stormfile_name(name)
    )


def _export_tree(repo_dir: Path, commit: str, dest: Path) -> None:
    """Extract `commit`'s tree into `dest` via `git archive` without touching any checkout."""
    archive = subprocess.Popen(
        ["git", "-C", str(repo_dir), "archive", "--format=tar", commit],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    assert archive.stdout is not None
    extract = subprocess.run(
        ["tar", "-xf", "-", "-C", str(dest)],
        stdin=archive.stdout,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    archive.stdout.close()
    _, err = archive.communicate(timeout=30)
    if archive.returncode != 0 or extract.returncode != 0:
        raise BundleError([f"failed to export {commit} from {repo_dir}: {err.decode() or extract.stderr}"])


def _state_file(instance_root: Path) -> Path:
    return instance_root / "bundles" / "project_reconcile.json"


def reconcile_status(instance_root: Path) -> dict[str, dict[str, Any]]:
    """Return the last recorded reconcile status for every project."""
    path = _state_file(instance_root)
    if not path.is_file():
        return {}
    try:
        data = json.loads(path.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _save_state(instance_root: Path, state: dict[str, dict[str, Any]]) -> None:
    path = _state_file(instance_root)
    path.parent.mkdir(parents=True, exist_ok=True)
    partial = path.with_name(f".{path.name}.{os.getpid()}")
    partial.write_text(json.dumps(state, indent=1, sort_keys=True) + "\n")
    partial.replace(path)


def _retire_standing_jobs(web_store: Any, retired: list[str]) -> None:
    if web_store is None:
        return
    for job_id in retired:
        job = web_store.job(job_id)
        if job and job["state"] not in (storms.STOPPED, storms.ARCHIVED, storms.DONE):
            try:
                storms.stop(web_store, job_id)
            except ValueError:
                pass


def _needs_active_pointer(flowset: dict[str, Any]) -> bool:
    """A webhook-only flowset is reached by the project snapshot, not a global name.

    Preserve publication for mixed flowsets and untriggered targets (e.g. templates).
    """
    triggers = flowset["triggers"]
    return (
        not triggers
        or any(trigger["source"]["kind"] != WEBHOOK_SOURCE_KIND for trigger in triggers)
        or {trigger["target"] for trigger in triggers} != {flow["name"] for flow in flowset["flows"]}
    )


def reconcile_project_stormfile(
    project: dict[str, Any],
    instance_root: Path,
    *,
    web_store: Any = None,
    fetch: bool = False,
    environ: Mapping[str, str] | None = None,
    read_1password: Any = op_read,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate and install a project's Stormfile sources from its trusted ref.

    With `fetch=True`, failure to fetch the current origin leaves the last install alone:
    checkout refs can still describe a previous origin. With `fetch=False`, use the local
    trusted ref. Retire standing watches removed from `trunk` when `web_store` is supplied.
    """
    now = now or datetime.now(UTC)
    at = now.isoformat()
    name = project.get("name") or ""
    if project.get("error") or not project.get("path"):
        return {"project": name, "status": "skipped", "reason": project.get("error") or "no checkout"}

    rel_stormfile = (project.get("stormfile_path") or "").strip()
    source_kind = "checkout"
    repo_dir = Path(project["path"])
    commit = None
    if fetch and rel_stormfile:
        try:
            mirrored = _sync_mirror(instance_root, project)
        except (OSError, subprocess.TimeoutExpired):
            mirrored = None
        if mirrored is None:
            return {
                "project": name,
                "status": "skipped",
                "reason": f"cannot fetch {project['trusted_ref']} from origin",
            }
        repo_dir, commit = mirrored
        source_kind = "mirror"
    elif not fetch:
        commit = _trusted_commit(repo_dir, project["trusted_ref"])
        if not commit and rel_stormfile:
            return {"project": name, "status": "skipped", "reason": f"cannot resolve {project['trusted_ref']}"}


    if web_store is not None:
        # A freshly fetched mirror pins the topic cursor too. Projects without Stormfiles
        # resolve only the remote tip, never falling back to a stale local ref on failure.
        tip = _remote_trusted_tip(repo_dir, project) if fetch and not rel_stormfile else commit
        if tip:
            web_store.topics.observe_trusted_ref(project.get("forge", ""), name, project["trusted_ref"], tip, now)

    state = reconcile_status(instance_root)
    prev = state.get(name, {})
    forge = project["forge"].rstrip("/")
    clone_id = project_clone_id(project)

    if (
        rel_stormfile
        and prev.get("forge") == forge
        and prev.get("clone_id") == clone_id
        and prev.get("trusted_ref") == project["trusted_ref"]
        and prev.get("commit") == commit
        and prev.get("stormfile_path") == rel_stormfile
        and prev.get("manifest_id")
        and not prev.get("error")
    ):
        return {"project": name, "status": "unchanged", "commit": commit, "manifest_id": prev["manifest_id"]}

    env = os.environ if environ is None else environ
    bundle = None
    published_flowsets: set[str] = set()
    try:
        path = Path(rel_stormfile)
        entrypoints = _trusted_stormfiles(repo_dir, commit, path) if commit and rel_stormfile else []
        if entrypoints:
            stage_root = instance_root / "bundles" / ".reconcile"
            stage_root.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=stage_root) as tmp:
                staged = Path(tmp).resolve()
                _export_tree(repo_dir, commit, staged)
                source = staged / path
                if not source.resolve().is_relative_to(staged):
                    raise BundleError([f"{rel_stormfile} resolves outside the repository"])
                missing = [entry.as_posix() for entry in entrypoints if not (staged / entry).is_file()]
                if missing:
                    raise BundleError(["git archive omitted committed Stormfile entrypoints: " + ", ".join(missing)])
                bundle = build_stormfile(source, current_repo=_project_repo_spec(project), repo_root=staged)
                published_flowsets = {
                    flowset["name"] for flowset in bundle.manifest["flowsets"] if _needs_active_pointer(flowset)
                }
                install(
                    bundle,
                    instance_root,
                    environ=env,
                    read_1password=read_1password,
                    publish_flowsets=published_flowsets,
                )

        # An unset or missing path, or a directory without entrypoints, means zero storms.
        applied = bundle.manifest["flowsets"] if bundle is not None else []
        flowsets = [entry["name"] for entry in applied]
        targets = [flow["name"] for entry in applied for flow in entry["flows"]]
        # Timers and webhook consumers have receipts, not standing watch job rows to retire.
        standing = [
            trigger["target"]
            for entry in applied
            for trigger in entry["triggers"]
            if trigger["source"]["kind"] not in {TimerSource.kind, WEBHOOK_SOURCE_KIND}
        ]
        if previous_manifest := prev.get("manifest_id"):
            previous_publications = prev.get("published_flowsets", prev.get("flowsets") or [])
            for old_flowset in previous_publications:
                if old_flowset not in published_flowsets:
                    deactivate(instance_root, old_flowset, expected=previous_manifest)
        retired = [job_id for job_id in (prev.get("standing_targets") or []) if job_id not in standing]
        _retire_standing_jobs(web_store, retired)
        record = {
            "status": "installed" if bundle is not None else "absent",
            "commit": commit,
            "forge": forge,
            "clone_id": clone_id,
            "trusted_ref": project["trusted_ref"],
            "source": source_kind,
            "stormfile_path": rel_stormfile,
            "flowsets": flowsets,
            "published_flowsets": sorted(published_flowsets),
            "targets": targets,
            "standing_targets": standing,
            "manifest_id": bundle.manifest_id if bundle is not None else None,
            "error": None,
            "reconciled_at": at,
        }
        state[name] = record
        _save_state(instance_root, state)
        return {"project": name, **record}
    except (BundleError, OSError, ValueError) as exc:
        record = {
            **prev,
            "status": "error",
            "commit": commit,
            "source": source_kind,
            "stormfile_path": rel_stormfile,
            "error": str(exc)[:1000],
            "reconciled_at": at,
        }
        state[name] = record
        _save_state(instance_root, state)
        return {"project": name, **record}


def reconcile_projects(
    web_store: Any,
    instance_root: Path,
    *,
    fetch: bool = False,
    project_name: str | None = None,
    environ: Mapping[str, str] | None = None,
    read_1password: Any = op_read,
) -> list[dict[str, Any]]:
    """Reconcile every registered project's trunk Stormfile (or one named project) into `instance_root`."""
    results: list[dict[str, Any]] = []
    previous = reconcile_status(instance_root)
    for project in web_store.projects():
        name = project["name"]
        if project_name is not None and name != project_name:
            continue
        # Preserve the meaningful last outcome from before the journal existed, even if the
        # first new reconcile only reports that the installed commit is unchanged.
        if (prior := previous.get(name)) and prior.get("status"):
            web_store.record_project_reconcile({**prior, "project": name}, seed=True)
        outcome = reconcile_project_stormfile(
            project,
            instance_root,
            web_store=web_store,
            fetch=fetch,
            environ=environ,
            read_1password=read_1password,
        )
        web_store.record_project_reconcile(outcome)
        results.append(outcome)
    return results
