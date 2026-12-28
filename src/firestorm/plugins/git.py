"""Firestorm-owned clones, reusable review worktrees, and rebase execution.

The clone belongs to Firestorm, so a review never touches a person's checkout.
Each slot is one fixed worktree path: Bazel keys its output base on that path,
so the second review in a slot starts warm.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import stat
import subprocess
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import Any

from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
from firestorm.runtime.control_sandbox import forge_environment, shared_tool_cache

log = logging.getLogger(__name__)

_COMMIT_ID = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})")
_MERGE_CACHE_SIZE = 512
_MERGE_FETCH_RETRY_SECONDS = 30
INVENTORIES = {"fields.txt", "sites.txt", "known_to_fail_tests.txt"}
STRUCTURED = {".rs", ".toml", ".json", ".yaml", ".yml", ".ts", ".tsx", ".js", ".py"}
MARKERS = re.compile(r"(?m)^(?:<{7,}|>{7,}|\|{7,})(?: |$)|^={7,}$")


def merge_sinbin(base: str, left: str, right: str) -> str | None:
    """Merge tighten-only changes, preserving the base's order and comments."""

    def rows(text: str) -> tuple[list[str], dict[str, int]]:
        headers, entries = [], {}
        for line in text.splitlines():
            if not line or line.startswith("#"):
                headers.append(line)
                continue
            match = re.fullmatch(r"([1-9][0-9]{0,8}) (\S.*)", line)
            if not match or match[2] in entries:
                raise ValueError("invalid sinbin row")
            entries[match[2]] = int(match[1])
        return headers, entries

    try:
        header, original = rows(base)
        left_header, a = rows(left)
        right_header, b = rows(right)
    except ValueError:
        return None
    if (
        header != left_header
        or header != right_header
        or any(count > original.get(key, 0) for side in (a, b) for key, count in side.items())
    ):
        return None
    if not any("REMOVE-ONLY" in line for line in header):
        return None
    survivors = ((key, min(a.get(key, 0), b.get(key, 0))) for key in original)
    return "\n".join(header + [f"{count} {key}" for key, count in survivors if count]) + "\n"


def merge_inventory(base: str, left: str, right: str) -> str | None:
    """Combine strictly remove-only, order-preserving changes to a unique line inventory."""
    original = base.splitlines(keepends=True)
    if len(set(original)) != len(original):
        return None
    removed = set()
    for side in (left, right):
        lines = side.splitlines(keepends=True)
        kept = set(lines)
        if len(lines) >= len(original) or lines != [line for line in original if line in kept]:
            return None
        removed.update(set(original) - kept)
    return "".join(line for line in original if line not in removed)


def legacy_refresh_branch(ref: str) -> bool:
    """Recognize obsolete merge-refresh branches in any repository namespace."""
    return ref.rpartition("/")[2].startswith("firestorm-refresh-")


class CheckoutError(RuntimeError):
    pass


@dataclass(frozen=True)
class ResumeCheckout:
    """Identity of a retained local workspace, never evidence of branch ownership."""

    path: str
    git_dir: str
    worktree_id: tuple[int, int]
    git_dir_id: tuple[int, int]
    branch: str
    sha: str

    def checkpoint(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)


@dataclass(frozen=True)
class Fetched:
    head_sha: str
    base_sha: str
    trusted_sha: str
    merge_base: str
    fork_sha: str = ""

    @property
    def fork(self) -> str:
        return self.fork_sha or self.merge_base


def patch_id(run: Callable[..., str], commits: str, paths: tuple[str, ...]) -> str:
    patch = run(
        "diff", "--no-color", "--no-ext-diff", "--no-textconv", "--no-renames", "--binary", "--unified=0",
        commits, "--", *paths,
    )
    return run("patch-id", "--verbatim", stdin=patch).partition(" ")[0]


class GitRebase:
    def __init__(
        self,
        path: Path,
        author: dict[str, str],
        *,
        cache_root: Path | None = None,
        skip_lfs: bool = False,
        isolated: bool = False,
    ) -> None:
        self.path = path.resolve()
        self.author = author
        self.git = shutil.which("git") or "/usr/bin/git"
        self.clean_rebase = False
        self.net_tree = False
        self.dotslash_cache = shared_tool_cache(cache_root, "dotslash") if cache_root else None
        path_env = os.environ.get("PATH", os.defpath)
        self.env = {key: value for key, value in os.environ.items() if not (isolated and key.startswith("GIT_"))}
        self.env.update(
            GIT_EDITOR="true",
            GIT_TERMINAL_PROMPT="0",
            GIT_COMMITTER_NAME=author["name"],
            GIT_COMMITTER_EMAIL=author["email"],
            PATH=path_env if isolated else f"{path_env}:{self.path / 'bin'}",
        )
        self.config_args: tuple[str, ...] = ()
        if isolated:
            # Never inherit a live checkout's index, refs, Git config or LFS/custom filters.
            self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1", GIT_ATTR_NOSYSTEM="1")
            self.config_args = ("-c", f"core.attributesFile={os.devnull}")
        if self.dotslash_cache:
            self.env["DOTSLASH_CACHE"] = str(self.dotslash_cache)
        if skip_lfs:
            self.env["GIT_LFS_SKIP_SMUDGE"] = "1"

    def run(
        self,
        *args: str,
        allow: tuple[int, ...] = (0,),
        credentials: dict[str, str] | None = None,
        stdin: str | None = None,
        committer_date: str | None = None,
    ) -> str:
        env = {**self.env, **forge_environment(credentials)} if credentials else self.env
        if committer_date is not None:
            env = {**env, "GIT_COMMITTER_DATE": committer_date}
        try:
            result = subprocess.run(
                [
                    self.git,
                    "-c",
                    f"user.name={self.author['name']}",
                    "-c",
                    f"user.email={self.author['email']}",
                    "-c",
                    "core.hooksPath=/dev/null",
                    "-c",
                    "core.fsmonitor=false",
                    "-c",
                    "rerere.enabled=false",
                    "-c",
                    "commit.gpgSign=false",
                    *self.config_args,
                    *args,
                ],
                cwd=self.path,
                env=env,
                input=stdin,
                capture_output=True,
                text=True,
                timeout=45,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise CheckoutError(f"git {args[0]} did not finish") from exc
        if result.returncode not in allow:
            # Never surface helper or remote response text from an authenticated push.
            detail = "" if credentials else f": {result.stderr.strip().splitlines()[-1:]}"
            raise CheckoutError(f"git {args[0]} failed ({result.returncode}){detail}")
        return result.stdout

    def paths(self, *args: str) -> set[str]:
        return set(self.run("diff", "--no-renames", "--name-only", "-z", *args).split("\0")) - {""}

    def linear_candidate(self, trusted_sha: str) -> str:
        """Replay an owned working head commit by commit onto its pinned upstream."""
        self.run(
            "rebase",
            "--empty=drop",
            "--no-autostash",
            "--no-rebase-merges",
            "--no-fork-point",
            "--no-update-refs",
            trusted_sha,
        )
        if self.run("status", "--porcelain").strip():
            raise CheckoutError("rebased working tree is dirty")
        self.run("merge-base", "--is-ancestor", trusted_sha, "HEAD")
        if self.run("rev-list", "--merges", "--max-count=1", f"{trusted_sha}..HEAD").strip():
            raise CheckoutError("the replay introduced merge commits")
        return self.run("rev-parse", "HEAD").strip()

    def replay_detached(self, base_sha: str, merge_base: str, head_sha: str, *, committer_date: str) -> str:
        self.run(
            "rebase",
            "--empty=drop",  # Don't keep a commit whose change is already in the new base.
            "--no-autostash",
            "--no-rebase-merges",
            "--no-fork-point",
            "--no-update-refs",
            "--onto",
            base_sha,
            merge_base,
            head_sha,
            committer_date=committer_date,
        )
        return self.run("rev-parse", "HEAD").strip()

    def prepare(self, fetched: Fetched, ledgers: tuple[str, ...]) -> list[str]:
        original = f"{fetched.fork}..{fetched.head_sha}"
        count = int(self.run("rev-list", "--count", original))
        if not count:
            self.run("checkout", "--detach", fetched.base_sha)
            return []
        if self.run("rev-list", "--merges", "--max-count=1", original).strip():
            return self._prepare_net_tree(fetched, ledgers)
        self.run(
            "rebase",
            "--empty=drop",
            "--no-autostash",
            "--no-rebase-merges",
            "--no-fork-point",
            "--onto",
            fetched.base_sha,
            fetched.fork,
            allow=(0, 1),
        )
        if not self.paths("--diff-filter=U"):
            after = int(self.run("rev-list", "--count", f"{fetched.base_sha}..HEAD"))
            self.clean_rebase = count == after
            return []
        if count > 1:
            self.run("rebase", "--abort")
            return self._prepare_net_tree(fetched, ledgers)
        unresolved = self._resolve_conflicts(fetched, ledgers)
        if not unresolved:
            if not self.paths("--cached"):
                self.run("rebase", "--skip")
            else:
                self.run("rebase", "--continue")
        return unresolved

    def _prepare_net_tree(self, fetched: Fetched, ledgers: tuple[str, ...]) -> list[str]:
        self.net_tree = True
        # Both Forgejo's squash merge and this synthetic commit apply the PR's net tree delta.
        net = self.run(
            "commit-tree", f"{fetched.head_sha}^{{tree}}", "-p", fetched.fork, "-m", "Apply pull request net changes"
        ).strip()
        self.run("checkout", "--detach", fetched.base_sha)
        self.run("cherry-pick", "--no-commit", net, allow=(0, 1))
        unresolved = self._resolve_conflicts(fetched, ledgers)
        if not unresolved and self.paths("--cached"):
            self.run("commit", "-C", fetched.head_sha)
        return unresolved

    def _resolve_conflicts(self, fetched: Fetched, ledgers: tuple[str, ...]) -> list[str]:
        for name in sorted(self.paths("--diff-filter=U")):
            if name in ledgers or (name.startswith("tools/godot/") and Path(name).name in INVENTORIES):
                self._resolve_ledger(name)
        self._resolve_sources(self.paths("--diff-filter=U"), fetched.base_sha)
        return sorted(self.paths("--diff-filter=U"))

    def _resolve_ledger(self, name: str) -> None:
        path = self.path / name
        stages = self.run("ls-files", "--unmerged", "--", name).splitlines()
        if (
            len(stages) != 3
            or any(not stage.startswith("100644 ") for stage in stages)
            or path.is_symlink()
            or not path.resolve().is_relative_to(self.path.resolve())
        ):
            return
        merge = merge_inventory if path.suffix == ".txt" else merge_sinbin
        merged = merge(*(self.run("show", f":{stage}:{name}") for stage in (1, 2, 3)))
        if merged is not None:
            path.write_text(merged)
            self.run("add", "--", name)

    def _resolve_sources(self, unresolved: set[str], base: str) -> None:
        sources = sorted(
            name for name in unresolved if Path(name).suffix in STRUCTURED or Path(name).name == "BUILD.bazel"
        )
        if not sources:
            return
        # Repository launchers and their bootstrap manifests must match the fetched base.
        # The conflicted source is input to the helpers, with the worktree and Git store read-only.
        repo_tools = (
            set(self.run("ls-tree", "-r", "--name-only", base, "--", "bin").splitlines())
            if not self.run("diff", "--name-only", base, "--", "bin")
            else set()
        )
        bin_dir = self.path / "bin"
        merger = bin_dir / "mergiraf"
        if "bin/mergiraf" not in repo_tools or not merger.is_file() or merger.is_symlink():
            system_merger = shutil.which("mergiraf")
            merger = Path(system_merger).resolve() if system_merger else None
        gazelle = bin_dir / "gazelle-rust"
        have_gazelle = "bin/gazelle-rust" in repo_tools and gazelle.is_file() and not gazelle.is_symlink()
        for name in sources:
            path = self.path / name
            if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(self.path):
                continue
            build = path.name == "BUILD.bazel"
            if build and not (
                (path.parent / "Cargo.toml").is_file()
                or any(path.parent.glob("*.rs"))
                or any((path.parent / "src").glob("*.rs"))
            ):
                continue
            result = self._tool_output(merger, "solve", "--stdout", "--", name) if merger else None
            if not result and build and have_gazelle:
                original = path.read_bytes()
                try:
                    path.write_text(self.run("show", f":2:{name}"))
                    package = str(Path(name).parent)
                    result = self._tool_output(gazelle, "update", "-mode=print", "-r=false", "-strict", package)
                except CheckoutError:
                    continue
                finally:
                    path.write_bytes(original)
            if result:
                path.write_text(result)
                self.run("add", "--", name)

    def _tool_output(self, executable: Path, *args: str) -> str | None:
        bwrap = shutil.which("bwrap")
        if not bwrap:
            return None
        common = Path(self.run("rev-parse", "--path-format=absolute", "--git-common-dir").strip()).resolve()
        prefix = [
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
            "--dev",
            "/dev",
            "--proc",
            "/proc",
            "--tmpfs",
            "/tmp",
            "--ro-bind",
            str(self.path),
            str(self.path),
        ]
        if not common.is_relative_to(self.path):
            prefix.extend(("--ro-bind", str(common), str(common)))
        if not executable.is_relative_to(self.path) and not executable.is_relative_to("/usr"):
            prefix.extend(("--ro-bind", str(executable), str(executable)))
        resolver = Path("/etc/resolv.conf").resolve()
        if resolver.is_relative_to("/run") and resolver.is_file():
            prefix.extend(("--ro-bind", str(resolver.parent), str(resolver.parent)))
        path = f"/usr/bin:/bin:{self.path / 'bin'}" if executable.is_relative_to(self.path) else "/usr/bin:/bin"
        env = {"PATH": path, "HOME": "/tmp", "LANG": "C.UTF-8"}
        if self.dotslash_cache:
            prefix.extend(("--bind", str(self.dotslash_cache), str(self.dotslash_cache)))
            env["DOTSLASH_CACHE"] = str(self.dotslash_cache)
        try:
            done = subprocess.run(
                [*prefix, "--chdir", str(self.path), "--", str(executable), *args],
                env=env,
                capture_output=True,
                text=True,
                timeout=45,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired, UnicodeError):
            return None
        if done.returncode or not done.stdout.strip() or MARKERS.search(done.stdout):
            return None
        return done.stdout

    def patch_equivalent(
        self, fetched: Fetched, candidate: str, ledgers: tuple[str, ...], *, all_paths: bool = False
    ) -> bool:
        """Compare actual patches, allowing managed rebases to exclude ledger and inventory paths."""
        original = f"{fetched.fork}..{fetched.head_sha}"
        rebased = f"{fetched.base_sha}..{candidate}"
        excluded = set()
        if not all_paths:
            excluded = set(ledgers) | {
                name
                for name in self.paths(original) | self.paths(rebased)
                if name.startswith("tools/godot/") and Path(name).name in INVENTORIES
            }
        paths = (".", *(f":(top,exclude,literal){name}" for name in sorted(excluded)))

        return patch_id(self.run, original, paths) == patch_id(self.run, rebased, paths)

    def review_patch_preserved(self, fork: str, head: str, base: str, candidate: str) -> bool:
        """Stricter than patch-id: exact path, mode, and full pre/post image IDs.

        Compare the nonempty net patch and the ordered, nonempty commit patches. This
        permits unrelated base edits but rejects edits anywhere in a touched file,
        even when a zero-context patch-id or Forgejo's combined diff says unchanged.
        Raw tree deltas cover binary blobs without rendering or normalizing them.
        """

        def delta(old: str, new: str) -> str:
            return self.run(
                "diff-tree",
                "--raw",
                "--no-commit-id",
                "--no-abbrev",
                "--no-renames",
                "--ignore-submodules=none",
                "-r",
                "-z",
                old,
                new,
                "--",
            )

        def series(old: str, new: str) -> list[str]:
            rows = self.run("rev-list", "--parents", "--max-count=33", f"{old}..{new}").splitlines()
            if not 1 <= len(rows) <= 32:
                return []
            parent, patches = old, []
            for row in reversed(rows):
                commit, *parents = row.split()
                if parents != [parent] or not (patch := delta(parent, commit)):
                    return []
                patches.append(patch)
                parent = commit
            return patches

        net = delta(fork, head)
        return bool(
            net and net == delta(base, candidate) and (old := series(fork, head)) and old == series(base, candidate)
        )

    def candidate(self, fetched: Fetched, ledgers: tuple[str, ...] = ()) -> str | None:
        if any(
            (self.path / self.run("rev-parse", "--git-path", name).strip()).exists()
            for name in ("rebase-merge", "rebase-apply")
        ):
            raise CheckoutError("rebase is still in progress")
        if self.run("status", "--porcelain").strip():
            raise CheckoutError("candidate worktree is dirty")
        self.run("merge-base", "--is-ancestor", fetched.base_sha, "HEAD")
        self.run("diff", "--check", f"{fetched.base_sha}..HEAD")
        changed = self.paths(f"{fetched.base_sha}..HEAD")
        if not changed:
            return None
        patch = f"{fetched.fork}..{fetched.head_sha}"
        before = int(self.run("rev-list", "--count", "--no-merges", patch))
        after = int(self.run("rev-list", "--count", f"{fetched.base_sha}..HEAD"))
        if (
            after > max(1, before)
            or self.run("rev-list", "--max-count=1", "--merges", f"{fetched.base_sha}..HEAD").strip()
        ):
            raise CheckoutError("candidate introduced extra commits or merge history")
        original = self.paths(patch)
        allowed = original | set(ledgers) | {str(Path(name).parent / "BUILD.bazel") for name in original}
        if not changed <= allowed:
            raise CheckoutError("candidate edits paths outside the original PR and its ledgers or packages")
        return self.run("rev-parse", "HEAD").strip()


class ReviewCheckout:
    def __init__(self, root: Path, clone_url: str, *, timeout: float = 1800) -> None:
        self.root = root
        self.repo = root / "repo.git"
        self.clone_url = clone_url
        self.timeout = timeout
        self._merge_checks: dict[tuple[str, str], bool] = {}
        self._merge_fetch_retry_at: dict[tuple[int, str, str], float] = {}

    def _git_process(
        self,
        *args: str,
        cwd: Path | None = None,
        index: Path | None = None,
        skip_lfs: bool = False,
        timeout: float | None = None,
        stdin: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        if skip_lfs:
            env["GIT_LFS_SKIP_SMUDGE"] = "1"
        if index is not None:
            env["GIT_INDEX_FILE"] = str(index)
        try:
            return subprocess.run(
                ["git", *args],
                cwd=cwd or self.repo,
                input=stdin,
                text=True,
                capture_output=True,
                timeout=self.timeout if timeout is None else timeout,
                check=False,
                env=env,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise CheckoutError(f"git {args[0]} did not finish: {exc}") from exc

    def _git(self, *args: str, cwd: Path | None = None, index: Path | None = None, skip_lfs: bool = False) -> str:
        done = self._git_process(*args, cwd=cwd, index=index, skip_lfs=skip_lfs)
        if done.returncode:
            raise CheckoutError(f"git {args[0]} failed: {done.stderr.strip()[-300:]}")
        return done.stdout.strip()

    def ensure_clone(self) -> None:
        if (self.repo / "HEAD").is_file():
            return
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._git("clone", "--bare", "--no-tags", self.clone_url, str(self.repo), cwd=self.root)

    def fetch(
        self,
        pr: int,
        base_ref: str,
        trusted_ref: str,
        *,
        head_ref: str | None = None,
        expected_head_sha: str | None = None,
    ) -> Fetched:
        """Fetch the review refs. Only an origin branch tip at the pin can replace the pull head."""
        self.ensure_clone()
        refs = {
            "head": f"refs/firestorm/pr/{pr}",
            "base": f"refs/firestorm/base/{pr}",
            "trusted": "refs/firestorm/trusted",
        }
        self._git(
            "fetch",
            "--no-tags",
            "--force",
            "origin",
            f"+refs/pull/{pr}/head:{refs['head']}",
            f"+refs/heads/{base_ref}:{refs['base']}",
            f"+refs/heads/{trusted_ref}:{refs['trusted']}",
        )
        shas = {name: self._git("rev-parse", "--verify", f"{ref}^{{commit}}") for name, ref in refs.items()}
        head = self._resolve_pull_head(pr, refs["head"], shas["head"], head_ref, expected_head_sha)
        return Fetched(
            head_sha=head,
            base_sha=shas["base"],
            trusted_sha=shas["trusted"],
            merge_base=self._git("merge-base", shas["base"], head),
        )

    def fetch_pull_head(
        self, pr: int, *, head_ref: str | None = None, expected_head_sha: str | None = None
    ) -> str:
        """Fetch only head refs, returning the observed tip; ancestry callers verify their own pin."""
        self.ensure_clone()
        ref = f"refs/firestorm/pr/{pr}"
        self._git("fetch", "--no-tags", "--force", "origin", f"+refs/pull/{pr}/head:{ref}")
        head = self._git("rev-parse", "--verify", f"{ref}^{{commit}}")
        return self._resolve_pull_head(pr, ref, head, head_ref, expected_head_sha, for_ancestry=True)

    def _resolve_pull_head(
        self,
        pr: int,
        ref: str,
        pull_sha: str,
        head_ref: str | None,
        expected_head_sha: str | None,
        *,
        for_ancestry: bool = False,
    ) -> str:
        # The caller may name an origin branch, never a branch in a different repository.
        if (
            not head_ref
            or "\0" in head_ref
            or not expected_head_sha
            or not re.fullmatch(r"[0-9a-fA-F]{40}", expected_head_sha)
        ):
            return pull_sha
        expected = expected_head_sha.lower()
        if pull_sha == expected:
            return pull_sha
        branch = f"refs/heads/{head_ref}"
        try:
            self._git("check-ref-format", branch)
            self._git("fetch", "--no-tags", "--force", "origin", f"+{branch}:{ref}")
            tip = self._git("rev-parse", "--verify", f"{ref}^{{commit}}")
        except CheckoutError:
            return pull_sha  # Keep the observed mismatch if the branch was deleted or could not be fetched.
        # Both fetch paths can load objects for a pinned ancestry check. A full
        # checkout may only substitute the branch tip if it still equals the pin.
        resolved: str | None = tip
        if tip != expected:
            try:
                resolved = self._git("rev-parse", "--verify", f"{expected}^{{commit}}")
            except CheckoutError:
                resolved = None
        if resolved == expected:
            log.warning(
                "stale refs/pull/%s/head at %s: verified expected head %s after fetching %s at %s",
                pr, pull_sha, expected, branch, tip,
            )
        return tip if for_ancestry or tip == expected else pull_sha

    def local_pull(self, head_sha: str, base_sha: str) -> Fetched | None:
        """Read an immutable pair already fetched by this clone."""
        common = self.merge_base(base_sha, head_sha)
        return Fetched(head_sha, base_sha, "", common) if common else None

    def changed_paths(self, old: str, new: str) -> tuple[str, ...]:
        """Read the exact paths in a pinned diff; a rename contributes both paths."""
        if not all(_COMMIT_ID.fullmatch(sha) for sha in (old, new)):
            raise CheckoutError("a path diff needs two commit IDs")
        result = self._git_process(
            "diff", "--name-only", "-z", "--no-renames", "--no-ext-diff", "--no-textconv",
            "--ignore-submodules=none", old, new, "--", timeout=5,
        )
        if result.returncode:
            raise CheckoutError("could not read changed paths from pinned commits")
        return tuple(result.stdout.rstrip("\0").split("\0")) if result.stdout else ()

    def existing_tree_paths(self, sha: str, paths: tuple[str, ...]) -> set[str]:
        """Probe tree entries without a checkout, ignoring any non-blob candidates."""
        return set(self.tree_blobs(sha, paths))

    def tree_blobs(self, sha: str, paths: tuple[str, ...]) -> dict[str, tuple[str, str]]:
        """Identify exact pinned blobs by path, with their tree mode and object ID."""
        if not _COMMIT_ID.fullmatch(sha):
            raise CheckoutError("tree paths need a commit ID")
        requested = set(paths)
        found = {}
        # Bound argv even for large PRs. ls-tree does not recurse into unrelated directories.
        for i in range(0, len(paths), 256):
            result = self._git_process("ls-tree", "--full-tree", "-z", sha, "--", *paths[i:i + 256], timeout=5)
            if result.returncode:
                raise CheckoutError("could not read paths from a pinned commit")
            for entry in result.stdout.split("\0"):
                meta, _, path = entry.partition("\t")
                if path in requested and " blob " in meta:
                    mode, _, oid = meta.split()
                    found[path] = (mode, oid)
        return found

    def patch(self, old: str, new: str) -> dict[str, Any]:
        """Read a Git patch between pinned commits, with paths kept separately from the text."""
        if not _COMMIT_ID.fullmatch(old) or not _COMMIT_ID.fullmatch(new):
            raise CheckoutError("a patch needs two commit IDs")
        args = ("--no-pager", "diff", "--no-ext-diff", "--no-textconv", "--find-renames")
        names = iter(self._git(*args, "--name-status", "-z", old, new, "--").rstrip("\0").split("\0"))
        paths = []
        for status in names:
            if not status:
                continue
            first = next(names)
            renamed = status.startswith(("C", "R"))
            path = next(names) if renamed else first
            paths.append({"status": status, "path": path, **({"old_path": first} if renamed else {})})
        diff = self._git(*args, old, new, "--")
        limit = 200_000
        return {"from_sha": old, "to_sha": new, "files": paths, "text": diff[:limit], "truncated": len(diff) > limit}

    def review_patches_match(self, original: tuple[str, str], current: tuple[str, str]) -> bool:
        """Recheck a full patch when an older equivalent rebase lacks a saved source fork."""
        if not all(_COMMIT_ID.fullmatch(sha) for sha in (*original, *current)):
            return False

        def run(*args: str, stdin: str | None = None) -> str:
            result = self._git_process(*args, stdin=stdin, timeout=45)
            if result.returncode:
                raise CheckoutError(f"git {args[0]} failed while checking the review patch")
            return result.stdout

        return patch_id(run, "..".join(original), ()) == patch_id(run, "..".join(current), ())

    def review_diff(self, old: str, new: str, option: str) -> subprocess.CompletedProcess[str]:
        """Run a read-only snapshot check against the pinned pair in the mirror."""
        if not _COMMIT_ID.fullmatch(old) or not _COMMIT_ID.fullmatch(new):
            raise CheckoutError("a review diff needs two commit IDs")
        options = {"stat": ("--stat", "--stat-count=118"), "check": ("--check",), "patch": ()}
        return self._git_process(
            "--no-pager", "diff", "--no-ext-diff", "--no-textconv", *options[option], old, new, "--", timeout=3
        )

    def merges_cleanly(self, base_sha: str, head_sha: str) -> bool | None:
        """Check an exact pair without moving refs or touching the index or worktree.

        Return None if Git could not establish whether the pair merges.
        """
        pair = (base_sha, head_sha)
        if pair in self._merge_checks:
            return self._merge_checks[pair]
        if not all(_COMMIT_ID.fullmatch(sha) for sha in pair):
            return None
        if self.local_pull(head_sha, base_sha) is None:
            return None
        try:
            # Git 2.56.1 can miss conflicts with --quiet. --no-messages still
            # computes and reports the result tree, even for a conflicted merge.
            result = self._git_process("merge-tree", "--write-tree", "--no-messages", base_sha, head_sha)
        except CheckoutError:
            return None
        tree, _, _ = result.stdout.partition("\n")
        if result.returncode not in (0, 1) or result.stderr or not _COMMIT_ID.fullmatch(tree):
            return None
        clean = result.returncode == 0
        if len(self._merge_checks) >= _MERGE_CACHE_SIZE:
            self._merge_checks.pop(next(iter(self._merge_checks)))
        self._merge_checks[pair] = clean
        return clean

    def pull_merges_cleanly(
        self,
        pr: int,
        base_ref: str,
        trusted_ref: str,
        *,
        base_sha: str,
        expected_head_sha: str,
        head_ref: str | None = None,
    ) -> bool | None:
        """Verify the immutable pair, throttling fetches while its objects are missing."""
        pair = (base_sha, expected_head_sha)
        result = self.merges_cleanly(*pair)
        if result is not None or not all(_COMMIT_ID.fullmatch(sha) for sha in pair):
            return result
        key = (pr, *pair)
        retry_at = self._merge_fetch_retry_at.get(key)
        if retry_at is not None and monotonic() < retry_at:
            return None
        try:
            for sha in pair:
                self._git("cat-file", "-e", f"{sha}^{{commit}}")
        except CheckoutError:
            try:
                self.fetch(pr, base_ref, trusted_ref, head_ref=head_ref, expected_head_sha=expected_head_sha)
            except CheckoutError:
                return None
            finally:
                # A transport failure or a fetch that saw newer refs isn't a verdict
                # on this pair. Retry missing objects later, not on every caller's check.
                if key not in self._merge_fetch_retry_at and len(self._merge_fetch_retry_at) >= _MERGE_CACHE_SIZE:
                    self._merge_fetch_retry_at.pop(next(iter(self._merge_fetch_retry_at)))
                self._merge_fetch_retry_at[key] = monotonic() + _MERGE_FETCH_RETRY_SECONDS
            return self.merges_cleanly(*pair)
        return None

    def fork_point(self, fetched: Fetched, tips: set[str]) -> str:
        """Find the closest known stack parent that the author has incorporated."""
        fork = fetched.merge_base
        if fork == fetched.head_sha:
            return fork
        ahead = self._git("rev-list", f"{fork}..{fetched.head_sha}").splitlines()
        best = len(ahead)
        for tip in sorted(tips.intersection(ahead)):
            distance = int(self._git("rev-list", "--count", f"{tip}..{fetched.head_sha}"))
            if distance < best:
                fork, best = tip, distance
        return fork

    def fetch_ref(self, ref: str) -> str:
        """Bring in one branch's head, for a slot to start from, and name it."""
        self.ensure_clone()
        self._git("fetch", "--no-tags", "--force", "origin", f"+refs/heads/{ref}:refs/firestorm/trusted")
        return self._git("rev-parse", "--verify", "refs/firestorm/trusted^{commit}")

    def fetch_tracked(self, ref: str) -> str:
        """Bring in a branch whose ledgers a goal tracks, under a name of its own, and return its head."""
        self.ensure_clone()
        self._git("fetch", "--no-tags", "--force", "origin", f"+refs/heads/{ref}:refs/firestorm/ledgers/{ref}")
        return self._git("rev-parse", "--verify", f"refs/firestorm/ledgers/{ref}^{{commit}}")

    def combined_tree(self, base: str, trusted: str) -> tuple[str, tuple[str, ...]]:
        """Compute a pinned merge tree and the exact paths that require resolution."""
        result = self._git_process("merge-tree", "--write-tree", "--name-only", "--no-messages", "-z", base, trusted)
        tree, *paths = result.stdout.rstrip("\0").split("\0")
        if result.returncode not in (0, 1) or not _COMMIT_ID.fullmatch(tree) or (result.returncode == 1) != bool(paths):
            raise CheckoutError("Git could not compare the combined working and trusted trees")
        return tree, tuple(dict.fromkeys(paths))

    def first_parent_log(self, old: str, new: str, *, limit: int = 6) -> list[str]:
        """The commits a ref gained, newest first, as `<sha> <subject>`: what a change in a
        ledger between two samples is credited to."""
        out = self._git("log", "--first-parent", f"--max-count={limit}", "--format=%h %s", f"{old}..{new}")
        return [line for line in out.splitlines() if line]

    def first_parent_chain(
        self, head: str, *, until: str | None = None, since: str | None = None, limit: int = 200
    ) -> list[dict[str, str | None]]:
        """`head`'s first-parent commits, newest first: back to `until` (included), or to just after
        `since` (excluded), or `limit` of them, whichever comes first."""
        out = self._git("log", "--first-parent", f"--max-count={limit}", "--format=%H%x00%P%x00%cI%x00%s", head)
        chain = []
        for line in out.splitlines():
            sha, parents, committed_at, subject = (line.split("\x00") + ["", "", ""])[:4]
            if sha == since:
                break
            chain.append(
                {
                    "sha": sha,
                    "parent": parents.split()[0] if parents.split() else None,
                    "committed_at": committed_at,
                    "subject": subject,
                }
            )
            if sha == until:
                break
        return chain

    def merge_base(self, left: str, right: str) -> str | None:
        """Where two commits' histories meet, or None if they never do."""
        try:
            return self._git("merge-base", left, right) or None
        except CheckoutError:
            return None

    def merge_bases(self, left: str, right: str) -> tuple[str, ...] | None:
        """All best ancestors, () for disjoint histories, None for incomplete evidence."""
        if not _COMMIT_ID.fullmatch(left) or not _COMMIT_ID.fullmatch(right):
            return None
        result = self._git_process("merge-base", "--all", left, right)
        if result.returncode == 1 and not result.stdout and not result.stderr:
            # An orphan book/docs history cannot share unpublished commits with a topic.
            return () if self._git("rev-parse", "--is-shallow-repository") == "false" else None
        if result.returncode or result.stderr:
            return None
        return tuple(result.stdout.splitlines()) or None

    def has_stable_ancestry(self) -> bool:
        """Whether full commit IDs describe this mirror's graph without mutable overlays."""
        if any(
            name in os.environ
            for name in ("GIT_DIR", "GIT_COMMON_DIR", "GIT_SHALLOW_FILE", "GIT_GRAFT_FILE", "GIT_REPLACE_REF_BASE")
        ) or any((self.repo / path).exists() for path in ("shallow", "info/grafts")):
            return False
        try:
            return not self._git("for-each-ref", "--count=1", "--format=%(refname)", "refs/replace/")
        except CheckoutError:
            return False

    def show(self, sha: str, path: str) -> str:
        """One file as it stands at a commit. Raises CheckoutError where it does not exist."""
        return self._git("show", f"{sha}:{path}")

    def review_doc(self, sha: str, path: str) -> str:
        """Read a trusted blob verbatim for the prompt, without consulting the worktree."""
        done = self._git_process("--no-pager", "show", f"{sha}:{path}", timeout=3)
        if done.returncode:
            raise CheckoutError(f"could not read trusted document {path}")
        return done.stdout

    def has_blob(self, sha: str, path: str) -> bool:
        """Check the pinned Git tree, never the reviewed worktree."""
        result = self._git_process("cat-file", "-t", f"{sha}:{path}")
        return result.returncode == 0 and result.stdout.strip() == "blob"

    def remote_branch(self, name: str) -> str | None:
        """Where the forge has a branch, if it has it: a repair's branch an earlier attempt pushed."""
        self.ensure_clone()
        found = self._git("ls-remote", "--heads", "origin", f"refs/heads/{name}")
        return found.split()[0] if found else None

    def wip_sha(self, ref: str) -> str | None:
        if not (self.repo / "HEAD").is_file():
            return None
        refs = self._git("for-each-ref", "--format=%(refname) %(objectname)", ref)
        return dict(line.split(" ", 1) for line in refs.splitlines()).get(ref)

    def import_wip_once(self, source: Path, namespace: str) -> None:
        """Carry saved WIP into a split worker clone without importing the chat's branches."""
        receipt = self.repo / "firestorm-wip-imported"
        if receipt.is_file() or not (source / "HEAD").is_file():
            return
        self.ensure_clone()
        refs = self._git("for-each-ref", "--format=%(refname)", namespace, cwd=source).splitlines()
        existing = set(self._git("for-each-ref", "--format=%(refname)", namespace).splitlines())
        missing = [f"{ref}:{ref}" for ref in refs if ref not in existing]
        if missing:
            self._git("fetch", "--atomic", "--no-tags", "--no-write-fetch-head", "--", str(source), *missing)
        # Retry a failed import on the next sweep. Once done, don't resurrect refs
        # that workers subsequently clear, even if the dispatcher restarts.
        try:
            receipt.touch()
        except OSError as exc:
            raise CheckoutError(f"could not record the saved WIP import: {exc}") from exc

    def save_wip(self, worktree: Path, trunk_sha: str, ref: str) -> str | None:
        """Save the working tree and its commit history without touching the runner's index or branch."""
        if not (worktree / ".git").is_file():
            return None
        head = self._git("rev-parse", "HEAD", cwd=worktree)
        if self._git("status", "--porcelain", "--untracked-files=normal", cwd=worktree):
            with TemporaryDirectory(prefix="wip-", dir=self.root) as scratch:
                index = Path(scratch) / "index"
                self._git("read-tree", head, cwd=worktree, index=index)
                self._git("add", "-A", cwd=worktree, index=index)
                tree = self._git("write-tree", cwd=worktree, index=index)
            if tree != self._git("rev-parse", f"{head}^{{tree}}"):
                head = self._git(
                    "-c",
                    "user.name=Firestorm",
                    "-c",
                    "user.email=firestorm@localhost",
                    "-c",
                    "commit.gpgSign=false",
                    "commit-tree",
                    tree,
                    "-p",
                    head,
                    "-m",
                    "Save unpublished Firestorm worktree",
                )
        if head == trunk_sha:
            return None
        self._git("update-ref", ref, head)
        return head

    def clear_wip(self, ref: str) -> None:
        if self.wip_sha(ref):
            self._git("update-ref", "-d", ref)

    def drop_branch(self, name: str) -> None:
        """Forget a local branch an earlier attempt left. Detach only reusable slots,
        which the next activation resets anyway; other worktrees may hold unpublished work."""
        try:
            self._git("show-ref", "--verify", "--quiet", f"refs/heads/{name}")
        except CheckoutError:
            return
        worktree = None
        slots = (self.root / "slots").resolve()
        for field in self._git("worktree", "list", "--porcelain", "-z").split("\0"):
            if field.startswith("worktree "):
                worktree = Path(field[len("worktree ") :])
            elif field == f"branch refs/heads/{name}" and worktree is not None:
                if worktree.resolve().parent != slots:
                    raise CheckoutError(f"refusing to drop {name}: it is checked out outside a reusable slot")
                self._git("checkout", "--force", "--detach", cwd=worktree)
        self._git("branch", "-D", name)

    def slot(self, index: int) -> Path:
        return self.root / "slots" / str(index)

    def prepare_slot(self, index: int, sha: str) -> Path:
        """Put one commit in a slot, discarding whatever the last review left tracked or loose."""
        return self.checkout_at(self.slot(index), sha)

    def remove_worktree(self, path: Path) -> None:
        """Remove one of this clone's worktrees and everything in it, ignored scratch included.
        The next activation at the same path makes it again; the Bazel output base, keyed on
        the path and kept in the watch's cache, survives."""

        def writable(function: Any, name: str, _exc: BaseException) -> None:
            # A read-only file or directory an agent left: make its directory writable and retry.
            parent = Path(name).parent
            parent.chmod(parent.stat().st_mode | stat.S_IRWXU)
            function(name)

        if path == self.root / "head" and (path / ".git").is_file():
            # Keep the final committed tip reachable after normal runner teardown.
            # Do not snapshot dirty files; forks copy committed state only.
            head = self._git("rev-parse", "--verify", "HEAD^{commit}", cwd=path)
            self._git("update-ref", "refs/firestorm/saved-head", head)
        if path.exists() or path.is_symlink():
            shutil.rmtree(path, onexc=writable)
        if (self.repo / "HEAD").is_file():
            self._git("worktree", "prune")

    def checkout_session(self, path: Path, branch: str, sha: str, *, owned: tuple[str, ...] = ()) -> Path:
        """Start a conversation or retain its worktree on any of its recorded PR branches."""
        self.ensure_clone()
        if not (path / ".git").is_file():
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._git("worktree", "prune")
            try:
                self._git("show-ref", "--verify", "--quiet", f"refs/heads/{branch}")
            except CheckoutError:
                self._git("worktree", "add", "-b", branch, str(path), sha)
            else:
                self._git("worktree", "add", str(path), branch)
        if self.session_branch(path) not in (branch, *owned):
            raise CheckoutError(f"conversation worktree is not on a recorded branch (expected {branch})")
        return path

    def session_branch(self, path: Path) -> str:
        return self._git("symbolic-ref", "--quiet", "--short", "HEAD", cwd=path)

    def _managed_head_admin(self, path: Path) -> Path:
        """Resolve the host-managed linked head without letting Git discover a parent repository."""
        try:
            gitfile = path / ".git"
            marker = "gitdir: "
            if (
                path != self.root / "head"
                or path.is_symlink()
                or not path.is_dir()
                or gitfile.is_symlink()
                or not gitfile.is_file()
            ):
                raise CheckoutError("managed worktree is missing or has been replaced")
            entry = gitfile.read_text().rstrip("\n")
            admin_root = self.repo / "worktrees"
            git_dir = (path / entry.removeprefix(marker)).resolve()
            if (
                not entry.startswith(marker)
                or self.repo.is_symlink()
                or admin_root.is_symlink()
                or git_dir.parent != admin_root.resolve()
                or (admin_root / git_dir.name).is_symlink()
                or not git_dir.is_dir()
                or (git_dir / (git_dir / "commondir").read_text().rstrip("\n")).resolve() != self.repo.resolve()
                or (git_dir / (git_dir / "gitdir").read_text().rstrip("\n")).resolve() != gitfile.resolve()
            ):
                raise CheckoutError("worktree is not registered to its managed repository")
            return git_dir
        except CheckoutError:
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            raise CheckoutError("managed worktree identity could not be verified") from exc

    def detached_head(self, path: Path) -> str:
        """Name the commit of an existing managed, detached head; never operate on an attached branch."""
        head = self._managed_head_admin(path) / "HEAD"
        try:
            if head.is_symlink() or not head.is_file():
                raise CheckoutError("the managed worktree has no regular HEAD file")
            sha = head.read_text().strip()
        except (OSError, ValueError) as exc:
            raise CheckoutError("could not read the managed head commit") from exc
        if not _COMMIT_ID.fullmatch(sha):
            raise CheckoutError("the managed head is not detached at an exact commit")
        return sha

    def verify_detached_head(self, path: Path, sha: str) -> None:
        """Verify the commit and complete visible tree of the read-only, non-building head."""
        if self.detached_head(path) != sha or self._git(
            "status", "--porcelain=v1", "--untracked-files=all", "--ignored=matching", "--ignore-submodules=none", cwd=path,
        ):
            raise CheckoutError("the detached head does not have a clean checkout of the requested commit")

    def restore_detached_head(self, path: Path, sha: str) -> None:
        """Restore a managed head after a failed checkout, including partially written untracked files."""
        self.detached_head(path)
        if not _COMMIT_ID.fullmatch(sha):
            raise CheckoutError("restoration requires an exact commit")
        self._git("reset", "--hard", sha, cwd=path)
        # No actor writes or builds here. Files from a failed checkout can be
        # absent from the index and even ignored by the restored commit.
        self._git("clean", "-ffdx", cwd=path)
        self.verify_detached_head(path, sha)

    def refresh_detached_head(self, path: Path, sha: str) -> None:
        """Update only an existing detached head; it may be bind-mounted by a resident reader."""
        self.detached_head(path)
        if not _COMMIT_ID.fullmatch(sha):
            raise CheckoutError("refresh requires an exact commit")
        before = path.stat()
        self._git("checkout", "--detach", "--force", sha, cwd=path)
        self.verify_detached_head(path, sha)
        after = path.stat()
        if (before.st_dev, before.st_ino) != (after.st_dev, after.st_ino):
            raise CheckoutError("the mounted worktree directory was replaced")

    def resume_checkout(self, path: Path) -> ResumeCheckout:
        """Inspect the managed head in place, without fetching, refreshing the index, or running filters."""

        def read_git(*args: str) -> str:
            result = self._git_process(
                "--no-optional-locks", "--no-lazy-fetch", "-c", "core.fsmonitor=false", *args, cwd=path, timeout=2
            )
            if result.returncode:
                if args[0] == "symbolic-ref" and result.returncode == 1:
                    raise CheckoutError("HEAD is detached")
                raise CheckoutError(f"Git could not verify the workspace ({args[0]})")
            return result.stdout.rstrip("\n")

        try:
            git_dir = self._managed_head_admin(path)
            if read_git(
                "rev-parse", "--path-format=absolute", "--show-toplevel", "--absolute-git-dir", "--git-common-dir"
            ).splitlines() != [str(path.resolve()), str(git_dir), str(self.repo.resolve())]:
                raise CheckoutError("Git does not resolve to the managed worktree and repository")
            if any((git_dir / name).exists() for name in ("index.lock", "HEAD.lock")):
                raise CheckoutError("Git has a workspace lock")
            if any(
                (git_dir / name).exists()
                for name in (
                    "rebase-merge",
                    "rebase-apply",
                    "MERGE_HEAD",
                    "CHERRY_PICK_HEAD",
                    "REVERT_HEAD",
                    "BISECT_START",
                    "sequencer",
                )
            ):
                raise CheckoutError("a merge, rebase, or other Git operation is in progress")
            if read_git("ls-files", "--unmerged"):
                raise CheckoutError("the index has unresolved conflicts")
            ref = read_git("symbolic-ref", "--quiet", "--no-recurse", "HEAD")
            if not ref.startswith("refs/heads/"):
                raise CheckoutError("HEAD does not point to a local branch")
            sha = read_git("rev-parse", "--verify", "HEAD^{commit}")
            if not _COMMIT_ID.fullmatch(sha) or read_git("show-ref", "--verify", "--hash", ref) != sha:
                raise CheckoutError("the local branch tip is not a verifiable commit")
            worktree, admin = path.stat(), git_dir.stat()
            return ResumeCheckout(
                str(path),
                str(git_dir),
                (worktree.st_dev, worktree.st_ino),
                (admin.st_dev, admin.st_ino),
                ref.removeprefix("refs/heads/"),
                sha,
            )
        except CheckoutError:
            raise
        except (OSError, RuntimeError, ValueError) as exc:
            raise CheckoutError("managed worktree identity could not be verified") from exc

    def checkout_at(self, path: Path, sha: str, *, skip_lfs: bool = False) -> Path:
        """Put one commit in a worktree of this clone at `path`, discarding whatever was left there."""
        if not (path / ".git").exists():
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            self._git("worktree", "prune")
            self._git("worktree", "add", "--force", "--detach", str(path), sha, skip_lfs=skip_lfs)
        else:
            self._git("checkout", "--force", "--detach", sha, cwd=path, skip_lfs=skip_lfs)
        # Not -x: ignored build outputs are what make the next review start warm.
        self._git("clean", "-fd", cwd=path)
        if self._git("rev-parse", "HEAD", cwd=path) != sha:
            raise CheckoutError("worktree did not reach the requested commit")
        return path


def git_repo(name: str, forge: str, repo: str, clone: str, trusted_ref: str = "trunk") -> dict[str, Any]:
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo):
        raise ValueError(f"git_repo {name}: repo is owner/name")
    return {
        "kind": "git_repo",
        "name": name,
        "forge": forge.rstrip("/"),
        "repo": repo,
        "clone": clone,
        "trusted_ref": trusted_ref,
    }


def host_mount(path: str, read_only: bool = True) -> dict[str, Any]:
    if not Path(path).is_absolute():
        raise ValueError(f"host_mount {path}: the path is absolute on the host")
    return {"kind": "host_mount", "path": path, "read_only": read_only}



PLUGIN = NativePlugin("git", facts={
    "git_repo": git_repo,
    "host_mount": host_mount,
    "checkout": lambda **spec: {"kind": "checkout", **spec},
    "tempdir": lambda: {"kind": "tempdir"},
}, effects={
    "follow_prepare": Effect(EffectSignature(
        ("pull", "head", "base"), "rebase_candidate", "prepare_checkout", filesystems=frozenset({"host_workspace"})
    )),
    "follow_publish": Effect(EffectSignature(
        ("pull", "head", "base", "candidate"), "push_receipt", "publish_owned_branch", "pull_head",
        frozenset({"host_workspace"}),
    )),
    "refresh_prepare": Effect(EffectSignature(
        ("working_ref", "working_head", "trusted_head"), "rebase_candidate", "prepare_checkout",
        filesystems=frozenset({"host_workspace"}),
    )),
    "refresh_publish": Effect(EffectSignature(
        ("working_ref", "working_head", "trusted_head", "candidate"), "push_receipt", "publish_owned_branch",
        "working_ref", frozenset({"host_workspace"}),
    )),
    "checkout_slot": Effect(
        EffectSignature(("slot", "commit"), "workspace", "prepare_checkout", "slot", frozenset({"host_workspace"})),
        lambda checkout, slot, commit: checkout.prepare_slot(slot, commit),
    ),
})
