"""A watch's own clone and its reusable review worktrees.

The clone belongs to Firestorm, so a review never touches a person's checkout.
Each slot is one fixed worktree path: Bazel keys its output base on that path,
so the second review in a slot starts warm.
"""

from __future__ import annotations

import json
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

from firestorm.plugins.forgejo import PullRequest
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin

_COMMIT_ID = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})")
_MERGE_CACHE_SIZE = 512
_MERGE_FETCH_RETRY_SECONDS = 30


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

    def fetch(self, pr: int, base_ref: str, trusted_ref: str) -> Fetched:
        """Bring in exactly the three commits a review needs and name them."""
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
        return Fetched(
            head_sha=shas["head"],
            base_sha=shas["base"],
            trusted_sha=shas["trusted"],
            merge_base=self._git("merge-base", shas["base"], shas["head"]),
        )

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
        if not _COMMIT_ID.fullmatch(sha):
            raise CheckoutError("tree paths need a commit ID")
        found = set()
        # Bound argv even for large PRs. ls-tree does not recurse into unrelated directories.
        for i in range(0, len(paths), 256):
            result = self._git_process("ls-tree", "--full-tree", "-z", sha, "--", *paths[i:i + 256], timeout=5)
            if result.returncode:
                raise CheckoutError("could not read paths from a pinned commit")
            for entry in result.stdout.split("\0"):
                meta, _, path = entry.partition("\t")
                if " blob " in meta:
                    found.add(path)
        return found.intersection(paths)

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

    def pull_merges_cleanly(self, pr: PullRequest, trusted_ref: str) -> bool | None:
        """Verify the immutable pair, throttling fetches while its objects are missing."""
        pair = (pr.base_sha, pr.head_sha)
        result = self.merges_cleanly(*pair)
        if result is not None or not all(_COMMIT_ID.fullmatch(sha) for sha in pair):
            return result
        key = (pr.number, *pair)
        retry_at = self._merge_fetch_retry_at.get(key)
        if retry_at is not None and monotonic() < retry_at:
            return None
        try:
            for sha in pair:
                self._git("cat-file", "-e", f"{sha}^{{commit}}")
        except CheckoutError:
            try:
                self.fetch(pr.number, pr.base_ref, trusted_ref)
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
    "checkout_slot": Effect(
        EffectSignature(("slot", "commit"), "workspace", "prepare_checkout", "slot", frozenset({"host_workspace"})),
        lambda checkout, slot, commit: checkout.prepare_slot(slot, commit),
    ),
})
