"""A watch's own clone and its reusable review worktrees.

The clone belongs to Firestorm, so a review never touches a person's checkout.
Each slot is one fixed worktree path: Bazel keys its output base on that path,
so the second review in a slot starts warm.
"""

from __future__ import annotations

import os
import re
import shutil
import stat
import subprocess
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from firestorm.watch.forgejo import PullRequest

_COMMIT_ID = re.compile(r"(?:[a-f0-9]{40}|[a-f0-9]{64})")
_MERGE_CACHE_SIZE = 512


def legacy_refresh_branch(ref: str) -> bool:
    """Recognize obsolete merge-refresh branches in any repository namespace."""
    return ref.rpartition("/")[2].startswith("firestorm-refresh-")


class CheckoutError(RuntimeError):
    pass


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


class ReviewCheckout:
    def __init__(self, root: Path, clone_url: str, *, timeout: float = 1800) -> None:
        self.root = root
        self.repo = root / "repo.git"
        self.clone_url = clone_url
        self.timeout = timeout
        self._merge_checks: dict[tuple[str, str], bool] = {}
        self._merge_fetches: dict[tuple[int, str, str], None] = {}

    def _git_process(
        self, *args: str, cwd: Path | None = None, index: Path | None = None, skip_lfs: bool = False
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
                text=True,
                capture_output=True,
                timeout=self.timeout,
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

    def merges_cleanly(self, base_sha: str, head_sha: str) -> bool | None:
        """Check exact commits in the mirror without changing a ref, index, or worktree."""
        pair = (base_sha, head_sha)
        if pair in self._merge_checks:
            return self._merge_checks[pair]
        if not all(_COMMIT_ID.fullmatch(sha) for sha in pair):
            return None
        # The quiet command can return 1 for a missing commit as well as a conflict.
        if self.local_pull(head_sha, base_sha) is None:
            return None
        try:
            result = self._git_process("merge-tree", "--write-tree", "--quiet", base_sha, head_sha)
        except CheckoutError:
            return None
        if result.returncode not in (0, 1):
            return None
        clean = result.returncode == 0
        if len(self._merge_checks) >= _MERGE_CACHE_SIZE:
            self._merge_checks.pop(next(iter(self._merge_checks)))
        self._merge_checks[pair] = clean
        return clean

    def pull_merges_cleanly(self, pr: PullRequest, trusted_ref: str) -> bool | None:
        """Fetch missing objects once and verify the immutable pair the forge reported."""
        pair = (pr.base_sha, pr.head_sha)
        result = self.merges_cleanly(*pair)
        if result is not None or not all(_COMMIT_ID.fullmatch(sha) for sha in pair):
            return result
        key = (pr.number, *pair)
        if key in self._merge_fetches:
            return None
        try:
            for sha in pair:
                self._git("cat-file", "-e", f"{sha}^{{commit}}")
        except CheckoutError:
            if len(self._merge_fetches) >= _MERGE_CACHE_SIZE:
                self._merge_fetches.pop(next(iter(self._merge_fetches)))
            self._merge_fetches[key] = None
            try:
                self.fetch(pr.number, pr.base_ref, trusted_ref)
            except CheckoutError:
                return None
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

    def show(self, sha: str, path: str) -> str:
        """One file as it stands at a commit. Raises CheckoutError where it does not exist."""
        return self._git("show", f"{sha}:{path}")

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
        """Forget a local branch an earlier attempt left. A slot an earlier activation left
        on that branch is detached first: every worktree of this clone is one of its slots,
        and the next activation in it resets it anyway."""
        try:
            self._git("show-ref", "--verify", "--quiet", f"refs/heads/{name}")
        except CheckoutError:
            return
        worktree = None
        for line in self._git("worktree", "list", "--porcelain").splitlines():
            if line.startswith("worktree "):
                worktree = Path(line[len("worktree ") :])
            elif line == f"branch refs/heads/{name}" and worktree is not None:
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

        if path.exists() or path.is_symlink():
            shutil.rmtree(path, onexc=writable)
        if (self.repo / "HEAD").is_file():
            self._git("worktree", "prune")

    def checkout_session(self, path: Path, branch: str, sha: str) -> Path:
        """Start a conversation on its own branch or recover its worktree with its edits intact."""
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
        if self._git("symbolic-ref", "--quiet", "--short", "HEAD", cwd=path) != branch:
            raise CheckoutError(f"conversation worktree is no longer on {branch}")
        return path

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
