"""Host orchestration for opt-in rebases and restacks."""

from __future__ import annotations

import json
import logging
import re
import shlex
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.error import URLError

import jinja2
from starlark import StarlarkError

from firestorm.bundles.binding import target_scope
from firestorm.bundles.follow import AMBIENT, FollowDecision, SupervisorFollow
from firestorm.bundles.runtime import RuleError
from firestorm.envelopes import pull_cause
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import ForgejoError, PullRequest, Review
from firestorm.plugins.git import CheckoutError, Fetched, GitRebase, legacy_refresh_branch
from firestorm.watch.config import WatchConfig, human_gated_ref
from firestorm.watch.mend_policy import REBASE, PendingRebase
from firestorm.watch.policy import hold, scope
from firestorm.watch.pull_checkout import fetch_pull, pull_merges_cleanly

log = logging.getLogger(__name__)

SHA = re.compile(r"[a-f0-9]{40}")

#: The resolver's prompt, packaged like every other agent's.
_PROMPT = jinja2.Environment(
    undefined=jinja2.StrictUndefined, autoescape=False, keep_trailing_newline=True
).from_string(files("firestorm").joinpath("templates", "prompts", "rebase.md.j2").read_text())


@dataclass(frozen=True)
class AutoRebaseResult:
    outcome: str
    detail: str
    head_sha: str | None = None
    handoff: dict[str, Any] | None = None


class RebaseRefused(CheckoutError):
    """A write fence denied a replay after its claim was acquired."""


class ReplayPublicationDeferred(RebaseRefused):
    """Publication did not start a push; the exact pair can be tried again."""


class ReplaySnapshotChanged(RebaseRefused):
    """The previously selected head/base snapshot no longer exists."""


class ReplayPushUnconfirmed(CheckoutError):
    """A push started, but we cannot use the selecting snapshot again this sweep."""


ReauthorizeReplay = Callable[[PullRequest, list[PullRequest]], Callable[[], None]]


def _approval(pr: PullRequest, reviews: list[Review], login: str) -> Review | None:
    """Do not resurrect a prior approval behind a newer negative, unknown, or dismissed one."""
    latest = max(
        (review for review in reviews if review.user == login and review.state != "COMMENT"),
        key=lambda review: (review.submitted_at, review.id),
        default=None,
    )
    if (
        latest
        and latest.id > 0
        and latest.user != pr.author
        and latest.state == "APPROVED"
        and not latest.dismissed
        and latest.stale is False
    ):
        return latest
    return None


def _pins(pr: PullRequest) -> tuple[Any, ...]:
    return pr.number, pr.head_repo, pr.head_ref, pr.head_sha, pr.base_repo, pr.base_ref, pr.base_sha


def shares_open_branch(pr: PullRequest, pulls: list[PullRequest]) -> bool:
    """Would rewriting this head also change or unstack another open PR?"""
    head = (pr.head_repo, pr.head_ref)
    return any(
        other.number != pr.number and head in ((other.head_repo, other.head_ref), (other.base_repo, other.base_ref))
        for other in pulls
    )


class HostAutoRebase:
    """One plain Git replay per pinned integration PR snapshot, before review or repair."""

    def __init__(self, review: Any) -> None:
        self.review = review

    def eligible(self, pr: PullRequest, protected: set[str], now: datetime) -> bool:
        config = self.review.config
        return (
            not config.dry_run
            and pr.state == "open"
            and not pr.merged
            and not pr.wip
            and pr.head_repo == pr.base_repo == config.repo
            and pr.base_ref in config.auto_rebase_bases
            and pr.base_ref in config.auto_merge_bases
            and not human_gated_ref(pr.base_ref, config.trusted_ref)
            and bool(pr.head_ref)
            and not pr.head_ref.startswith("refs/")
            and not human_gated_ref(pr.head_ref, config.trusted_ref)
            and pr.head_ref != pr.base_ref
            and pr.head_ref not in {ref.removeprefix("refs/heads/") for ref in config.auto_merge_bases}
            and pr.head_ref not in protected
            and not legacy_refresh_branch(pr.head_ref)
            and bool(SHA.fullmatch(pr.head_sha) and SHA.fullmatch(pr.base_sha))
            and pr.head_sha != pr.base_sha
            and not self.review.cases.pull_held(config.repo_key, pr.number)
            and not hold(pr, now=now, policy=config.policy)[1]
        )

    def publication_blocks_review(self, pr: PullRequest) -> bool:
        """A PR ref can lag a direct push; reconcile against the actual branch."""
        review = self.review
        if pr.head_repo != review.config.repo:
            return False
        attempt = review.service.store.q.auto_rebase_push_for_head(
            repo=review.config.repo_key, pr=pr.number, head_sha=pr.head_sha,
        )
        if attempt is None:
            return False
        if not attempt.finished_at:
            return True  # The push may still be in flight (or its worker crashed).
        try:
            return review.checkout.remote_branch(pr.head_ref) != pr.head_sha
        except (CheckoutError, OSError):
            return True  # No actual ref observation to clear the fence for this poll.

    def replay(
        self, pr: PullRequest, protected: set[str], now: datetime, *,
        carry_approval: bool, reauthorize: ReauthorizeReplay,
    ) -> AutoRebaseResult:
        if not self.eligible(pr, protected, now) or self._active_repair(pr.head_ref):
            return AutoRebaseResult("refused", "No host authority to rewrite this head")
        return self._apply(pr, protected, now, carry_approval=carry_approval, reauthorize=reauthorize)

    def _apply(
        self, pr: PullRequest, protected: set[str], now: datetime, *,
        carry_approval: bool = False, reauthorize: ReauthorizeReplay | None = None,
    ) -> AutoRebaseResult:
        store, config = self.review.service.store, self.review.config
        # Claims are repo-wide, so two opted-in watches cannot both try the same snapshot.
        with store.db:
            claims = store.q.claim_auto_rebase(
                repo=config.repo_key,
                watch_id=config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_sha=pr.base_sha,
                at=now.isoformat(),
            )
            if not claims:
                return AutoRebaseResult("already_claimed", "A replay already claimed this head and base")
            [row] = claims
            store.q.set_auto_rebase_feed_base(id=row.id, base_ref=pr.base_ref)
        try:
            result = (
                self._run(pr, protected, now)
                if reauthorize is None  # TaskCatchUp supplies its own publication protocol.
                else self._run(pr, protected, now, carry_approval=carry_approval, reauthorize=reauthorize, claim_id=row.id)
            )
        except ForgejoError as exc:
            # Leave authenticated remote response bodies out of the public event feed.
            status = f" (HTTP {exc.status})" if exc.status else ""
            result = AutoRebaseResult("failed", f"Forgejo could not verify the pull or branches{status}")
        except ReplayPublicationDeferred as exc:
            result = AutoRebaseResult("deferred", str(exc))
        except ReplaySnapshotChanged as exc:
            result = AutoRebaseResult("snapshot_changed", str(exc))
        except RebaseRefused as exc:
            result = AutoRebaseResult("refused", str(exc))
        except ReplayPushUnconfirmed as exc:
            result = AutoRebaseResult("push_unconfirmed", str(exc))
        except (CheckoutError, OSError, ValueError) as exc:
            result = AutoRebaseResult("failed", str(exc)[:400])
        durable_outcome = {
            "refused": "failed", "push_unconfirmed": "failed", "snapshot_changed": "failed", "deferred": "noop",
        }.get(result.outcome, result.outcome)
        with store.db:
            store.q.finish_auto_rebase(
                id=row.id,
                at=now.isoformat(),
                outcome=durable_outcome,
                detail=result.detail,
                new_head_sha=result.head_sha,
            )
            if result.handoff:
                store.q.put_auto_rebase_review_handoff(id=row.id, handoff=json.dumps(result.handoff))
        return result

    def _handoff_scope(self, pr: PullRequest, protected: set[str], now: datetime) -> bool:
        review = self.review
        bound = review.service.bound
        target = bound.target or {}
        # A custom flow owns its own dispatch. Acceptance certifies a delivery,
        # not just a patch; its workflow must run on the new snapshot as usual.
        if review.workflows.requires_acceptance() or (
            bound.rule_workflow and target.get("implementation") and not target.get("adapter")
        ):
            return False
        return (
            self.eligible(pr, protected, now)
            and scope(
                pr,
                now=now,
                policy=review.config.policy,
                chart=bound.review.turns.scope_chart,
            )
            is None
        )

    def _prove_handoff(
        self,
        pr: PullRequest,
        protected: set[str],
        now: datetime,
        git: GitRebase,
        fork: str,
        candidate: str,
    ) -> dict[str, Any] | None:
        review = self.review
        if not self._handoff_scope(pr, protected, now):
            return None
        reviews = review.forgejo.reviews(pr.number)
        approval = _approval(pr, reviews, review.config.login)
        if not approval or approval.commit_id != pr.head_sha:
            return None
        if not (source := review.workflows.approval_snapshot(pr, approval, reviews)):
            return None
        source_id, reviewed_base, reviewed_fork = source
        if (
            not SHA.fullmatch(reviewed_base)
            or (reviewed_fork is not None and reviewed_fork != fork)
            or git.run("merge-base", "--all", reviewed_base, pr.head_sha).splitlines() != [fork]
            or git.run("merge-base", "--all", reviewed_base, pr.base_sha).splitlines() != [reviewed_base]
            or not git.review_patch_preserved(fork, pr.head_sha, pr.base_sha, candidate)
        ):
            return None
        return {
            "proof": "exact-tree-deltas-v1",
            "source_review": approval.id,
            "reviewer": approval.user,
            "source_snapshot": source_id,
            "reviewed_base": reviewed_base,
            "patch_base": fork,
            "head_ref": pr.head_ref,
            "base_ref": pr.base_ref,
        }

    def carried_approval(
        self, pr: PullRequest, protected: set[str], now: datetime, *, landing: bool = False,
    ) -> str | None:
        """Return auditable native evidence for exactly the published output snapshot."""
        review = self.review
        if pr.base_ref not in review.config.auto_rebase_bases or not self._handoff_scope(pr, protected, now):
            return None
        rows = list(
            review.cases.q.auto_rebase_review_handoffs(
                repo=review.config.repo_key,
                watch_id=review.config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_sha=pr.base_sha,
            )
        )
        if len(rows) != 1:
            return None
        [row] = rows
        receipt = json.loads(row.approval_handoff_json)
        if (receipt.get("proof"), receipt.get("head_ref"), receipt.get("base_ref"), receipt.get("reviewer")) != (
            "exact-tree-deltas-v1",
            pr.head_ref,
            pr.base_ref,
            review.config.login,
        ):
            return None
        try:
            live = review.forgejo.pull(pr.number)
            if _pins(live) != _pins(pr) or not self._handoff_scope(live, protected, now):
                return None
            approval = _approval(live, review.forgejo.reviews(pr.number), review.config.login)
            if not approval or (approval.id, approval.commit_id) != (receipt["source_review"], row.head_sha):
                return None
            live = review.forgejo.pull(pr.number)
            if _pins(live) != _pins(pr) or not self._handoff_scope(live, protected, now):
                return None
            # A PR observation can lag the actual ref. The merge API cannot pin this base.
            if landing and review.forgejo.branch_head(pr.base_ref) != pr.base_sha:
                return None
        except ForgejoError:
            return None
        return f"Approval #{approval.id} at {row.head_sha[:10]} preserved by host rebase #{row.id} (exact tree deltas)"

    def _validate_replay(
        self, pr: PullRequest, protected: set[str], now: datetime, git: GitRebase, merge_base: str, candidate: str,
    ) -> dict[str, Any] | None:
        try:
            return self._prove_handoff(pr, protected, now, git, merge_base, candidate)
        except (CheckoutError, ForgejoError, ValueError) as exc:
            log.debug("optional review handoff proof unavailable for #%s: %s", pr.number, type(exc).__name__)
            return None

    def _active_repair(self, branch: str) -> bool:
        return bool(
            self.review.service.web_store.q.active_repair_on_branch(repo=self.review.config.repo_key, branch=branch)
        )

    @contextmanager
    def _publication(self, pr: PullRequest, protected: set[str]) -> Iterator[PullRequest]:
        yield self._replay_read(lambda: self.review.forgejo.pull(pr.number))

    def _check_publication(self, live: PullRequest, protected: set[str], now: datetime) -> None:
        config = self.review.config
        if live.state == "open" and not live.merged and (
            live.wip or self.review.cases.pull_held(config.repo_key, live.number) or hold(live, now=now, policy=config.policy)[1]
        ):
            raise ReplayPublicationDeferred("the pull is draft or held")
        if not self.eligible(live, protected, now):
            raise RebaseRefused("rewrite eligibility changed before publication")
        if self.review._review_scope(live, now, phase="replay_scope") is not None:
            raise ReplayPublicationDeferred("the pull is outside review scope at publication")

    @staticmethod
    def _replay_read[T](read: Callable[[], T]) -> T:
        """Defer only transient failures from read-only calls before publication."""
        try:
            return read()
        except ForgejoError as exc:
            cause = exc.__cause__
            if isinstance(cause, URLError):
                cause = cause.reason
            if exc.status in (408, 429, 500, 502, 503, 504) or (
                exc.status is None and isinstance(cause, (TimeoutError, ConnectionError))
            ):
                raise ReplayPublicationDeferred("Forgejo observations were temporarily unavailable before push") from exc
            raise

    def _fence_before_push(self, live: PullRequest, protected: set[str]) -> None:
        forge = self.review.forgejo
        if self._replay_read(lambda: forge.branch_head(live.base_ref)) != live.base_sha:
            raise ReplaySnapshotChanged("head or base moved before publication")
        if shares_open_branch(live, self._replay_read(forge.open_pulls)):
            raise RebaseRefused("the branch is shared with another open pull")
        if self._replay_read(lambda: forge.writable_branch_head(live.head_ref)) != live.head_sha:
            raise RebaseRefused("head is protected, non-writable or no longer current")

    def _run(
        self, pr: PullRequest, protected: set[str], now: datetime, *,
        carry_approval: bool = False, reauthorize: ReauthorizeReplay | None = None,
        claim_id: int | None = None,
    ) -> AutoRebaseResult:
        config, checkout, forge = self.review.config, self.review.checkout, self.review.forgejo
        if not self.review.token:
            raise CheckoutError("no Forgejo push credential")
        account = {
            "token": self.review.token,
            "host": config.forgejo_url,
            "repo": config.repo,
            "user": config.login,
            "name": config.author_name or config.login,
            "email": config.author_email or f"{config.login}@users.noreply",
        }
        url = f"{config.forgejo_url.rstrip('/')}/{config.repo}.git"
        branch, target = f"refs/heads/{pr.head_ref}", f"refs/heads/{pr.base_ref}"
        checkout.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Both the new commits and the worktree administrative data belong to the scratch
        # repo. TemporaryDirectory removes both, even when fetch, checkout or abort fails.
        with TemporaryDirectory(prefix="auto-rebase-", dir=checkout.root) as scratch:
            root = Path(scratch)
            bare, worktree = root / "repo.git", root / "head"
            GitRebase(root, account, isolated=True).run("init", "--bare", "--template=", str(bare))
            repo = GitRebase(bare, account, isolated=True)
            repo.run("check-ref-format", branch)
            repo.run("check-ref-format", target)
            # Reuse objects already in the watch's mirror, without writing to it or
            # registering a linked worktree there. Fetch only the two pinned branches.
            objects = checkout.repo.resolve() / "objects"
            if objects.is_dir():
                (bare / "objects/info/alternates").write_text(f"{objects}\n")
            repo.run(
                "fetch",
                "--no-tags",
                "--no-recurse-submodules",
                "--no-auto-maintenance",
                url,
                f"{branch}:refs/heads/pr-head",
                f"{target}:refs/heads/pr-base",
                credentials=account,
            )
            if repo.run("rev-parse", "pr-head", "pr-base").splitlines() != [pr.head_sha, pr.base_sha]:
                raise CheckoutError("head or base moved before rebasing")
            common = repo.run("merge-base", "--all", pr.base_sha, pr.head_sha).splitlines()
            if common == [pr.base_sha]:
                return AutoRebaseResult("noop", "head already contains base")
            if len(common) != 1:
                raise CheckoutError("pull request has no unique merge base")
            # The base may already have advanced before the PR opened.
            [merge_base] = common
            if repo.run("rev-list", "--merges", "-1", f"{merge_base}..{pr.head_sha}").strip():
                raise CheckoutError("head has merge commits; a linear replay could drop changes")
            if self._replay_read(lambda: forge.writable_branch_head(pr.head_ref)) != pr.head_sha:
                raise RebaseRefused("head is protected, non-writable or no longer current")
            repo.run("worktree", "add", "--detach", str(worktree), pr.head_sha)
            git = GitRebase(worktree, account, isolated=True)
            if git.run("status", "--porcelain").strip():
                raise CheckoutError("disposable worktree is dirty before rebasing")
            # Replaying the same pinned history does not depend on the host clock.
            stamps = repo.run("show", "--no-patch", "--format=%ct", pr.base_sha, pr.head_sha).split()
            try:
                candidate = git.replay_detached(
                    pr.base_sha, merge_base, pr.head_sha, committer_date=f"@{max(map(int, stamps))} +0000"
                )
            except CheckoutError:
                if not git.run("ls-files", "--unmerged").strip():
                    raise
                git.run("rebase", "--abort")
                return AutoRebaseResult("conflict", "Git rebase stopped on unresolved paths")
            if git.run("status", "--porcelain").strip():
                raise CheckoutError("disposable worktree is dirty after rebasing")
            git.run("merge-base", "--is-ancestor", pr.base_sha, candidate)
            if candidate == pr.head_sha or not git.paths(pr.base_sha, candidate):
                return AutoRebaseResult("noop", "rebase did not produce a new head with pull request changes")
            handoff = None
            if reauthorize is None or carry_approval:
                handoff = self._validate_replay(pr, protected, now, git, merge_base, candidate)
            with self._publication(pr, protected) as live:
                if _pins(live) != _pins(pr):
                    raise ReplaySnapshotChanged("head or base moved before publication")
                self._check_publication(live, protected, now)
                verify_evidence = None
                if reauthorize is not None:
                    opened = self._replay_read(forge.open_pulls)
                    try:
                        verify_evidence = self._replay_read(lambda: reauthorize(live, opened))
                    except (RuleError, StarlarkError, ValueError) as exc:
                        raise RebaseRefused("the pinned replay policy could not authorize publication") from exc
                self._fence_before_push(live, protected)
                if verify_evidence is not None:
                    self._replay_read(verify_evidence)
                    # The Git lease fences the ref, not Forgejo metadata such as consent.
                    current = self._replay_read(lambda: forge.pull(pr.number))
                    if _pins(current) != _pins(live):
                        raise ReplaySnapshotChanged("head or base moved before publication")
                    _, current_protected, restacks = self.review._managed_scope()
                    self._check_publication(current, current_protected, now)
                    if self.review._awaiting_rebase(current, restacks, managed=False):
                        raise ReplayPublicationDeferred("the pinned replay policy declined publication")
                    if current != live:
                        raise ReplayPublicationDeferred("the pull changed during replay reauthorization")
                # Repair activation and this synchronous publication run in the dispatcher.
                if self._active_repair(pr.head_ref):
                    raise RebaseRefused("an active repair took ownership of the branch before publication")
                if claim_id is not None:
                    # Commit the write fence before Git can change the branch, even if the worker dies.
                    store = self.review.service.store
                    with store.db:
                        store.q.mark_auto_rebase_push_started(id=claim_id)
                try:
                    pushed = git.run(
                        "push", "--porcelain", "--no-verify",
                        f"--force-with-lease={branch}:{pr.head_sha}", url, f"{candidate}:{branch}",
                        credentials=account,
                    )
                except (CheckoutError, ForgejoError, OSError, ValueError) as exc:
                    if reauthorize is None:
                        raise  # TaskCatchUp has its own effect completion protocol.
                    raise ReplayPushUnconfirmed("Git could not confirm replay publication") from exc
            # Git can exit zero without checking the lease if another pusher has
            # already written the exact deterministic output. That is not our push.
            if not any(line.startswith(f"+\t{candidate}:{branch}\t") for line in pushed.splitlines()):
                return AutoRebaseResult("rebased", "Git did not report a forced ref update; no review handoff", candidate)
        return AutoRebaseResult("rebased", "Git replayed the head onto the pinned base", candidate, handoff)


class TaskCatchUp(HostAutoRebase):
    """Reuse the isolated Git replay and repo-wide claim with the task author's credential."""

    _HOLD = "firestorm:catch-up"

    def __init__(
        self,
        tasks: Any,
        authorize_publication: Callable[[PullRequest], bool],
        *,
        verify_evidence: Callable[[PullRequest], None] | None = None,
    ) -> None:
        super().__init__(tasks)
        self.authorize_publication = authorize_publication
        self.verify_evidence = verify_evidence

    def _fence_before_push(self, live: PullRequest, protected: set[str]) -> None:
        if (verify_evidence := self.verify_evidence) is not None:
            self._replay_read(lambda: verify_evidence(live))
        super()._fence_before_push(live, protected)
        # The lease pins the head ref, not the pull's labels or local ownership.
        # Refresh after the evidence reads, which can overlap a human hold.
        current = self._held_pull(live)
        if refusal := self._write_refusal(current, protected):
            raise refusal

    def replay_topic(
        self,
        pr: PullRequest,
        protected: set[str],
        pulls: list[PullRequest],
        now: datetime,
    ) -> AutoRebaseResult:
        if refusal := self._write_refusal(pr, protected):
            return AutoRebaseResult("refused", str(refusal))
        if shares_open_branch(pr, pulls):
            return AutoRebaseResult("refused", "the branch is shared with another open pull")
        if self._active_repair(pr.head_ref):
            return AutoRebaseResult("refused", "an active repair owns the branch")
        return self._apply(pr, protected, now)

    def _write_refusal(self, pr: PullRequest, protected: set[str]) -> RebaseRefused | None:
        """Enforce authority and exclusive access, not the reasons to request a replay."""
        tasks = self.review
        config, service = tasks.config, tasks.service
        target = service.bound.target if service.bound else None
        if config.id not in (target or {}).get("attr", {}).get("catch_up_jobs", []):
            return RebaseRefused("the job has no supervised catch-up grant")
        if (
            not config.enabled
            or config.dry_run
            or not (config.rebase and config.rebase.automatic)
            or not ATTACHMENT_POLICY.allows("topic_catch_up", config.minions)
            or not tasks.token
        ):
            return RebaseRefused("the job has no active topic rewrite capability")
        owner = service.web_store.q.pr_owner(repo=config.repo_key, pr_number=pr.number)
        if not owner or (owner.state, owner.owner_job_id, owner.head_ref, owner.base_ref) != (
            "open",
            config.id,
            pr.head_ref,
            pr.base_ref,
        ):
            return RebaseRefused("the job does not own these pull refs")
        if (
            not _supervisor_rewrite_scope(config, pr)
            or pr.base_ref != config.trusted_ref
            or human_gated_ref(pr.head_ref, config.trusted_ref)
            or not config.policy.branch_prefix
            or not pr.head_ref.startswith(config.policy.branch_prefix)
            or pr.head_ref in protected
        ):
            return RebaseRefused("the topic or base ref is outside the job's rewrite authority")
        if not (SHA.fullmatch(pr.head_sha) and SHA.fullmatch(pr.base_sha) and SHA.fullmatch(pr.merge_base or "")):
            return RebaseRefused("the topic snapshot has incomplete Git pins")
        if tasks.rebases.pending(pr.number) or any(
            case.pr == pr.number or case.branch == pr.head_ref for case in tasks.running()
        ):
            return RebaseRefused("the topic is busy")
        if pr.wip or pr.labels or service.store.pull_held(config.repo_key, pr.number):
            return ReplayPublicationDeferred("the pull is draft or held")
        return None

    def _check_publication(self, live: PullRequest, protected: set[str], now: datetime) -> None:
        if refusal := self._write_refusal(live, protected):
            raise refusal

    def _validate_replay(
        self, pr: PullRequest, protected: set[str], now: datetime, git: GitRebase, merge_base: str, candidate: str,
    ) -> None:
        # A topic refresh must reproduce the exact clean merge tree. No approval or CI transfer.
        if merge_base != pr.merge_base or git.run("merge-tree", "--write-tree", "--no-messages", pr.base_sha, pr.head_sha).strip() != (
            git.run("rev-parse", f"{candidate}^{{tree}}").strip()
        ):
            raise RebaseRefused("topic replay differs from the clean merge tree")

    @contextmanager
    def _publication(self, pr: PullRequest, protected: set[str]) -> Iterator[PullRequest]:
        # The local dispatcher lease is invisible to external reviewers. Acquire
        # the visible hold only for the push, never for candidate preparation or CI.
        forge = self.review.forgejo
        # Forgejo's add-label is idempotent and cannot prove acquisition of
        # a shared label. Only this host effect writes its reserved marker.
        live = self._replay_read(lambda: forge.pull(pr.number))
        self._require_topic_pins(pr, live)
        if refusal := self._write_refusal(live, protected):
            raise refusal
        try:
            authorized = self._replay_read(lambda: self.authorize_publication(live))
        except StarlarkError as exc:
            raise RebaseRefused("the pinned publication decision could not be evaluated") from exc
        if not authorized:
            raise ReplayPublicationDeferred("the pinned replay policy declined publication")
        # Resolve the marker separately so a failed GET cannot be confused with an uncertain POST.
        hold_id = self._replay_read(lambda: forge.label_id(self._HOLD))
        forge.add_label(pr.number, hold_id)
        deferred = False
        try:
            yield self._held_pull(pr)
        except ReplayPublicationDeferred:
            deferred = True
            raise
        finally:
            try:
                forge.remove_label(pr.number, hold_id)
            except ForgejoError:
                if deferred:
                    # Uncertain cleanup makes even a pre-push deferral non-retryable.
                    raise
                # A confirmed push is still a push. Never retry it as a cleanup action.
                log.error("%s could not release %s on #%s after catch-up", self.review.config.id, self._HOLD, pr.number)

    def _held_pull(self, expected: PullRequest) -> PullRequest:
        live = self._replay_read(lambda: self.review.forgejo.pull(expected.number))
        self._require_topic_pins(expected, live)
        if self._HOLD not in live.labels:
            raise RebaseRefused("could not verify the topic hold before publication")
        return replace(live, labels=tuple(name for name in live.labels if name != self._HOLD))

    @staticmethod
    def _require_topic_pins(expected: PullRequest, live: PullRequest) -> None:
        if _pins(live) != _pins(expected) or live.merge_base != expected.merge_base:
            raise RebaseRefused("the pull pins changed during topic replay")


def supervisor_rebase_allowed(config: WatchConfig, pr: PullRequest) -> bool:
    return not pr.wip and _supervisor_rewrite_scope(config, pr)


def _supervisor_rewrite_scope(config: WatchConfig, pr: PullRequest) -> bool:
    prefix = config.policy.branch_prefix
    namespace = prefix.rpartition("/")[0] + "/" if "/" in prefix else prefix
    return (
        pr.state == "open"
        and not pr.merged
        and pr.author == config.login
        and pr.head_repo == pr.base_repo == config.repo
        and pr.head_ref != pr.base_ref
        and pr.head_ref != config.trusted_ref
        and not legacy_refresh_branch(pr.head_ref)
        and pr.head_ref.startswith(namespace)
        and ".." not in pr.head_ref
        and "//" not in pr.head_ref
        and bool(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]+", pr.head_ref))
    )


class Rebasing:
    def __init__(self, mending: Any) -> None:
        self.mending = mending
        self.service = mending.service
        self.store = self.service.store
        self.report = lambda _message, _now: None
        self._forks: dict[int, tuple[tuple[str, str, str], str]] = {}
        self._observed: dict[str, str] = {}

    def follow(
        self, stage: str, now: datetime, pull: PullRequest | tuple[int, str] | None = None, **observations: Any
    ) -> FollowDecision:
        bound = self.service.bound
        target = bound.target or {}
        if getattr(self, "_follow_bound", None) is not bound:
            self._follow = SupervisorFollow(bound.bundle, target, bound.rebase_conflict_phase, bound.manifest_id)
            self._follow_bound = bound
        facts = {"stage": stage, **observations}
        decision, calls = self._follow.decide(facts)
        number, revision = pull if isinstance(pull, tuple) else (pull.number, pull.head_sha) if pull else (None, "")
        self.store.record_decision(
            self.mending.config.id,
            f"pr:{number}" if number is not None else "supervisor",
            revision,
            self._follow.trace(facts, decision, calls),
            now,
            phase=observations["kind"] if stage == AMBIENT else stage,
            decision_slot=AMBIENT if stage == AMBIENT else "follow",
            invoked_from=target.get("invoked_from"),
            target_scope=target_scope(target),
        )
        return decision

    def intake(
        self,
        pr: PullRequest,
        now: datetime,
        *,
        lane: str,
        span: int | None,
        requested: bool = False,
        approved: bool = False,
        held: bool = False,
        busy: bool = False,
        clean: bool | None = None,
    ) -> bool:
        grant = self.mending.config.rebase
        automatic = bool(grant and grant.automatic)
        eligible = self.allowed(pr) and bool(SHA.fullmatch(pr.head_sha) and SHA.fullmatch(pr.base_sha))
        authorized = eligible and grant is not None and (automatic or requested)
        conflict = clean is False if clean is not None else authorized and self.has_conflict(pr)
        selected = self.follow(
            "intake", now, pr,
            lane=lane,
            span=span,
            pr=pr.number,
            head_sha=pr.head_sha,
            base_sha=pr.base_sha,
            enabled=grant is not None,
            automatic=automatic,
            eligible=eligible,
            requested=requested,
            approved=approved,
            held=held,
            busy=busy,
            tracked=self.tracked_state(pr),
            conflict=conflict,
            rewritten=authorized and self.rewritten(pr, now),
        )
        return selected.requests("offer_restack") and authorized

    def supersede(self, pr: PullRequest, now: datetime) -> None:
        """Retire only unstarted operations whose input snapshot is no longer current."""
        if not self.mending.config.rebase or not SHA.fullmatch(pr.head_sha) or not SHA.fullmatch(pr.base_sha):
            return
        for row in self.store.q.pending_rebases(watch_id=self.mending.config.id).fetchall():
            if (
                row.pr == pr.number
                and row.state == "pending"
                and (row.head_sha, row.base_sha) != (pr.head_sha, pr.base_sha)
            ):
                self.finish(row, "stale", "head or base moved before the rebase", now)

    def observe(self, branch: str, sha: str, now: datetime) -> None:
        if branch and SHA.fullmatch(sha) and self._observed.get(branch) != sha:
            with self.store.db:
                self.store.q.observe_branch_tip(
                    repo_key=self.mending.config.repo_key, branch=branch, sha=sha, seen_at=now.isoformat()
                )
            self._observed[branch] = sha

    def known_tips(self, pr: PullRequest) -> set[str]:
        config = self.mending.config
        return {
            row.sha
            for row in self.store.q.known_branch_tips(
                repo_key=config.repo_key, watch_id=config.id, branch=pr.base_ref, pr=pr.number
            ).fetchall()
            if SHA.fullmatch(row.sha)
        }

    def with_fork(self, pr: PullRequest, fetched: Fetched, now: datetime) -> Fetched:
        self.observe(pr.head_ref, fetched.head_sha, now)
        self.observe(pr.base_ref, fetched.base_sha, now)
        tips = self.known_tips(pr)
        fork = self.mending.checkout.fork_point(fetched, tips) if tips - {fetched.base_sha} else fetched.merge_base
        return replace(fetched, fork_sha=fork)

    def rewritten(self, pr: PullRequest, now: datetime, *, fetched: Fetched | None = None) -> bool:
        """Read the fork once per head/base pair, fetching when the mirror has yet to see it."""
        key = (pr.head_sha, pr.base_ref, pr.base_sha)
        if pr.number in self._forks and self._forks[pr.number][0] == key:
            return bool(self._forks[pr.number][1])
        if not SHA.fullmatch(pr.base_sha) or not SHA.fullmatch(pr.head_sha):
            return False
        tips = self.known_tips(pr) - {pr.base_sha}
        if not tips:
            return False
        fetched = fetched or self.mending.checkout.local_pull(pr.head_sha, pr.base_sha)
        if fetched is None:
            config = self.mending.config
            try:
                fetched = fetch_pull(self.mending.checkout, pr, config.trusted_ref)
            except CheckoutError:
                return False
        if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
            return False
        fork = self.mending.checkout.fork_point(fetched, tips)
        # A known ancestor already in the new base can still differ from a chosen
        # merge-base in a criss-cross history.
        orphan = fork != fetched.merge_base and self.mending.checkout.merge_base(fork, fetched.base_sha) != fork
        self._forks[pr.number] = (key, fork if orphan else "")
        return orphan

    def tracked_state(self, pr: PullRequest) -> str | None:
        row = self.store.q.rebase_at_head(
            watch_id=self.mending.config.id, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha
        )
        return row.state if row is not None else None

    def has_conflict(self, pr: PullRequest) -> bool:
        return (
            not pr.mergeable and pull_merges_cleanly(self.mending.checkout, pr, self.mending.config.trusted_ref) is False
        )

    def legacy_catch_up_restack(self, pr: PullRequest, now: datetime) -> bool:
        """Preserve the eligibility projection for pre-phased catch-up pins."""
        policy = self.mending.config.rebase
        return bool(
            policy
            and policy.automatic
            and self.allowed(pr)
            and SHA.fullmatch(pr.head_sha)
            and SHA.fullmatch(pr.base_sha)
            and (self.has_conflict(pr) or self.rewritten(pr, now))
        )

    def remember(self, span: int, pr: PullRequest, base: str, now: datetime, *, requested: bool = False) -> Any:
        key = dict(watch_id=self.mending.config.id, pr=pr.number, head_sha=pr.head_sha, base_sha=base)
        if not SHA.fullmatch(pr.head_sha) or not SHA.fullmatch(base):
            raise ValueError("rebase needs full head and base commits")
        with self.store.db:
            self.store.q.remember_rebase(span=span, updated_at=now.isoformat(), **key)
            self.store.q.set_rebase_feed_base(base_ref=pr.base_ref, **key)
            # Only a fresh authorized request can requeue a cancelled pair. A recorded
            # request from the old assignment does not authorize automatic resurrection.
            self.store.q.reopen_unstarted_rebase(span=span, at=now.isoformat(), requested=requested, **key)
            if requested:
                self.store.q.mark_rebase_requested(**key)
        return self.store.q.rebase_at_head(**key)

    def requested(self, row: Any) -> bool:
        return bool(
            self.store.q.rebase_requested(
                watch_id=row.watch_id, pr=row.pr, head_sha=row.head_sha, base_sha=row.base_sha
            )
        )

    def finish(
        self,
        row: Any,
        state: str,
        detail: str,
        now: datetime,
        *,
        activation: str | None = None,
        publication: tuple[str, bool] | None = None,
    ) -> str:
        key = dict(watch_id=row.watch_id, pr=row.pr, head_sha=row.head_sha, base_sha=row.base_sha)
        with self.store.db:
            self.store.q.finish_rebase(
                **key, state=state, detail=detail[:600], updated_at=now.isoformat(), activation_id=activation
            )
            if publication is not None:
                candidate, equivalent = publication
                self.store.q.record_rebase_publication(
                    **key,
                    repo_key=self.mending.config.repo_key,
                    new_head_sha=candidate,
                    patch_equivalent=int(equivalent),
                )
        reason = f"Rebase of #{row.pr} at {row.head_sha[:10]} onto {row.base_sha[:10]}: {detail}"
        if state != "running":
            self.report(reason, now)
        return reason

    def escalation(self, pr: PullRequest, base_sha: str) -> dict[str, str] | None:
        """What an automatic rebase of this head onto this base tried before it gave the conflict up,
        for the follow-up that takes it over."""
        row = self.store.q.rebase_at_head(
            watch_id=self.mending.config.id, pr=pr.number, head_sha=pr.head_sha, base_sha=base_sha
        )
        if row is None or row.state != "escalated":
            return None
        return {"base_sha": row.base_sha, "detail": row.detail}

    def allowed(self, pr: PullRequest) -> bool:
        return supervisor_rebase_allowed(self.mending.config, pr)

    def queued(self, span: int, pulls: dict[int, PullRequest], now: datetime) -> PendingRebase | None:
        if not self.mending.config.rebase:
            return None
        pending = self.store.q.pending_rebases(watch_id=self.mending.config.id).fetchall()
        for row in pending:
            if row.span != span or row.state != "pending":
                continue
            pr = pulls.get(row.pr)
            if pr is not None and pr.state == "open" and not pr.merged and not (
                SHA.fullmatch(pr.head_sha) and SHA.fullmatch(pr.base_sha)
            ):
                continue  # Incomplete evidence cannot retire a specific queued pair.
            if (
                pr is None
                or pr.merged
                or pr.state != "open"
                or (pr.head_sha, pr.base_sha) != (row.head_sha, row.base_sha)
            ):
                self.finish(row, "stale", "pull request closed or head or base moved", now)
                continue
            requested = self.requested(row)
            if self.intake(pr, now, lane="managed", span=span, requested=requested):
                return PendingRebase(pr.number, requested)
            self.finish(row, "stale", "the pinned follow policy or host declined the queued rebase", now)
        return None

    def pending(self, pr: int) -> bool:
        return bool(self.mending.config.rebase and self.store.q.active_rebase(watch_id=self.mending.config.id, pr=pr))

    def cancel(self, span: int, now: datetime) -> None:
        for row in self.store.q.pending_rebases(watch_id=self.mending.config.id).fetchall():
            if row.span == span:
                self.finish(row, "cancelled", "assignment stopped", now)

    def cancel_pull(self, pr: int, now: datetime, *, detail: str) -> None:
        for row in self.store.q.pending_rebases(watch_id=self.mending.config.id).fetchall():
            if row.pr == pr:
                self.finish(row, "cancelled", detail, now)

    def _publish(
        self,
        git: GitRebase,
        pr: PullRequest,
        fetched: Fetched,
        account: dict[str, str],
        *,
        require_equivalent: bool = False,
        holder: str | None = None,
    ) -> tuple[str, bool] | None:
        policy = self.mending.config.rebase
        ledgers = policy.sinbin_ledgers if policy else ()
        candidate = git.candidate(fetched, ledgers)
        forge = self.mending.forgejo
        live = forge.pull(pr.number)
        if (
            not self.allowed(live)
            or self.store.pull_held(self.mending.config.repo_key, live.number, except_activation=holder)
            or (require_equivalent and self.mending.config.policy.hold_label in live.labels)
            or live.head_sha != fetched.head_sha
            or live.head_ref != pr.head_ref
            or live.base_ref != pr.base_ref
            or forge.branch_head(pr.base_ref) != fetched.base_sha
        ):
            raise CheckoutError("head or base moved before publishing")
        if candidate is None:
            return None
        if require_equivalent and not git.patch_equivalent(fetched, candidate, (), all_paths=True):
            raise CheckoutError("Git could not preserve the entire pull request patch")
        branch = f"refs/heads/{pr.head_ref}"
        url = f"{account['host'].rstrip('/')}/{account['repo']}.git"
        git.run(
            "push",
            "--no-verify",
            f"--force-with-lease={branch}:{fetched.head_sha}",
            url,
            f"{candidate}:{branch}",
            credentials=account,
        )
        equivalent = require_equivalent or git.clean_rebase
        if not equivalent:
            try:
                equivalent = git.patch_equivalent(fetched, candidate, ledgers)
            except CheckoutError:
                pass  # The push can succeed, but unverifiable review evidence stays at the old head.
        return candidate, equivalent

    def _prepare(
        self, git: GitRebase, pr: PullRequest, fetched: Fetched, account: dict[str, str], now: datetime, *, orphan: bool = False
    ) -> tuple[list[str], tuple[str, bool] | None]:
        conflicts = git.prepare(fetched, () if orphan else self.mending.config.rebase.sinbin_ledgers)
        resolver = not orphan and (self.service.bound.bundle is None or "resolver" in self.service.bound.actors)
        phase = self.follow(
            "prepared", now, pr, lane="orphan" if orphan else "managed", conflicts=conflicts, resolver_available=resolver
        )
        if phase.requests("publish") and not conflicts:
            return conflicts, self._publish(git, pr, fetched, account, require_equivalent=orphan)
        if phase.requests("resolve") and conflicts and resolver:
            return conflicts, None
        raise CheckoutError("the rebase rule escalated the Git result")

    def restack_unassigned(self, span: int, pr: PullRequest, own: set[str], now: datetime, *, approved: bool) -> bool:
        """Attempt a patch-equivalent Git publication for an approved PR without scheduling an agent."""
        config, checkout = self.mending.config, self.mending.checkout
        if (
            not (config.rebase and config.rebase.automatic)
            or not approved
            or not self.allowed(pr)
            or pr.base_ref not in own
            or pr.base_ref == config.trusted_ref
            or config.policy.hold_label in pr.labels
            or self.store.pull_held(config.repo_key, pr.number)
            or self.tracked_state(pr) not in (None, "pending")
            or any(case.pr == pr.number for case in self.mending.running())
        ):
            return False
        row = self.remember(span, pr, pr.base_sha, now)
        worktree = checkout.root / "unassigned-rebase"
        try:
            fetched = fetch_pull(checkout, pr, config.trusted_ref)
            if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
                raise CheckoutError("head or base moved before restacking")
            fetched = self.with_fork(pr, fetched, now)
            with self.store.db:
                self.store.q.remember_rebase_fork(
                    watch_id=row.watch_id, pr=row.pr, head_sha=row.head_sha, base_sha=row.base_sha, fork_sha=fetched.fork,
                )
            checkout.checkout_at(worktree, pr.head_sha)
            account = self.mending._forge_account()
            git = GitRebase(worktree, account, cache_root=self.service.instance_root / "cache")
            _, publication = self._prepare(git, pr, fetched, account, now, orphan=True)
            if publication is None:
                raise CheckoutError("there is no patch-equivalent candidate to publish")
        except (CheckoutError, RuleError, ForgejoError, OSError) as exc:
            self.finish(row, "stale", str(exc), now)
            return False
        finally:
            try:
                checkout.remove_worktree(worktree)
            except (CheckoutError, OSError) as exc:
                log.warning("could not remove unassigned rebase worktree for #%s: %s", pr.number, exc)
        self.observe(pr.head_ref, publication[0], now)
        self.finish(row, "published", f"Git restacked and preserved {publication[0]}", now, publication=publication)
        return True

    async def start(
        self, span: Any, pr: PullRequest, fetched: Fetched, slot: int, now: datetime, *, explicit: bool
    ) -> dict[str, Any] | None:
        policy = self.mending.config.rebase
        if not policy or not (explicit or policy.automatic):
            return None
        matched = False
        for pending in self.store.q.pending_rebases(watch_id=self.mending.config.id).fetchall():
            if pending.pr != pr.number or pending.state != "pending":
                continue
            if (pending.head_sha, pending.base_sha) == (fetched.head_sha, fetched.base_sha):
                matched = self.requested(pending)
            else:
                self.finish(pending, "stale", "head or base moved before the rebase", now)
        if explicit and not matched:
            return None
        if not self.allowed(pr):
            if explicit:
                row = self.remember(span.id, pr, fetched.base_sha, now)
                return {"activation_id": None, "reason": self.finish(row, "stale", "PR is no longer eligible", now)}
            return None
        row = self.remember(span.id, pr, fetched.base_sha, now)
        if row.state != "pending":
            return None
        contains_base = fetched.base_sha == fetched.fork
        rewritten = not (explicit or contains_base) and self.rewritten(pr, now, fetched=fetched)
        clean = (
            None
            if explicit or contains_base or rewritten
            else self.mending.checkout.merges_cleanly(fetched.base_sha, fetched.head_sha)
        )
        phase = self.follow(
            "fetched", now, pr, contains_base=contains_base, requested=explicit, rewritten=rewritten, clean=clean
        )
        if not phase.requests("prepare"):
            reason = "could not verify conflict against the fetched base"
            if phase.requests("current"):
                detail = "branch already contains its base" if contains_base else "branch merges cleanly with its base"
                reason = self.finish(row, "current", detail, now)
            return {"activation_id": None, "reason": reason}
        with self.store.db:
            self.store.q.remember_rebase_fork(
                watch_id=row.watch_id, pr=row.pr, head_sha=row.head_sha, base_sha=row.base_sha, fork_sha=fetched.fork
            )
        role = self.mending.role
        worktree = None
        began = time.monotonic()
        try:
            self.service.workspace(slot, pr.head_sha, role=role, branch=pr.head_ref)
            worktree = self.mending.checkout.prepare_slot(slot, pr.head_sha)
            account = self.mending._forge_account()
            git = GitRebase(worktree, account, cache_root=self.service.instance_root / "cache")
            conflicts, publication = self._prepare(git, pr, fetched, account, now)
        except (CheckoutError, RuleError, ForgejoError, OSError) as exc:
            if worktree is not None:
                self.mending.checkout.remove_worktree(worktree)
            return {"activation_id": None, "reason": self.finish(row, "escalated", str(exc), now)}
        finally:
            self.store.record_pipeline_interval(
                row.watch_id, f"span:{span.id}", "rebase_churn", now, now + timedelta(seconds=time.monotonic() - began)
            )
        if conflicts:
            return await self._terra(row, span, pr, fetched, slot, worktree, conflicts, now, net_tree=git.net_tree)
        if publication is None:
            reason = self.finish(row, "contained", "all PR changes are already in base", now)
        else:
            self.observe(pr.head_ref, publication[0], now)
            reason = self.finish(row, "published", f"Git published {publication[0]}", now, publication=publication)
        try:
            self.mending.checkout.remove_worktree(worktree)
        except (CheckoutError, OSError) as exc:
            log.warning("could not release published rebase workspace for #%s: %s", pr.number, exc)
        return {"activation_id": None, "reason": reason}

    async def _terra(
        self,
        row: Any,
        span: Any,
        pr: PullRequest,
        fetched: Fetched,
        slot: int,
        worktree: Path,
        conflicts: list[str],
        now: datetime,
        *,
        net_tree: bool,
    ) -> dict[str, Any]:
        role = self.mending.role
        attempt = len(self.mending.cases.for_span(row.watch_id, span.id)) + 1
        activation = self.service.activation_id("rb", span.id, fetched.head_sha, attempt)
        config = self.mending.config
        continue_command = f"commit -C {fetched.head_sha}" if net_tree else "rebase --continue"
        bound = self.service.bound
        prompt = (bound.templates.get("resolver") or _PROMPT).render(
            task=span.id,
            pr=pr.number,
            repo=pr.base_repo,
            head_sha=fetched.head_sha,
            base_sha=fetched.base_sha,
            conflicts=conflicts,
            brief=span.reason[:8000],
            git_continue=(
                f"GIT_EDITOR=true git -c {shlex.quote('user.name=' + config.author_name)} "
                f"-c {shlex.quote('user.email=' + config.author_email)} "
                f"-c core.hooksPath=/dev/null -c commit.gpgSign=false {continue_command}"
            ),
        )

        def record(**packet: Any) -> None:
            self.mending.cases.start_case(
                activation_id=activation,
                watch_id=row.watch_id,
                span=span.id,
                label=span.label,
                branch=pr.head_ref,
                trunk_sha=fetched.trusted_sha,
                attempt=attempt,
                slot=slot,
                now=now,
                kind=REBASE,
                pr=pr.number,
                head_sha=pr.head_sha,
                needs=(REBASE,),
                **packet,
            )
            self.finish(row, "running", "Terra is resolving remaining conflicts", now, activation=activation)

        actor = bound.actors.get("resolver") or {
            **bound.actors[role],
            "provider": "openai",
            "model": "gpt-6.1-terra",
            "thinking": "high",
            "parameters": {},
            "budget": {
                "max_elapsed_seconds": 1200,
                "max_input_tokens": 500_000,
                "max_output_tokens": 10_000,
                "max_prompt_chars": 24_000,
            },
        }
        actor = {
            **actor,
            "budget": {
                **actor["budget"],
                "max_elapsed_seconds": config.rebase.resolve_seconds if config.rebase else 1200,
            },
        }
        reason = await self.service.launch(
            activation_id=activation,
            task_ref=f"span:{span.id}@{pr.head_sha}",
            tasking=f"Resolve rebase conflicts for #{pr.number}",
            root_id=self.service.web_store.envelopes.pull_root(config.repo_key, config.repo, pr),
            causes=(pull_cause(config.repo_key, pr.number),),
            worktree=worktree,
            context={},
            record=record,
            forge=None,
            now=now,
            role=role,
            actor_override=actor,
            prompt_override=prompt,
            hold_pull=pr.number,
            skill_paths=self.service.bound.skills.get("resolver", ()),
            test_policy="existing_first",
            test_base=fetched.head_sha,
            test_target=fetched.base_sha,
        )
        if reason:
            return {"activation_id": None, "reason": self.finish(row, "escalated", reason, now)}
        return {"activation_id": activation, "reason": f"Terra is resolving conflicts for #{pr.number}"}

    async def collect(self, case: Any, repair: dict[str, Any] | None, detail: str, now: datetime) -> dict[str, Any]:
        row = self.store.q.rebase_for_activation(activation_id=case.activation_id)
        if row is None:
            return await self.service.close(case.activation_id, "failed", now, detail="missing rebase record")
        state = "escalated"
        publication = None
        candidate = bool(repair and repair["outcome"] == "pull_request" and repair["pr"] == case.pr)
        # Free-form actor or host diagnostics can contain credentials. Keep the string
        # field for existing pins, but surface only the candidate fact at this boundary.
        decision = self.follow("collect", now, (row.pr, row.head_sha), candidate=candidate, detail="")
        if decision.requests("publish") and candidate:
            if not await self.service.stop(case.activation_id):
                return {
                    "activation_id": case.activation_id,
                    "state": "running",
                    "detail": "waiting for Terra to settle",
                }
            try:
                pr = self.mending.forgejo.pull(case.pr)
                if pr.head_ref != case.branch or pr.base_ref != self.mending._base_of(case):
                    raise CheckoutError("pull request branch or base changed")
                account = self.mending._forge_account()
                git = GitRebase(
                    self.mending.checkout.slot(case.slot), account, cache_root=self.service.instance_root / "cache"
                )
                common = git.run("merge-base", row.head_sha, row.base_sha).strip()
                saved = self.store.q.rebase_fork(
                    watch_id=row.watch_id, pr=row.pr, head_sha=row.head_sha, base_sha=row.base_sha
                )
                publication = self._publish(
                    git,
                    pr,
                    Fetched(row.head_sha, row.base_sha, case.trunk_sha, common, saved.fork_sha if saved else ""),
                    account,
                    holder=case.activation_id,
                )
                if publication is None:
                    state, detail = "contained", "all PR changes are already in base"
                else:
                    self.observe(pr.head_ref, publication[0], now)
                    state, detail = "published", f"Terra candidate {publication[0]}. {repair['summary']}"
            except (CheckoutError, ForgejoError, OSError) as exc:
                detail = str(exc)
        reason = self.finish(row, state, detail, now, publication=publication)
        return await self.service.close(
            case.activation_id, "updated" if state == "published" else "no_change", now, detail=reason
        )
