"""Observe protected PRs and execute a pinned landing request under a host grant."""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

from starlark import StarlarkError

from firestorm import storms
from firestorm.bundles.binding import active_manifest, resolve, standing_target_for_job, target_scope
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.forgejo import ForgejoError, ForgejoMergeNeedsUpdate, ForgejoMergeRebaseConflict, ci_verdict
from firestorm.plugins.git import CheckoutError
from firestorm.watch import commands
from firestorm.watch.config import LANDING_TOKEN_ENV, LEDGER, MEND, SUPERVISE
from firestorm.watch.policy import scope
from firestorm.watch.pull_checkout import fetch_pull, fetch_pull_head
from firestorm.watch.rebase import SHA, shares_open_branch
from firestorm.watch.review_continuation import MergeOutcome, MergeReceipt, Readiness, checked_ci

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

    from firestorm.plugins.forgejo import Forgejo, PullRequest
    from firestorm.statechart import StateChart
    from firestorm.watch.review import Reviewing

log = logging.getLogger(__name__)
GRANT_ENV = "FIRESTORM_LANDING_GRANT"
_HOLD_LABELS = {"do not merge", "playtest", "stale needs rework", "wip"}
_ANCESTRY_CACHE_SIZE = 8192
_STACK_PARENT = re.compile(
    r"^[ \t]*(?:[-*][ \t]+)?\**stack[ \t]+parent\**[ \t]*:\**[ \t]*(.*)$",
    re.IGNORECASE | re.MULTILINE,
)


# Don't interpret declarations in fenced examples or hidden PR template comments.
_MARKDOWN_LITERAL = re.compile(
    r"<!--[\s\S]*?(?:-->|\Z)"
    r"|^ {0,3}(?P<fence>(?P<marker>`|~)(?P=marker){2,})[^\n]*\n[\s\S]*?"
    r"(?:^ {0,3}(?P=fence)(?P=marker)*[ \t\r]*$|\Z)",
    re.MULTILINE,
)
_RETIRE_DIRECTIVE = re.compile(
    r"^ {0,3}(?:[-*+][ \t]+)?(supersedes|closes)(?:[ \t]*:[ \t]*|[ \t]+)(.*)$",
    re.IGNORECASE | re.MULTILINE | re.ASCII,
)


def _label(name: str) -> str:
    return " ".join(re.split(r"[\s:_-]+", name.casefold().strip())).strip()


def _stack_parents(body: str, repo: str, trusted_ref: str) -> list[str | None]:
    """Normalize bare and canonical linked declarations without following or rewriting a URL."""
    trusted_url = f"{repo}/src/branch/{quote(trusted_ref, safe='/')}"
    allowed = {trusted_ref, f"`{trusted_ref}`", f"[{trusted_ref}]({trusted_url})"}
    return [
        trusted_ref if parent.strip().removesuffix(".") in allowed else None for parent in _STACK_PARENT.findall(body)
    ]


def _retire_targets(body: str, repo: str, merged_number: int) -> dict[int, str]:
    """Map up to ten unique same-repo numbers to their first directive, in body order."""
    qualified = re.escape("/".join(repo.rsplit("/", 2)[-2:]))
    pull_url = re.escape(f"{repo}/pulls/")
    number = r"[1-9][0-9]{0,18}"
    reference = re.compile(
        rf"\[#(?P<link>{number})\]\({pull_url}(?P=link)\)"
        rf"|(?:#|{qualified}#|{pull_url})(?P<bare>{number})"
    )
    targets: dict[int, str] = {}
    for match in _RETIRE_DIRECTIVE.finditer(_MARKDOWN_LITERAL.sub("\0", body)):
        directive, refs = match.groups()
        for ref in refs.split(","):
            if parsed := reference.fullmatch(ref.strip()):
                target = int(parsed["link"] or parsed["bare"])
                if target != merged_number:
                    targets.setdefault(target, directive.lower())
                    if len(targets) == 10:
                        return targets
    return targets


def _retire_pulls(merger: Forgejo, merged: PullRequest, repo: str) -> None:
    """Use only the landing client; the usual forge observation will sync ownership."""
    for number, directive in _retire_targets(merged.body, repo, merged.number).items():
        try:
            try:
                target = merger.pull(number)
            except ForgejoError as exc:
                if exc.status == 404:
                    continue  # Issues and missing numbers are not ours to close.
                raise
            if (target.number, target.base_repo, target.state, target.merged) != (
                number, merged.base_repo, "open", False,
            ):
                continue
            reason = "Superseded by" if directive == "supersedes" else "Closed on merge of"
            merger.comment(
                number,
                f"{reason} #{merged.number} (merged into {merged.base_ref} at {merged.head_sha[:10]}). "
                "Closing; branch and commits remain on the forge.",
            )
            merger.close_pull(number)
        except Exception as exc:
            # The irreversible merge is already acknowledged. Even unexpected response
            # shapes (e.g. a missing field in parse_pull) must not change its receipt.
            log.warning(
                "After merging #%s, could not retire PR #%s: %s", merged.number, number, exc,
                exc_info=not isinstance(exc, (ForgejoError, ValueError)),
            )


def _pins(pr: PullRequest) -> tuple[str, ...]:
    return (pr.head_repo, pr.head_ref, pr.head_sha, pr.base_repo, pr.base_ref, pr.base_sha, pr.author)


def _graph(opened: list[PullRequest]) -> list[list[Any]]:
    return [[pr.number, *_pins(pr)] for pr in sorted(opened, key=lambda row: row.number)]


@dataclass(frozen=True)
class LandingGrant:
    """Operator capability ceiling, not a policy trigger or source of readiness criteria."""

    repo: str
    job: str
    owner: str
    reviewer: str
    author: str
    landing_login: str
    base: str
    head_prefixes: tuple[str, ...]

    @classmethod
    def _parse(cls, row: Any) -> LandingGrant:
        scalars = {"repo", "job", "owner", "reviewer", "author", "landing_login", "base"}
        if not isinstance(row, dict) or row.keys() != scalars | {"head_prefixes"}:
            raise ValueError
        if any(not isinstance(row[key], str) or not row[key] or row[key].strip() != row[key] for key in scalars):
            raise ValueError
        # Only an exact login match opts into using the existing author credential.
        if row["reviewer"].casefold() in (row["author"].casefold(), row["landing_login"].casefold()):
            raise ValueError
        if row["author"].casefold() == row["landing_login"].casefold() and row["author"] != row["landing_login"]:
            raise ValueError
        prefixes = row["head_prefixes"]
        prefix_re = r"[\w-]+/([\w/-]*\w-)?" if row["owner"] == "*" else r"[\w-]+/[\w/-]*\w-"
        if (
            not isinstance(prefixes, list)
            or not prefixes
            or not all(isinstance(p, str) and re.fullmatch(prefix_re, p, re.ASCII) for p in prefixes)
        ):
            raise ValueError
        return cls(**(row | {"head_prefixes": tuple(prefixes)}))

    @classmethod
    def all_from_env(cls, environ: Mapping[str, str]) -> tuple[LandingGrant, ...]:
        """Parse one grant object or a non-empty JSON list of grant objects."""
        if not (value := environ.get(GRANT_ENV)):
            return ()
        try:
            raw = json.loads(value)
            if isinstance(raw, dict):
                return (cls._parse(raw),)
            if isinstance(raw, list) and raw:
                return tuple(cls._parse(item) for item in raw)
            raise ValueError
        except (ValueError, RecursionError):
            log.warning("Invalid %s; protected landing disabled", GRANT_ENV)
            return ()

    @classmethod
    def from_env(cls, environ: Mapping[str, str]) -> LandingGrant | None:
        grants = cls.all_from_env(environ)
        return grants[0] if len(grants) == 1 else None

    @classmethod
    def matching_from_env(cls, environ: Mapping[str, str], facts: dict[str, Any]) -> LandingGrant | None:
        matches = [grant for grant in cls.all_from_env(environ) if grant.admits(facts)]
        return matches[0] if len(matches) == 1 else None

    def admits(self, facts: dict[str, Any]) -> bool:
        owner_ok = self.owner == "*" or facts["owner"] == self.owner
        return (
            owner_ok
            and (facts["repo"], facts["job"], facts["reviewer"], facts["author"], facts["base_ref"])
            == (self.repo, self.job, self.reviewer, self.author, self.base)
            and facts["head_ref"].startswith(self.head_prefixes)
        )


@dataclass(frozen=True)
class LandingRequest:
    """Operation and exact snapshot; no credentials, destinations or options beyond these pins."""

    repo: str
    pr: int
    head_ref: str
    head_sha: str
    base_ref: str
    base_sha: str
    method: str

    @classmethod
    def from_decision(cls, result: dict[str, Any], facts: dict[str, Any]) -> LandingRequest | None:
        request = result.get("landing")
        if not (
            result.get("action") == "squash"
            and result.get("_exit") == "active"
            and result.get("dispatch") is False
            and result.get("tier") == "classical"
            and type(request) is dict
        ):
            return None
        expected = {key: facts[key] for key in ("repo", "pr", "head_ref", "head_sha", "base_ref", "base_sha")}
        if type(request.get("pr")) is not int or request != expected | {"method": "squash"}:
            return None
        return cls(**request)


class ProtectedLanding:
    def __init__(self, watch: Reviewing) -> None:
        self.watch = watch
        self._ancestry_pairs: dict[tuple[str, str, str], str] = {}

    def _delivery(self, owner: str) -> tuple[str, str]:
        """Only an active owner's applied repair minion may delegate delivery to this standing reviewer."""
        watch = self.watch
        service = watch.service
        web = service.web_store
        repo = (watch.config.forgejo_url.rstrip("/"), watch.config.repo)
        if not owner or not (job := web.job(owner)) or job["state"] in (*storms.HELD, storms.DONE):
            return "director", ""
        if web.job_repository(owner) != repo or web.conversation_for_job(owner):
            return "director", ""
        try:
            settings = commands.job_settings(web, owner, instance_root=service.instance_root)
        except ValueError:
            return "director", ""
        if not settings.enabled:
            return "director", ""
        if settings.kind == SUPERVISE:
            if not ATTACHMENT_POLICY.allows("managed_pull", settings.minions):
                return "director", ""
            found = resolve(
                service.instance_root,
                owner,
                repository=repo,
                invoke=True,
                template=settings.template,
                minions=settings.minions,
            )
            if found is None or target_scope(found.target) != repo:
                return "director", ""
            tasks = found.attachment("mend").get("attr", {})
        elif settings.kind in (MEND, LEDGER):
            if settings.dry_run or not settings.trigger_bound:
                return "director", ""
            direct = standing_target_for_job(service.instance_root, owner, job)
            if direct is None:
                return "director", ""
            _, found = direct
            if target_scope(found.target) != repo:
                return "director", ""
            tasks = found.target.get("attr", {})
        else:
            return "director", ""
        delivery = tasks.get("merge") or "director"
        if delivery == "review-watch" and (
            (tasks.get("review_ref") or {}).get("ref") != service.job_id
            or found.manifest_id != service.bound.manifest_id
        ):
            return "director", found.manifest_id
        return delivery, found.manifest_id

    def _scope(self, pr: PullRequest, *, handoff: bool) -> dict[str, Any]:
        watch, config = self.watch, self.watch.config
        web = watch.service.web_store
        row = web.q.pr_owner(repo=config.repo_key, pr_number=pr.number)
        owner = row.owner_job_id if row and (row.head_ref, row.base_ref) == (pr.head_ref, pr.base_ref) else ""
        owner_is_conversation = bool(owner and web.conversation_for_job(owner))
        delivery, owner_policy = self._delivery(owner)
        labels = sorted({_label(label) for label in pr.labels})
        hold_labels = {
            *_HOLD_LABELS,
            *map(_label, config.policy.hold_labels),
            *map(_label, config.policy.exclude_labels),
        }
        repo = config.repo_key
        rebase = watch.cases.q.rebase_at_head(watch_id=owner, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha)
        return {
            "repo": repo,
            "job": config.id,
            "reviewer": config.login,
            "trusted_ref": config.trusted_ref,
            "dry_run": config.dry_run,
            "pr": pr.number,
            "author": pr.author,
            "head_repo": pr.head_repo,
            "head_ref": pr.head_ref,
            "head_sha": pr.head_sha,
            "base_repo": pr.base_repo,
            "base_ref": pr.base_ref,
            "base_sha": pr.base_sha,
            "owner": owner,
            "owner_is_conversation": owner_is_conversation,
            "delivery": delivery,
            "owner_policy": owner_policy,
            "open": pr.state == "open" and not pr.merged,
            "wip": pr.wip,
            "mergeable": pr.mergeable is True,
            "labels": labels,
            "hold_label": bool(hold_labels.intersection(labels)),
            "held": watch.cases.pull_held(repo, pr.number),
            "repair": watch.repairs.circuit_open(pr)
            or bool(web.q.active_repair_on_branch(repo=repo, branch=pr.head_ref)),
            "rebase": rebase is not None and rebase.state in ("pending", "running"),
            "stack_parents": _stack_parents(pr.body, repo, config.trusted_ref),
            "handoff": handoff,
        }

    def _ancestry(self, pr: PullRequest, opened: list[PullRequest], *, memoize: bool = True) -> str:
        # Git catches stacks in either direction, even when head names differ or come from forks.
        checkout = self.watch.checkout
        def unknown(subject: PullRequest, fetched_head: str | None, reason: str) -> str:
            log.warning(
                "landing ancestry unknown for PR #%s: blocked by PR #%s (expected_head_sha=%s, fetched_head_sha=%s): %s",
                pr.number, subject.number, subject.head_sha, fetched_head, reason,
            )
            return "unknown"

        if len(opened) > 1 and checkout.local_pull(pr.head_sha, pr.base_sha) is None:
            fetched_head = None
            reason = f"could not verify ancestry at the pinned head and base {pr.base_sha}"
            try:
                fetched_head = fetch_pull(checkout, pr, self.watch.config.trusted_ref).head_sha
            except CheckoutError as exc:
                reason = str(exc)
            # The full fetch can load our exact commits even when its ref tips
            # moved or their merge-base failed. Live refs are fenced at landing.
            if checkout.local_pull(pr.head_sha, pr.base_sha) is None:
                return unknown(pr, fetched_head, reason)

        cache = self._ancestry_pairs if memoize and len(opened) > 1 and checkout.has_stable_ancestry() else None
        published = set()
        for other in opened:
            if other.number == pr.number:
                continue
            if not SHA.fullmatch(other.head_sha):
                return unknown(other, None, "invalid head pin")
            key = (pr.head_sha, pr.base_sha, other.head_sha)
            verdict = cache.get(key) if cache is not None else None
            if verdict is None:
                fetched_head = None
                reason = "could not verify ancestry at the pinned head"
                try:
                    common = checkout.merge_bases(pr.head_sha, other.head_sha)
                    if common is None:
                        try:
                            fetched_head = fetch_pull_head(checkout, other)
                        except CheckoutError as exc:
                            reason = str(exc)
                        # The fetched ref may have moved ahead. Only the exact pinned
                        # commit, not the mutable tip we fetched, can settle this pair.
                        common = checkout.merge_bases(pr.head_sha, other.head_sha)
                except CheckoutError as exc:
                    return unknown(other, fetched_head, str(exc))
                if common is None:
                    return unknown(other, fetched_head, reason)
                verdict = "independent"
                for sha in common:
                    if sha in published:
                        continue
                    base = checkout.merge_base(sha, pr.base_sha)
                    if base is None:
                        return "shared"  # Fail closed as before, but don't cache missing evidence.
                    if base != sha:
                        verdict = "shared"
                        break
                    if cache is not None:
                        published.add(sha)
                if cache is not None:
                    if len(cache) >= _ANCESTRY_CACHE_SIZE:
                        cache.pop(next(iter(cache)))
                    cache[key] = verdict
            if verdict == "shared":
                return "shared"
        return "independent"

    def _observe(
        self, pr: PullRequest, *, handoff: bool, opened: list[PullRequest] | None = None
    ) -> tuple[PullRequest, dict[str, Any]]:
        watch, forge = self.watch, self.watch.forgejo
        from_sweep = opened is not None
        if opened is None:
            opened = forge.open_pulls()
        current = next((row for row in opened if row.number == pr.number), None)
        shared = shares_open_branch(pr, opened)
        ancestry = (
            self._ancestry(pr, opened, memoize=from_sweep)
            if current is not None
            and _pins(current) == _pins(pr)
            and not shared
            and SHA.fullmatch(pr.head_sha)
            and SHA.fullmatch(pr.base_sha)
            else "unknown"
        )
        live = forge.pull(pr.number)
        facts = self._scope(live, handoff=handoff)
        reviews = sorted(forge.reviews(live.number), key=lambda row: (row.submitted_at, row.id))
        approval, _ = self._verdicts(facts, [self._review(row) for row in reviews])
        native = next((row for row in reviews if approval and row.id == approval["id"]), None)
        _, contexts = forge.ci(live.head_sha)
        requires = watch.workflows.requires_acceptance()
        return live, facts | {
            "detailed": True,
            "shared_branch": shared,
            "graph": _graph(opened),
            "ancestry": ancestry if _pins(live) == _pins(pr) else "unknown",
            "reviews": [self._review(row) for row in reviews],
            "direct_approval": native is not None and watch.direct_merge_approval(live, native, reviews),
            "ci": ci_verdict(contexts),
            "contexts": sorted(
                ({"context": row["context"], "status": row["status"]} for row in contexts),
                key=lambda row: row["context"],
            ),
            "acceptance_required": requires,
            "acceptance": watch.workflows.acceptance_state(live) if requires else None,
        }

    @staticmethod
    def _review(row: Any) -> dict[str, Any]:
        return {key: getattr(row, key) for key in ("id", "user", "state", "commit_id", "dismissed", "stale")}

    @staticmethod
    def _verdicts(facts: dict[str, Any], reviews: list[dict[str, Any]]) -> tuple[dict[str, Any] | None, bool]:
        latest = {}
        for review in reviews:
            user = review["user"].casefold()
            if (
                user != facts["author"].casefold()
                and not review["dismissed"]
                and review["state"]
                in (
                    "APPROVED",
                    "REQUEST_CHANGES",
                )
            ):
                latest[user] = review
        return latest.get(facts["reviewer"].casefold()), any(r["state"] == "REQUEST_CHANGES" for r in latest.values())

    def _safe(
        self, pr: PullRequest, facts: dict[str, Any], now: datetime, readiness: Readiness, *, grant: LandingGrant
    ) -> bool:
        """Mandatory effect fences, independent of what the chart considers ready."""
        watch, config = self.watch, self.watch.config
        approval, objection = self._verdicts(facts, facts["reviews"])
        statuses = {row["context"]: row["status"] for row in facts["contexts"]}
        return (
            config.trigger_bound
            and config.id == watch.service.job_id
            and not facts["dry_run"]
            and not facts["handoff"]
            and (
                facts["delivery"] == "review-watch"
                or (grant.owner == "*" and (not facts["owner"] or facts["owner_is_conversation"]))
            )
            and pr.head_repo == pr.base_repo == config.repo
            and pr.base_ref == config.trusted_ref
            and bool(SHA.fullmatch(pr.head_sha) and SHA.fullmatch(pr.base_sha) and pr.head_sha != pr.base_sha)
            and facts["open"]
            and facts["mergeable"]
            and not facts["wip"]
            and not facts["hold_label"]
            and not facts["held"]
            and not facts["repair"]
            and not facts["rebase"]
            and not facts["shared_branch"]
            and facts["ancestry"] == "independent"
            and facts["stack_parents"] in ([], [pr.base_ref])
            and scope(pr, now=now, policy=config.policy, chart=watch.service.bound.review.turns.scope_chart) is None
            and not objection
            and bool(
                approval
                and approval["state"] == "APPROVED"
                and approval["commit_id"] == pr.head_sha
                and approval["stale"] is not True
                and facts["direct_approval"]
            )
            and readiness.state == "success"
            and readiness.base_sha == pr.base_sha
            and checked_ci(facts["contexts"], facts["ci"], readiness.checks) == "success"
            and statuses.get("firestorm/ready") == "success"
            and statuses.get("firestorm/review") == "success"
            and statuses.get("firestorm/acceptance") in (None, "success")
            and (
                not facts["acceptance_required"]
                or (facts["acceptance"] == "success" and statuses.get("firestorm/acceptance") == "success")
            )
        )

    def _execute(
        self,
        request: LandingRequest,
        pr: PullRequest,
        observed: dict[str, Any],
        now: datetime,
        readiness: Readiness,
    ) -> MergeReceipt:
        watch, service = self.watch, self.watch.service
        grant = LandingGrant.matching_from_env(service.environ, observed)
        if grant is None:
            return MergeReceipt(MergeOutcome.REFUSED, reason="No operator grant for the requested landing")
        if not self._safe(pr, observed, now, readiness, grant=grant):
            return MergeReceipt(MergeOutcome.REFUSED, reason="Protected landing safety fence denied the request")
        use_author = grant.landing_login == grant.author
        token = service.environ.get("FIRESTORM_AUTHOR_TOKEN" if use_author else LANDING_TOKEN_ENV)
        if (
            not token
            or token == watch.token
            or (not use_author and token == service.environ.get("FIRESTORM_AUTHOR_TOKEN"))
        ):
            return MergeReceipt(
                MergeOutcome.REFUSED, reason="Missing or conflicting credential for the granted landing principal"
            )
        merger = service.forge(watch.config, token)
        if merger.whoami() != grant.landing_login:
            return MergeReceipt(
                MergeOutcome.REFUSED, reason="Landing credential does not match the granted landing principal"
            )
        # Re-read both the live graph and its ancestry before executing a squash.
        live, fresh = self._observe(pr, handoff=observed["handoff"])
        if fresh != observed or not self._safe(live, fresh, now, readiness, grant=grant):
            return MergeReceipt(MergeOutcome.REFUSED, reason="Landing evidence changed; re-evaluate on the next sweep")
        forge = watch.forgejo
        if (
            _graph(forge.open_pulls()) != fresh["graph"]
            or forge.branch_head(request.base_ref) != request.base_sha
            or forge.branch_head(request.head_ref) != request.head_sha
        ):
            return MergeReceipt(
                MergeOutcome.REFUSED, reason="PR graph or branch tips moved; re-evaluate on the next sweep"
            )
        final = forge.pull(request.pr)
        if (
            _pins(final) != _pins(live)
            or any(fresh[key] != value for key, value in self._scope(final, handoff=fresh["handoff"]).items())
            or active_manifest(service.instance_root) != service.bound.bundles
            or LandingGrant.matching_from_env(service.environ, fresh) != grant
        ):
            return MergeReceipt(
                MergeOutcome.REFUSED, reason="PR or bound policy changed; re-evaluate on the next sweep"
            )
        # Forgejo pins the head, not the base. Its native required reviews and checks still apply.
        # Never queue, delete, force, rebase or repair on rejection.
        try:
            merger.merge(
                request.pr, head_sha=request.head_sha, message="", style=request.method, delete_branch_after_merge=False
            )
        except ForgejoMergeNeedsUpdate:
            return MergeReceipt(MergeOutcome.NEEDS_UPDATE)
        except ForgejoMergeRebaseConflict as exc:
            return MergeReceipt(MergeOutcome.REBASE_CONFLICT, conflict=exc)
        except ForgejoError as exc:
            log.warning("%s could not confirm protected merge for #%s: %s", service.job_id, request.pr, exc)
            return MergeReceipt(MergeOutcome.UNCONFIRMED, reason="Forgejo did not acknowledge the squash")
        _retire_pulls(merger, final, grant.repo)
        return MergeReceipt(MergeOutcome.MERGED, pull=final, reason="Squash accepted by Forgejo")

    def consider(
        self,
        pr: PullRequest,
        chart: StateChart,
        now: datetime,
        *,
        handoff: bool,
        readiness: Readiness,
        entity: str,
        opened: list[PullRequest] | None = None,
    ) -> MergeReceipt:
        service = self.watch.service
        target = service.bound.target or {}

        def decide(facts: dict[str, Any], phase: str) -> dict[str, Any]:
            # An already-applied bundle may pin the older, strict Landing record.
            # Keep the full facts for the host's effect fences.
            observation = facts
            fields = chart.observation_fields
            if fields is not None and "owner_is_conversation" not in fields:
                observation = {key: value for key, value in facts.items() if key != "owner_is_conversation"}
            result = chart.decide(observation)
            service.store.record_decision(
                service.job_id,
                entity,
                facts["head_sha"],
                chart.trace(result),
                now,
                decision_slot="landing",
                phase=phase,
                target_scope=target_scope(target),
                invoked_from=target.get("invoked_from"),
            )
            return result

        try:
            result = decide(self._scope(pr, handoff=handoff), "scope")
            if result.get("action") != "observe":
                return MergeReceipt(MergeOutcome.WAIT)  # Scope cannot authorize a write.
            live, facts = self._observe(pr, handoff=handoff, opened=opened)
            result = decide(facts, "settled")
            if result.get("action") != "squash":
                return MergeReceipt(MergeOutcome.WAIT)
            request = LandingRequest.from_decision(result, facts)
            if request is None or _pins(live) != _pins(pr):
                receipt = MergeReceipt(
                    MergeOutcome.REFUSED, reason="Landing request did not match the pinned observation"
                )
            else:
                receipt = self._execute(request, live, facts, now, readiness)
        except (CheckoutError, ForgejoError, ValueError, StarlarkError) as exc:
            log.warning("%s could not settle protected landing for #%s: %s", service.job_id, pr.number, exc)
            receipt = MergeReceipt(MergeOutcome.REFUSED, reason="Landing preflight could not observe live evidence")
        service.store.record_transition(
            service.job_id,
            "landing_effect",
            f"pr:{pr.number}",
            "squashed" if receipt.outcome == MergeOutcome.MERGED else "declined",
            receipt.reason or receipt.outcome,
            now,
            terminal=True,
        )
        return receipt
