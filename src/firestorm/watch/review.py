"""A `forgejo_pull_requests` source: review every pull request that is the reviewer's turn.

A sweep reads the forge, decides whose turn every open pull request is, and starts
one critic per free slot. The agent judges; this posts.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from firestorm import storms
from firestorm.bundles.prompt_fragments import director_context
from firestorm.bundles.runtime import FlowError
from firestorm.watch import commands
from firestorm.watch.checkout import CheckoutError, Fetched
from firestorm.watch.config import LEDGER, MEND, SUPERVISE, TRACKER_BY_KIND, WatchConfig, resolve_credential
from firestorm.watch.forgejo import ForgejoError, PullRequest, Review
from firestorm.watch.policy import Decision, decide, hold, scope
from firestorm.watch.rebase import SHA
from firestorm.watch.review_workflow import ReviewWorkflow, render_actor
from firestorm.watch.scheduler import Request

EVENTS = {"approve": "APPROVED", "request_changes": "REQUEST_CHANGES"}


class Reviewing:
    owed = "a verdict"

    def __init__(self, service: Any, config: WatchConfig) -> None:
        self.service = service
        self.token = resolve_credential(config.credential, service.environ)
        self.forgejo = service.forge(config, self.token)
        # A review under another login is one neither this job nor a merge queue will ever see.
        login = self.forgejo.whoami()
        if login != config.login:
            raise ValueError(f"the credential authenticates as {login!r}, not {config.login!r}")
        self.checkout = service.checkout_for(config, service.instance_root / "watch" / service.job_id)
        self.cases = service.store
        self.workflows = ReviewWorkflow(self)
        self._restack_cache: dict[int, tuple[tuple[str, str, str, frozenset[str]], bool]] = {}

    @property
    def config(self) -> WatchConfig:
        return self.service.config

    def running(self) -> list[Any]:
        return self.cases.running(self.config.id)

    def result(self, activation_id: str) -> dict[str, Any] | None:
        return self.service.web_store.pr_review_for_activation(activation_id)

    def retire(self, pr: int) -> None:
        self.cases.retire(self.config.id, pr)

    def finish(self, activation_id: str, state: str, *, now: datetime, **fields: Any) -> None:
        self.cases.finish_case(activation_id, state, now=now, **fields)

    async def abandoned(self, case: Any, now: datetime, detail: str) -> dict[str, Any]:
        return await self.service.close(case.activation_id, "failed", now, detail=detail)

    def wants_replay(self, now: datetime, *, freed: bool = False) -> bool:
        return self.workflows.wants_replay(now, freed=freed)

    def deadline_elapsed(self, case: Any, now: datetime) -> bool:
        return self.workflows.expired(case.activation_id, now)

    async def expire(self, case: Any, now: datetime) -> dict[str, Any]:
        return await self._preempt(case, now, reason="flow actor deadline elapsed", state="expired")

    # -- sweeping -----------------------------------------------------------

    def _managed_scope(self) -> tuple[set[str], set[str], list[WatchConfig]]:
        authors, branches, restacks = set(), set(), []
        managed = {f"{TRACKER_BY_KIND[kind]}:{self.config.repo}" for kind in (LEDGER, MEND, SUPERVISE)}
        web = self.service.web_store
        for job in web.jobs():
            if job["tracker"] not in managed:
                continue
            try:
                settings = commands.job_settings(web, job["id"], instance_root=self.service.instance_root)
            except ValueError:
                continue
            if settings.repo_key != self.config.repo_key or not settings.enabled:
                continue
            authors.add(settings.login)
            if settings.kind == SUPERVISE:
                branches.update(row.branch for row in self.cases.q.supervisor_branches(watch_id=job["id"]))
                if settings.rebase and "mend" in settings.minions and job["state"] not in (*storms.HELD, storms.DONE):
                    restacks.append(settings)
        branches.discard(self.config.trusted_ref)
        return authors, branches, restacks

    def _awaiting_rebase(self, pr: PullRequest, restacks: list[WatchConfig], *, managed: bool) -> bool:
        if managed and not pr.mergeable and self.checkout.pull_merges_cleanly(pr, self.config.trusted_ref) is False:
            return True
        if (
            pr.head_repo != self.config.repo
            or pr.base_repo != self.config.repo
            or not SHA.fullmatch(pr.head_sha)
            or not SHA.fullmatch(pr.base_sha)
        ):
            return False
        tips = set()
        for storm in restacks:
            if storm.login != pr.author:
                continue
            key = dict(watch_id=storm.id, pr=pr.number, head_sha=pr.head_sha, base_sha=pr.base_sha)
            row = self.cases.q.rebase_at_head(**key)
            if row and (row.state == "running" or (row.state == "pending" and self.cases.q.rebase_requested(**key))):
                return True
            if not storm.rebase.automatic or not self.cases.q.assigned_supervisor_pull(
                watch_id=storm.id, pr=pr.number, base=pr.base_ref
            ):
                continue
            tips.update(
                row.sha
                for row in self.cases.q.known_branch_tips(
                    repo_key=storm.repo_key, watch_id=storm.id, branch=pr.base_ref, pr=pr.number
                ).fetchall()
                if SHA.fullmatch(row.sha) and row.sha != pr.base_sha
            )
        if not tips:
            return False
        key = (pr.head_sha, pr.base_ref, pr.base_sha, frozenset(tips))
        cached = self._restack_cache.get(pr.number)
        if cached and cached[0] == key:
            return cached[1]
        try:
            fetched = self.checkout.local_pull(pr.head_sha, pr.base_sha) or self.checkout.fetch(
                pr.number, pr.base_ref, self.config.trusted_ref
            )
            if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
                return False
            fork = self.checkout.fork_point(fetched, tips)
            rewritten = fork != fetched.merge_base and self.checkout.merge_base(fork, fetched.base_sha) != fork
        except CheckoutError:
            return False
        self._restack_cache[pr.number] = (key, rewritten)
        return rewritten

    async def sweep(self, now: datetime, summary: dict[str, Any]) -> None:
        policy, watch_id = self.config.policy, self.config.id
        self.workflows.begin_sweep(now)
        authors, branches, restacks = self._managed_scope()
        pulls = sorted(self.forgejo.open_pulls(), key=lambda pr: pr.number)
        opened = {pr.number: pr for pr in pulls}
        self._restack_cache = {number: cached for number, cached in self._restack_cache.items() if number in opened}
        requests = {request.pr: request for request in self.cases.open_review_requests(watch_id)}
        self.workflows.reconcile(opened)
        for case in self.running():
            pr = opened.get(case.pr)
            future = self.cases.q.workflow_future(activation_id=case.activation_id)
            if future and self.workflows.expired(case.activation_id, now):
                await self.expire(case, now)
            elif (
                pr is None
                or self._superseded(pr, case, now)
                or (future and not self.workflows.running_in(future.run_id))
            ):
                await self._preempt(case, now, requests.get(case.pr))
        summary["open"] = len(pulls)
        observations, ready = [], []
        target = self.service.bound.target or {}
        custom_flow = self.service.bound.rule_workflow and target.get("implementation") and not target.get("adapter")
        for pr in pulls:
            decision = scope(
                pr,
                now=now,
                policy=policy,
                active_hold=self.cases.pull_held(self.config.repo_key, pr.number),
                chart=self.service.bound.turn_chart,
            )
            reviews: list[Review] = []
            ci_state, contexts = "none", []
            if decision is None:
                managed = pr.base_repo == self.config.repo and (
                    pr.base_ref in branches or (pr.head_repo == self.config.repo and pr.author in authors)
                )
                awaiting = self._awaiting_rebase(pr, restacks, managed=managed)
                if not awaiting:
                    reviews = self.workflows.current_reviews(pr, self.forgejo.reviews(pr.number))
                    ci_state, contexts = self.forgejo.ci(pr.head_sha)
                decision = (
                    Decision("reviewer", "custom pull flow", dispatch=True)
                    if custom_flow and not awaiting
                    else decide(
                        pr,
                        reviews,
                        now=now,
                        policy=policy,
                        first_seen=self.cases.observe_head(watch_id, pr.number, pr.head_sha, now),
                        cases=self.cases.views(watch_id, pr.number, pr.head_sha),
                        equivalent_heads=self.cases.equivalent_heads(self.config.repo_key, pr.number, pr.head_sha),
                        managed=managed,
                        awaiting_rebase=awaiting,
                        chart=self.service.bound.turn_chart,
                    )
                )
            observations.append(
                {
                    "pr": pr.number,
                    "title": pr.title,
                    "head_sha": pr.head_sha,
                    "turn": decision.turn,
                    "reason": decision.reason,
                    "trace": decision.trace,
                }
            )
            run = self.workflows.run(pr)
            recovering = run and run.state == "running" and self.workflows.publication(run, reviews)
            if decision.dispatch or recovering:
                ready.append((pr, reviews, ci_state, contexts, decision, observations[-1]))
        self.cases.replace_observations(watch_id, observations, now)
        requests = {request.pr: request for request in self.cases.open_review_requests(watch_id)}
        turns = {row["pr"]: row for row in observations}
        for number, request in requests.items():
            row = turns.get(number)
            if row is None:
                self.cases.tell_requester(
                    request,
                    "closed",
                    f"Review of #{number} will not happen: the pull request is no longer open.",
                    now,
                    close=True,
                    ambient=True,
                )
            elif row["turn"] != "reviewer":
                self.cases.tell_requester(
                    request,
                    "held",
                    f"Review of #{number} is not the reviewer's turn: "
                    f"{row['turn']}, {row['reason']}. It starts when it is.",
                    now,
                    ambient=True,
                )
        offers = []
        for item in ready:
            pr, reviews = item[:2]
            args = (*item[:5], requests.get(pr.number))
            if self.service.bound.rule_workflow or self.workflows.run(pr):
                try:
                    offers.extend(self.workflows.requests(pr, reviews, args, now))
                except (CheckoutError, ForgejoError, ValueError) as exc:
                    self.cases.note(watch_id, pr.number, str(exc)[:300])
            else:
                offers.append(self._request(*args))
        self.service.offer(offers, now)

    def request_class(self, _case: Any) -> str:
        return "review"

    def _request(
        self,
        pr: PullRequest,
        reviews: list[Review],
        ci_state: str,
        contexts: list[dict[str, str]],
        decision: Decision,
        asked: Any = None,
        *,
        future: tuple[str, str, str] | None = None,
        template: str | None = None,
        report_protocol: str = "",
        pinned_directions: str = "",
        pinned_context: dict[str, Any] | None = None,
        expires_at: datetime | None = None,
        inputs: dict[str, Any] | None = None,
        actor: dict[str, Any] | None = None,
    ) -> Request:
        async def start(slot: int, now: datetime) -> dict[str, Any]:
            if future and not self.workflows.running_in(future[0]):
                return {"activation_id": None, "reason": "flow was superseded while queued"}
            remaining = int((expires_at - now).total_seconds()) if expires_at is not None else None
            if remaining is not None and remaining < 1:
                return {"activation_id": None, "reason": "flow actor deadline elapsed in queue"}
            limits = actor
            if actor is not None and remaining is not None:
                budget = actor["budget"]
                limits = {
                    **actor,
                    "budget": {
                        **budget,
                        "max_elapsed_seconds": min(remaining, budget.get("max_elapsed_seconds", remaining)),
                    },
                }
            try:
                started = await self._dispatch(
                    pr,
                    reviews,
                    ci_state,
                    contexts,
                    decision,
                    slot,
                    now,
                    asked,
                    future=future,
                    template=template,
                    report_protocol=report_protocol,
                    pinned_directions=pinned_directions,
                    pinned_context=pinned_context,
                    inputs=inputs,
                    actor=limits,
                )
            except FlowError as exc:
                if future is None:
                    raise
                self.workflows.fail(future[0], pr.number, exc)
                return {"activation_id": None, "reason": str(exc)[:300]}
            except (CheckoutError, ValueError) as exc:
                started = {"activation_id": None, "reason": f"checkout failed: {exc}"[:300]}
            self.cases.note(self.config.id, pr.number, started["reason"])
            if asked is not None and future is None:
                self.cases.tell_requester(
                    asked,
                    "started" if started["activation_id"] else "failed",
                    f"Review of #{pr.number} at {pr.head_sha[:10]} started ({started['activation_id']}); you hear "
                    "its verdict."
                    if started["activation_id"]
                    else f"Review of #{pr.number} could not start: {started['reason']}. It is tried again.",
                    now,
                    ambient=True,
                )
            return started

        def note(said: str) -> None:
            self.cases.note(self.config.id, pr.number, said)
            if asked is not None:
                self.cases.tell_requester(
                    asked,
                    "waiting",
                    f"Review of #{pr.number} is queued: {said}.",
                    datetime.now(timezone.utc),
                    ambient=True,
                )

        return Request(
            job_id=self.config.id,
            key=f"pr:{pr.number}:{future[1]}" if future else f"pr:{pr.number}",
            request_class="review",
            role=self.config.role,
            reason=decision.reason,
            start=start,
            note=note,
            requested=asked is not None,
        )

    def _storm_instructions(self, pr: PullRequest, *, bundle=None) -> str:
        """Use recorded branch ownership and the current director-authored workflow, never PR claims."""
        web = self.service.web_store
        candidates = [
            (job["id"], {row.branch for row in self.cases.q.supervisor_branches(watch_id=job["id"])})
            for job in web.jobs()
            if job["tracker"] == f"goal:{self.config.repo}"
        ]
        for ref, repo in ((pr.base_ref, pr.base_repo), (pr.head_ref, pr.head_repo)):
            if repo != self.config.repo or ref == self.config.trusted_ref:
                continue
            owners = []
            for job, branches in candidates:
                if ref not in branches:
                    continue
                try:
                    settings = commands.job_settings(web, job)
                except ValueError:
                    continue
                if settings.forgejo_url.rstrip("/") == self.config.forgejo_url.rstrip("/") and settings.goal:
                    owners.append((job, settings))
            if len(owners) == 1:
                job, settings = owners[0]
                return director_context(
                    bundle if bundle is not None else self.service.bound.bundle,
                    web.director_directives(job),
                    settings.subgoals,
                    storm=job,
                    goal=settings.goal,
                )
        return ""

    def actor_context(
        self,
        pr: PullRequest,
        reviews: list[Review],
        ci_state: str,
        contexts: list[dict[str, str]],
        decision: Decision,
        asked: Any,
        fetched: Fetched,
        *,
        forge_access: bool,
    ) -> dict[str, Any]:
        config = self.config
        return {
            "repo": config.repo,
            "pr": pr.number,
            "title": pr.title,
            "author": pr.author,
            "head_ref": pr.head_ref,
            "head_sha": pr.head_sha,
            "base_ref": pr.base_ref,
            "base_sha": fetched.base_sha,
            "merge_base": fetched.merge_base,
            "trusted_ref": config.trusted_ref,
            "trusted_sha": fetched.trusted_sha,
            "labels": list(pr.labels),
            "ci_state": ci_state,
            "ci_contexts": contexts[:24],
            "last_reviewed_sha": decision.last_reviewed_sha,
            "skill": config.skill,
            "forge_access": forge_access,
            "body": pr.body[:16000],
            "reviews": [
                {"user": review.user, "state": review.state, "commit_id": review.commit_id, "body": review.body[:3000]}
                for review in reviews[-8:]
            ],
            "requested_by": asked.requester if asked is not None else "",
            "request_note": asked.note[:6000] if asked is not None else "",
        }

    async def _dispatch(
        self,
        pr: PullRequest,
        reviews: list[Review],
        ci_state: str,
        contexts: list[dict[str, str]],
        decision: Decision,
        slot: int,
        now: datetime,
        asked: Any = None,
        *,
        future: tuple[str, str, str] | None = None,
        template: str | None = None,
        report_protocol: str = "",
        pinned_directions: str = "",
        pinned_context: dict[str, Any] | None = None,
        inputs: dict[str, Any] | None = None,
        actor: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        config = self.config
        if self.cases.pull_held(config.repo_key, pr.number):
            return {"activation_id": None, "reason": "pull request held by a Firestorm activation"}
        fetched = self.checkout.fetch(pr.number, pr.base_ref, config.trusted_ref)
        if fetched.head_sha != pr.head_sha or (future and fetched.base_sha != pr.base_sha):
            return {"activation_id": None, "reason": "head moved during the sweep"}
        attempt = self.cases.next_attempt(config.id, pr.number, pr.head_sha)
        activation_id = self.service.activation_id("cr", pr.number, pr.head_sha, attempt)
        context = pinned_context or self.actor_context(
            pr,
            reviews,
            ci_state,
            contexts,
            decision,
            asked,
            fetched,
            forge_access=config.agent_token and future is None,
        )
        prompt = render_actor(template, context, inputs or {}, report_protocol) if template is not None else None
        self.service.workspace(slot, pr.head_sha)
        worktree = self.checkout.prepare_slot(slot, pr.head_sha)
        reason = await self.service.launch(
            activation_id=activation_id,
            task_ref=f"pr:{pr.number}@{pr.head_sha}",
            tasking=f"Review #{pr.number} ({future[1]}): {pr.title}" if future else f"Review #{pr.number}: {pr.title}",
            worktree=worktree,
            context=context,
            now=now,
            prompt_prefix=self._storm_instructions(pr) if future is None else pinned_directions,
            prompt_override=prompt,
            actor_override=actor,
            record=lambda **packet: self.cases.start_case(
                activation_id=activation_id,
                watch_id=config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_ref=pr.base_ref,
                base_sha=fetched.base_sha,
                attempt=attempt,
                slot=slot,
                now=now,
                future=future,
                **packet,
            ),
            forge=(
                {"token": self.token, "host": config.forgejo_url, "repo": config.repo}
                if config.agent_token and future is None
                else None
            ),
        )
        if reason:
            return {"activation_id": None, "reason": reason}
        return {"activation_id": activation_id, "reason": f"review started in slot {slot}"}

    # -- what becomes of a verdict -------------------------------------------

    def _base_only_advanced(self, pr: Any, case: Any) -> bool:
        """Whether the base moved only forward from what was reviewed, as a working branch does when
        its supervisor merges another pull request into it: the diff the critic read is unchanged.
        A base rewritten under it, or one whose history cannot be read, is not."""
        if not pr.mergeable and self.checkout.pull_merges_cleanly(pr, self.config.trusted_ref) is not True:
            return False
        known = self.checkout.merge_base(case.base_sha, pr.base_sha)
        if known is not None:
            return known == case.base_sha
        try:
            self.checkout.fetch(pr.number, pr.base_ref, self.config.trusted_ref)
        except (CheckoutError, ForgejoError):
            return False
        return self.checkout.merge_base(case.base_sha, pr.base_sha) == case.base_sha

    def _superseded(self, pr: PullRequest, case: Any, now: datetime) -> bool:
        return (
            pr.state != "open"
            or pr.merged
            or pr.wip
            or hold(pr, now=now, policy=self.config.policy)[1]
            or pr.head_sha != case.head_sha
            or pr.base_ref != case.base_ref
            or (
                pr.base_ref != self.config.trusted_ref
                and pr.base_sha != case.base_sha
                and not self._base_only_advanced(pr, case)
            )
        )

    async def _preempt(
        self,
        case: Any,
        now: datetime,
        asked: Any = None,
        *,
        reason: str = "superseded during review",
        state: str = "stale",
    ) -> dict[str, Any]:
        """Fence the exact superseded activation before reusing its slot."""
        socket = self.service.instance_root / "driver" / case.activation_id / "driver.sock"
        client = self.service.driver(socket)
        try:
            if (await client.summary()).get("agent_phase") != "settled":
                await client.interrupt_activation(
                    activation_id=case.activation_id,
                    outcome="cancelled",
                    role=self.config.role,
                    task_revision=None,
                    task_ref=f"pr:{case.pr}@{case.head_sha}",
                )
        except (OSError, RuntimeError):
            pass  # Close keeps the workspace leased until the runner accepts shutdown.
        outcome = await self.service.close(case.activation_id, state, now, detail=reason)
        if asked is not None:
            self.cases.tell_requester(
                asked,
                "stale",
                f"Review of #{case.pr} at {case.head_sha[:10]}: not posted: the pull request moved.",
                now,
                ambient=True,
            )
        return outcome

    def _post(
        self,
        case: Any,
        review: dict[str, Any],
        now: datetime,
        pr: PullRequest | None = None,
        *,
        sign: bool | None = None,
        event: str | None = None,
        manifest_id: str | None = None,
    ) -> dict[str, Any]:
        """Post one verdict if its pull request still is what was reviewed. Raises ForgejoError."""
        config = self.config
        pr = pr or self.forgejo.pull(case.pr)
        if self.cases.pull_held(config.repo_key, pr.number):
            return {"state": "held", "detail": "publication held by a Firestorm activation"}
        if self._superseded(pr, case, now):
            return {"state": "stale", "detail": "pull request moved before the verdict could be posted"}
        if config.dry_run:
            return {"state": "held", "detail": review["summary"]}
        body = review["body"]
        if sign if sign is not None else config.sign_reviews:
            # What this review was launched with, not what the job runs on by now. A review
            # started by a release that kept no such record is signed with what is known.
            packet = self.cases.packet(case.activation_id)
            launched = f" · bundle {manifest_id[:19]}" if manifest_id else ""
            if packet:
                actor = packet["actor"]
                source = actor.get("manifest_id")
                revision = f"bundle {source[:19]}" if source else f"workflow r{packet['graph_revision']}"
                launched = f" · {actor['provider']}/{actor['model']} · {revision}"
            body += f"\n\n<sub>firestorm {config.id} · {case.activation_id}{launched}</sub>"
        event = event or EVENTS[review["verdict"]]
        posted = self.forgejo.post_review(case.pr, event=event, commit_id=case.head_sha, body=body)
        if posted.user != config.login or posted.state != event or posted.commit_id != case.head_sha:
            return {
                "state": "failed",
                "review_id": posted.id,
                "review_url": posted.html_url,
                "detail": "forge recorded a different reviewer, state or commit",
            }
        return {"state": "posted", "review_id": posted.id, "review_url": posted.html_url, "detail": review["summary"]}

    async def deliver(self, case: Any, review: dict[str, Any], now: datetime) -> dict[str, Any]:
        if self.cases.q.workflow_future(activation_id=case.activation_id):
            if self.workflows.expired(case.activation_id, now, received_at=review.get("created_at")):
                return await self.service.close(
                    case.activation_id, "expired", now, detail="flow actor deadline elapsed"
                )
            state = "reported" if review["report"] is not None else "failed"
            return await self.service.close(case.activation_id, state, now, detail=review["summary"])
        if review["verdict"] == "no_verdict":
            self._answer(case, review, "no_verdict", None, now)
            return await self.service.close(
                case.activation_id, "no_verdict", now, verdict="no_verdict", detail=review["summary"]
            )
        try:
            pr = self.forgejo.pull(case.pr)
            outcome = self._post(case, review, now, pr)
        except ForgejoError as exc:
            # Left running: the verdict is durable and the next tick tries again.
            return {"activation_id": case.activation_id, "state": "running", "detail": str(exc)[:300]}
        self._answer(case, review, outcome["state"], outcome.get("review_url"), now, pr=pr)
        return await self.service.close(
            case.activation_id, outcome.pop("state"), now, verdict=review["verdict"], **outcome
        )

    def _automatic_answer(self, requester: str, pr: PullRequest, verdict: str) -> bool:
        """Whether the requester has an active assignment that already handles this verdict."""
        web = self.service.web_store
        job = web.job(requester)
        if (
            job is None
            or job["state"] in (*storms.HELD, storms.DONE)
            or job["tracker"] != f"{TRACKER_BY_KIND[SUPERVISE]}:{self.config.repo}"
        ):
            return False
        try:
            config = commands.job_settings(web, requester, instance_root=self.service.instance_root)
        except ValueError:
            return False
        if (
            config.kind != SUPERVISE
            or not config.enabled
            or config.repo_key != self.config.repo_key
            or pr.head_repo != config.repo
            or pr.base_repo != config.repo
            or pr.author != config.login
            or "mend" not in config.minions
            or not self.cases.q.assigned_supervisor_pull(watch_id=requester, pr=pr.number, base=pr.base_ref)
        ):
            return False
        if verdict == "request_changes":
            return True
        return (
            verdict == "approve"
            and pr.base_ref != config.trusted_ref
            and any(row.branch == pr.base_ref for row in self.cases.q.supervisor_branches(watch_id=requester))
        )

    def _answer(
        self,
        case: Any,
        review: dict[str, Any],
        state: str,
        url: str | None,
        now: datetime,
        *,
        pr: PullRequest | None = None,
        include_body: bool = False,
    ) -> None:
        """Tell whoever asked for this review its verdict, and close the ask."""
        asked = next(
            (request for request in self.cases.open_review_requests(self.config.id) if request.pr == case.pr), None
        )
        if asked is None:
            return
        posted = {
            "posted": "posted",
            "held": "held, not posted",
            "stale": "not posted: the pull request moved",
            "failed": "not posted: the forge refused it",
            "no_verdict": "no verdict",
            "withheld": "not posted by the flow",
        }.get(state, state)
        ambient = state in ("held", "stale") or (
            state == "posted" and pr is not None and self._automatic_answer(asked.requester, pr, review["verdict"])
        )
        self.cases.tell_requester(
            asked,
            "answered",
            f"Review of #{case.pr} at {case.head_sha[:10]}: "
            f"{review['verdict']} ({posted}{', ' + url if url else ''}). {review['summary']}"
            + ("\n\n" + review["body"][:6000] if include_body else ""),
            now,
            close=state in ("posted", "no_verdict", "withheld"),
            ambient=ambient,
        )

    def free(self, activation_id: str) -> None:
        """Remove a stopped review's worktree, unless another review now works in its slot."""
        case = self.service.store.case(activation_id)
        if case is not None and not any(other.slot == case.slot for other in self.running()):
            self.checkout.remove_worktree(self.checkout.slot(case.slot))

    def release(self, now: datetime) -> list[dict[str, Any]]:
        """Post what was held once its reason is gone: a dry run switched off. Also posts any
        approval an earlier release held for CI, which a reviewer no longer waits for."""
        released = []
        for case in self.cases.held(self.config.id):
            review = self.result(case.activation_id)
            try:
                pr = self.forgejo.pull(case.pr) if review else None
                outcome = (
                    self._post(case, review, now, pr)
                    if review
                    else {"state": "failed", "detail": "held verdict is no longer on record"}
                )
            except ForgejoError:
                continue
            state = outcome.pop("state")
            if (state, outcome.get("detail")) == (case.state, case.detail):
                continue
            self.cases.release_held(case.activation_id, state, now=now, **outcome)
            if review and state != case.state:
                self._answer(case, review, state, outcome.get("review_url"), now, pr=pr)
            if state != case.state:
                released.append({"activation_id": case.activation_id, "state": state, **outcome})
        return released
