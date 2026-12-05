"""Bind durable Starlark flow effects to a pull request watch."""

from __future__ import annotations

import json
import re
from collections import Counter, OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import jinja2

from firestorm.bundles.binding import actor_settings
from firestorm.bundles.manifest import Bundle, BundleError, read
from firestorm.bundles.prompt_fragments import packaged_fragments
from firestorm.bundles.runtime import FlowError, FlowHost, record
from firestorm.watch.checkout import CheckoutError
from firestorm.watch.forgejo import ForgejoError, PullRequest, Review

_ACTIVE = ("running", "held")
_REPLAY_BACKSTOP = timedelta(seconds=30)
_PUBLICATION = re.compile(r"^<!-- firestorm-workflow:([a-f0-9]{32}|[a-f0-9]{64}) -->$", re.MULTILINE)


def _pull_input(pr: PullRequest) -> dict[str, Any]:
    return {
        "number": pr.number,
        "title": pr.title,
        "author": pr.author,
        "state": pr.state,
        "wip": pr.wip,
        "merged": pr.merged,
        "head": pr.head_sha,
        "head_sha": pr.head_sha,
        "head_ref": pr.head_ref,
        "head_repo": pr.head_repo,
        "base_sha": pr.base_sha,
        "base_ref": pr.base_ref,
        "base_repo": pr.base_repo,
        "labels": list(pr.labels),
        "mergeable": pr.mergeable,
        "html_url": pr.html_url,
    }


def _digest(value: Any) -> str:
    return sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def _declared_actors(value: Any) -> set[str]:
    if isinstance(value, dict):
        if value.get("kind") == "actor_bundle":
            return {_digest(value)}
        return set().union(*(_declared_actors(member) for member in value.values()))
    if isinstance(value, list):
        return set().union(*(_declared_actors(member) for member in value))
    return set()


@dataclass(frozen=True)
class ReviewFlow:
    bundle: Bundle
    target: dict[str, Any]
    host: FlowHost

    @property
    def attrs(self) -> dict[str, Any]:
        return self.target["attr"]

    def identity(self, pr: PullRequest) -> tuple[str, str | None]:
        item = record(**_pull_input(pr))
        key = self.host.call(self.target["key"], item) if self.target.get("key") else f"{pr.number}@{pr.head_sha}"
        group = self.host.call(self.target["supersedes"], item) if self.target.get("supersedes") else None
        if not isinstance(key, str) or not key.strip() or len(key) > 512:
            raise FlowError("a flow key must return a nonempty string up to 512 characters")
        if group is not None and (not isinstance(group, str) or not group.strip() or len(group) > 512):
            raise FlowError("a flow supersession group must return a nonempty string up to 512 characters")
        return key, group

    def resources(self, pr: PullRequest) -> dict[str, Any]:
        specs = self.target.get("resources", {})
        if not isinstance(specs, dict):
            return {}
        ctx = record(attr=record(**self.attrs), item=record(**_pull_input(pr)), name=self.target["name"])
        return {name: self.host.call(spec, ctx) for name, spec in specs.items()}

    def replay_attrs(self) -> dict[str, Any]:
        return (self.attrs.get("workflow_options") or {}) if self.host.legacy else self.attrs

    @property
    def report_protocol(self) -> str:
        prompt = self.attrs.get("report_protocol") or {}
        digest = prompt.get("digest") or self.bundle.manifest.get("prompt_fragments", {}).get("review_report")
        return self.bundle.layers[digest] if digest else packaged_fragments()["review_report"]


class ReviewWorkflow:
    def __init__(self, review: Any) -> None:
        self.review = review
        self._prepared: ReviewFlow | None = None
        self._base_checks: OrderedDict[tuple, bool] = OrderedDict()

    def _load(self, manifest_id: str) -> ReviewFlow:
        if self._prepared is not None and self._prepared.bundle.manifest_id == manifest_id:
            return self._prepared
        path = self.review.service.instance_root / "bundles" / manifest_id.removeprefix("sha256:")
        try:
            bundle = read(path)
        except (BundleError, OSError) as exc:
            raise FlowError(f"cannot load the pinned flow bundle {manifest_id}: {exc}") from exc
        name = self.review.config.id
        target = next(
            (flow for flowset in bundle.manifest["flowsets"] for flow in flowset["flows"] if flow["name"] == name),
            None,
        )
        implementation = target and (target["attr"].get("workflow") or target.get("implementation"))
        if not implementation:
            raise FlowError(f"bundle {manifest_id} does not declare a pull flow for {name}")
        self._prepared = ReviewFlow(bundle, target, FlowHost(bundle, implementation))
        return self._prepared

    def _snapshot_matches(self, pr: PullRequest, run: Any) -> bool:
        if pr.state != "open" or pr.merged or pr.head_sha != run.head_sha or pr.base_ref != run.base_ref:
            return False
        if pr.base_sha == run.base_sha:
            return True
        patch = json.loads(run.event_json).get("change", {}).get("patch")
        if not patch:
            return False
        key = (pr.number, pr.base_ref, pr.head_sha, pr.base_sha, run.base_sha, patch["from_sha"], pr.mergeable)
        if key in self._base_checks:
            self._base_checks.move_to_end(key)
            return self._base_checks[key]
        checkout = self.review.checkout
        fetched = checkout.local_pull(pr.head_sha, pr.base_sha) or checkout.fetch(
            pr.number, pr.base_ref, self.review.config.trusted_ref
        )
        if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
            raise CheckoutError("pull request moved while checking the flow snapshot")
        matches = (
            fetched.merge_base == patch["from_sha"]
            and checkout.merge_base(run.base_sha, pr.base_sha) == run.base_sha
        )
        if matches and not pr.mergeable:
            clean = checkout.pull_merges_cleanly(pr, self.review.config.trusted_ref)
            if clean is None:
                return False
            matches = clean
        self._base_checks[key] = matches
        if len(self._base_checks) > 256:
            self._base_checks.popitem(last=False)
        return matches

    def _matches(self, pr: PullRequest, run: Any) -> bool:
        if run.state == "failed" and run.manifest_id != self.review.service.bound.manifest_id:
            return False
        if not self._snapshot_matches(pr, run):
            return False
        if run.flow_key is None or run.state == "failed":
            return True
        try:
            return (run.flow_key, run.supersession_group) == self._load(run.manifest_id).identity(pr)
        except FlowError:
            # The stored run owns this snapshot. Failing its replay records the actionable error.
            return True

    def run(self, pr: PullRequest) -> Any:
        rows = self.review.cases.q.workflow_matching_runs(
            watch_id=self.review.config.id, pr=pr.number, head_sha=pr.head_sha, base_ref=pr.base_ref
        )
        return next((row for row in rows if self._matches(pr, row)), None)

    def wants_replay(self, now: datetime, *, freed: bool) -> bool:
        return bool(
            self.review.cases.q.workflow_replay_due(
                watch_id=self.review.config.id, freed=freed, now=now.astimezone(UTC).isoformat()
            )
        )

    def begin_sweep(self, now: datetime) -> None:
        cases = self.review.cases
        with cases.db:
            cases.q.defer_due_workflows(
                watch_id=self.review.config.id,
                now=now.astimezone(UTC).isoformat(),
                next_replay_at=(now + _REPLAY_BACKSTOP).astimezone(UTC).isoformat(),
            )

    def reconcile(self, opened: dict[int, PullRequest]) -> None:
        cases = self.review.cases
        rows = cases.q.live_workflow_runs(watch_id=self.review.config.id).fetchall()
        stale = [run.id for run in rows if (pr := opened.get(run.pr)) is None or not self._matches(pr, run)]
        with cases.db:
            for run_id in stale:
                cases.q.finish_workflow_run(id=run_id, state="stale", result_json=None)

    def _schedule(self, run_id: str, wake_at: datetime) -> None:
        with self.review.cases.db:
            self.review.cases.q.schedule_workflow_replay(
                id=run_id, next_replay_at=wake_at.astimezone(UTC).isoformat()
            )

    def running_in(self, run_id: str) -> bool:
        run = self.review.cases.q.workflow_run_by_id(id=run_id)
        return bool(run and run.state in _ACTIVE)

    def expired(self, activation_id: str, now: datetime, *, received_at: str | None = None) -> bool:
        queries = self.review.cases.q
        if not (future := queries.workflow_future(activation_id=activation_id)):
            return False
        effect = queries.workflow_effect(run_id=future.run_id, future_key=future.future_key)
        if effect is None or now < (deadline := datetime.fromisoformat(effect.expires_at)):
            return False
        if received_at:
            received = datetime.fromisoformat(received_at)
            return (received if received.tzinfo else received.replace(tzinfo=UTC)) >= deadline
        return True

    def current_reviews(self, pr: PullRequest, reviews: list[Review]) -> list[Review]:
        """Exclude known publications for prior snapshots of an otherwise identical head."""
        result = []
        for entry in reviews:
            if entry.user == self.review.config.login and entry.commit_id == pr.head_sha:
                marker = _PUBLICATION.search(entry.body)
                if marker:
                    run = self.review.cases.q.workflow_run_by_id(id=marker[1])
                    if (
                        run and run.pr == pr.number and run.watch_id == self.review.config.id
                        and (run.state == "stale" or not self._matches(pr, run))
                    ):
                        continue
            result.append(entry)
        return result

    def publication(self, run: Any, reviews: list[Review]) -> Review | None:
        marker = f"<!-- firestorm-workflow:{run.id} -->"
        return next(
            (
                entry
                for entry in reviews
                if entry.user == self.review.config.login and entry.commit_id == run.head_sha and marker in entry.body
            ),
            None,
        )

    def _change(self, pr: PullRequest, fetched: Any, manifest_id: str, *, legacy: bool) -> dict[str, Any]:
        review = self.review
        patch = review.checkout.patch(fetched.merge_base, fetched.head_sha)
        change = {
            "head_sha": pr.head_sha,
            "base_sha": pr.base_sha,
            "patch": patch,
            "previous": None,
        }
        past = review.cases.q.last_reviewed_workflow(watch_id=review.config.id, pr=pr.number)
        if past:
            prior = json.loads(past.event_json)["change"]["patch"]
            previous_patch = None
            if review.checkout.merge_base(past.head_sha, fetched.head_sha) == past.head_sha:
                previous_patch = review.checkout.patch(past.head_sha, fetched.head_sha)
            change["previous"] = {
                "base_ref": past.base_ref,
                "base_sha": past.base_sha,
                "base_ancestor": review.checkout.merge_base(past.base_sha, fetched.base_sha) == past.base_sha,
                "manifest_id": past.manifest_id,
                "merge_base": prior["from_sha"],
                "head_sha": past.head_sha,
                "patch_since": previous_patch,
                "review": json.loads(past.result_json),
            }
        if legacy:
            # Historic bundles consumed these fields, so a freshly pinned old definition still replays.
            previous = change["previous"]
            incremental = bool(
                previous
                and previous["base_ref"] == pr.base_ref
                and previous["manifest_id"] == manifest_id
                and previous["merge_base"] == fetched.merge_base
                and previous["patch_since"] is not None
            )
            change["novelty"] = {**(previous["patch_since"] if incremental else patch), "full": not incremental}
            change["previous_review"] = previous["review"] if incremental else None
        return change

    def _start(self, pr: PullRequest, reviews: list[Review], args: tuple[Any, ...]) -> Any:
        review, watch_id = self.review, self.review.config.id
        manifest_id = review.service.bound.manifest_id
        fetched = review.checkout.fetch(pr.number, pr.base_ref, review.config.trusted_ref)
        if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
            raise CheckoutError("pull request moved while snapshotting the review flow")
        error = None
        key, group, resources, legacy = f"{pr.number}@{pr.head_sha}", None, {}, False
        pinned_directions = ""
        try:
            binding = self._load(manifest_id)
            key, group = binding.identity(pr)
            resources = binding.resources(pr)
            legacy = binding.host.legacy
            pinned_directions = review._storm_instructions(pr, bundle=binding.bundle)
        except FlowError as exc:
            error = str(exc)
        event = {
            "change": self._change(pr, fetched, manifest_id, legacy=legacy),
            "pr": _pull_input(pr),
            "manifest_id": manifest_id,
            "resources": resources,
            "director_context": pinned_directions,
            "actor_context": review.actor_context(pr, reviews, *args[2:6], fetched, forge_access=False),
            "ci": {"state": args[2], "contexts": args[3]},
            "reviews": [
                {"user": review.user, "state": review.state, "commit_id": review.commit_id, "body": review.body[:3000]}
                for review in reviews[-24:]
            ],
            "args": {
                "requested_by": args[5].requester,
                "note": args[5].note[:6000],
            }
            if args[5] is not None
            else {},
        }
        run_id = uuid4().hex
        with review.cases.db:
            review.cases.q.stale_failed_workflow_revision(watch_id=watch_id, pr=pr.number, manifest_id=manifest_id)
            inserted = review.cases.q.insert_workflow_run(
                id=run_id,
                watch_id=watch_id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_ref=pr.base_ref,
                base_sha=pr.base_sha,
                manifest_id=manifest_id,
                event_json=json.dumps(event),
                flow_key=key,
                supersession_group=group,
            )
            if inserted and group is not None:
                review.cases.q.supersede_workflow_group(watch_id=watch_id, supersession_group=group, id=run_id)
            if inserted and error:
                self._finish(run_id, "failed", {"error": error})
        return review.cases.q.workflow_run_by_id(id=run_id) if inserted else self.run(pr)

    def _finish(self, run_id: str, state: str, result: Any) -> None:
        with self.review.cases.db:
            self.review.cases.q.finish_workflow_run(id=run_id, state=state, result_json=json.dumps(result))

    def fail(self, run_id: str, pr: int, error: FlowError) -> None:
        detail = str(error)
        self._finish(run_id, "failed", {"error": detail})
        self.review.cases.note(self.review.config.id, pr, f"flow failed: {detail}"[:300])

    def requests(self, pr: PullRequest, reviews: list[Review], args: tuple[Any, ...], now: datetime) -> list[Any]:
        run = self.run(pr) or self._start(pr, reviews, args)
        if run.state not in _ACTIVE:
            result = json.loads(run.result_json) if run.result_json else {}
            detail = result.get("error") if isinstance(result, dict) else None
            self.review.cases.note(
                self.review.config.id, pr.number, f"flow {run.state}: {detail}"[:300] if detail else f"flow {run.state}"
            )
            return []
        try:
            return self._requests(run, pr, reviews, args, now)
        except FlowError as exc:
            self.fail(run.id, pr.number, exc)
            return []
        except (CheckoutError, ForgejoError):
            self._schedule(run.id, now + _REPLAY_BACKSTOP)
            raise

    def _requests(
        self, run: Any, pr: PullRequest, reviews: list[Review], args: tuple[Any, ...], now: datetime
    ) -> list[Any]:
        review = self.review
        binding = self._load(run.manifest_id)
        binding.identity(pr)
        rows = [row for row in review.cases.q.workflow_futures(run_id=run.id).fetchall() if row.state != "retired"]
        attempts = Counter(row.future_key for row in rows)
        latest = {row.future_key: row for row in rows}
        first = {row.future_key: row for row in reversed(rows)}
        effects = {effect.future_key: effect for effect in review.cases.q.workflow_effects(run_id=run.id)}
        settled: dict[str, Any] = {}
        event = json.loads(run.event_json)
        attrs = binding.replay_attrs()
        declared_actors = _declared_actors(binding.attrs)
        for _ in range(33):  # Each synchronous replay must settle one of the 32 possible futures.
            plan = binding.host.replay(event, attrs, settled, resources=event.get("resources"))
            offers, timestamp, fingerprints = [], len(settled), {}
            next_wakeups = [now + _REPLAY_BACKSTOP]
            for key, request in plan["actors"].items():
                if _digest(request["actor"]) not in declared_actors:
                    raise FlowError(f"actor future {key} must select an actor bundle declared on the target")
                fingerprint = fingerprints[key] = _digest(request)
                effect = effects.get(key)
                row = latest.get(key)
                if (
                    row
                    and row.request_hash != fingerprint
                    and not (
                        binding.host.legacy
                        and row.request_hash == _digest({name: request[name] for name in ("actor", "inputs")})
                    )
                ):
                    raise FlowError(f"flow reused actor future {key} with different inputs")
                if effect is None:
                    start = datetime.fromisoformat(first[key].started_at) if key in first else now
                    expires_at = start + timedelta(seconds=request["deadline"])
                    with review.cases.db:
                        review.cases.q.insert_workflow_effect(
                            run_id=run.id, future_key=key, request_hash=fingerprint, expires_at=expires_at.isoformat()
                        )
                    effect = effects[key] = review.cases.q.workflow_effect(run_id=run.id, future_key=key)
                if effect.request_hash != fingerprint:
                    raise FlowError(f"flow reused actor future {key} with different inputs")
                expires_at = datetime.fromisoformat(effect.expires_at)
                if key in settled:
                    continue
                if row and row.state == "reported":
                    submitted = review.result(row.activation_id)
                    if not submitted or not isinstance(submitted.get("report"), dict):
                        raise FlowError(f"settled actor future {key} has no structured report")
                    settled[key] = {"state": "reported", "report": submitted["report"]}
                    continue
                if now >= expires_at:
                    settled[key] = {"state": "expired", "report": None}
                    continue
                retry = request["retry"]
                next_wakeups.append(expires_at)
                if row and row.state == "running":
                    continue
                if row and attempts[key] >= retry["attempts"]:
                    settled[key] = {"state": row.state, "report": None}
                    continue
                if row and row.finished_at:
                    delay = min(retry["cap"], retry["initial"] * 2 ** (attempts[key] - 1))
                    ready_at = datetime.fromisoformat(row.finished_at) + timedelta(seconds=delay)
                    if now < ready_at:
                        next_wakeups.append(ready_at)
                        continue
                offers.append((key, request, expires_at))
            if len(settled) == timestamp:
                break
        else:
            raise FlowError("flow exceeded its synchronous replay limit")
        if set(effects) - plan["actors"].keys():
            raise FlowError("flow replay omitted a previously declared actor future")

        if plan["completions"]:
            [value] = plan["completions"]
            self._finish(run.id, "done", value)
            review.cases.note(review.config.id, pr.number, "flow done")
            return []
        if plan["publications"]:
            [publication] = plan["publications"]
            self._post(run, pr, reviews, publication, now, sign=binding.attrs.get("sign"), legacy=binding.host.legacy)
            return []
        self._schedule(run.id, min(next_wakeups))
        return [
            self._offer(run, key, request, expires_at, fingerprints[key], binding, args, event)
            for key, request, expires_at in offers
        ]

    def _offer(
        self,
        run: Any,
        key: str,
        request: dict[str, Any],
        expires_at: datetime,
        fingerprint: str,
        binding: ReviewFlow,
        args: tuple[Any, ...],
        event: dict[str, Any],
    ) -> Any:
        settings = actor_settings(request["actor"], binding.bundle.layers)
        template = settings["template_source"]
        if template is None:
            raise FlowError(f"pull future {key} needs a bundled prompt")
        return self.review._request(
            *args,
            future=(run.id, key, fingerprint),
            expires_at=expires_at,
            template=template,
            report_protocol=binding.report_protocol,
            pinned_directions=event.get("director_context", ""),
            pinned_context=event.get("actor_context"),
            inputs=request["inputs"],
            actor=settings["persona"] | {"tool_timeouts": settings["tool_timeouts"], "manifest_id": run.manifest_id},
        )

    def _post(
        self,
        run: Any,
        pr: PullRequest,
        reviews: list[Review],
        publication: dict[str, Any],
        now: datetime,
        *,
        sign: bool | None,
        legacy: bool,
    ) -> None:
        review = self.review
        result = publication["result"]
        verdict = result.get("verdict") if isinstance(result, dict) else None
        if verdict not in ("approve", "request_changes", "no_verdict"):
            raise FlowError("a pull flow publishes a verdict and a Markdown body")
        body, summary = result.get("body"), result.get("summary")
        if not isinstance(body, str) or not body.strip() or not isinstance(summary, str) or not summary.strip():
            raise FlowError("a pull flow publishes a nonempty body and summary")
        publish = publication["publish"]
        if publish is None and legacy:
            publish = verdict != "no_verdict"
        if type(publish) is not bool:
            raise FlowError("a pull flow must declare whether its result goes to the forge")
        limit = publication["max_body_chars"]
        if limit is None and legacy:
            limit = 59000
        if limit is not None:
            if type(limit) is not int or not 1 <= limit <= 64000:
                raise FlowError("post max_body_chars must be between 1 and 64000")
            if len(body) > limit:
                body = body[:limit] + "\n\nReview body truncated."
        if publish and len(body) > 64000:
            raise FlowError("pull flow publication exceeds the forge review size limit")
        case = SimpleNamespace(
            pr=pr.number,
            head_sha=run.head_sha,
            base_sha=run.base_sha,
            base_ref=run.base_ref,
            activation_id=run.id,
        )
        marker = f"<!-- firestorm-workflow:{run.id} -->"
        posted = self.publication(run, reviews)
        if posted:
            outcome = {"state": "posted", "review_url": posted.html_url}
        elif not publish:
            outcome = {"state": "no_verdict" if verdict == "no_verdict" else "withheld"}
        else:
            current = review.forgejo.pull(pr.number)
            if not self._matches(current, run):
                outcome = {"state": "stale"}
            else:
                outcome = review._post(
                    case,
                    {**result, "body": f"{body}\n\n{marker}"},
                    now,
                    current,
                    sign=sign,
                    event="COMMENT" if verdict == "no_verdict" else None,
                    manifest_id=run.manifest_id,
                )
        self._finish(run.id, outcome["state"], result)
        review.cases.note(review.config.id, pr.number, f"flow {outcome['state']}: {summary}"[:300])
        review._answer(case, result, outcome["state"], outcome.get("review_url"), now, pr=pr, include_body=True)


def render_actor(template: str, context: dict[str, Any], inputs: dict[str, Any], report_protocol: str) -> str:
    try:
        merged = {**inputs, **context}
        render = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).from_string
        instructions = render(report_protocol).render(**merged)
        return instructions + render(template).render(**merged)
    except jinja2.TemplateError as exc:
        raise FlowError(f"could not render flow actor prompt: {exc}") from exc
