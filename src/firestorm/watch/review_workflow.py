"""Bind durable Starlark flow effects to a pull request watch."""

from __future__ import annotations

import json
import logging
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterator
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import jinja2

from firestorm.bundles.binding import actor_settings, apply_param_values, review_implementation_ref
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import REVIEW_ROSTER_ATTR, Bundle, BundleError, read_pin
from firestorm.bundles.prompt_fragments import packaged_fragments
from firestorm.bundles.review_report import ACCEPTANCE_ACTOR, validate_acceptance_report
from firestorm.bundles.runtime import RuleError, actor_requests, is_graph, record
from firestorm.plugins.documents import DocumentStore
from firestorm.plugins.embeddings import EmbeddingClient
from firestorm.plugins.forgejo import ForgejoError, PullRequest, Review
from firestorm.plugins.git import CheckoutError
from firestorm.plugins.protocol import MAX_COROUTINE_FUTURES, HostAccess
from firestorm.plugins.values import valid_key
from firestorm.plugins.workflow_effects import SYNC_REPLAY_LIMIT, WORKFLOW_HOST_GRANTS, WorkflowHostEffects
from firestorm.pr_events import revision
from firestorm.runtime.activation import SessionFork
from firestorm.watch.pull_checkout import fetch_pull
from firestorm.watch.review_call import AGGREGATE_PHASE, OFFER_PHASE, PANEL_PLAN_HOST_EFFECTS, review_roster
from firestorm.watch.review_publication import PublicationPolicy, compatibility_policy
from firestorm.watch.review_publication import bind as bind_publication
from firestorm.watch.review_snapshot import base_advance_matches, reviewed_patch_changed, workflow_publication_id
from firestorm.watch.scheduler import Request

_ACTIVE = ("running", "held")
_REPLAY_BACKSTOP = timedelta(seconds=30)
_FINDING_ROUNDS = "finding_rounds"
_PREWALK = "prewalk"
_FORK_FIELDS = {"fork_from", "rewrite_opening_user"}
log = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkflowOffer:
    request: Request
    on_selected: Callable[[], None] | None = None

def _actor_expired(deadline: datetime, now: datetime, received_at: str | None) -> bool:
    if now < deadline:
        return False
    if not received_at:
        return True
    received = datetime.fromisoformat(received_at)
    return (received if received.tzinfo else received.replace(tzinfo=UTC)) >= deadline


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


def _requires_acceptance(attrs: dict[str, Any]) -> bool:
    return any(actor["name"] == ACCEPTANCE_ACTOR for actor in _declared_actors(attrs))


def _declared_actors(value: Any) -> Iterator[dict[str, Any]]:
    if isinstance(value, dict) and value.get("kind") == "actor_bundle":
        yield value
    elif isinstance(value, (dict, list)):
        for member in value.values() if isinstance(value, dict) else value:
            yield from _declared_actors(member)


@dataclass(frozen=True)
class ReviewRule:
    bundle: Bundle
    target: dict[str, Any]
    rules: PinnedRules
    implementation: dict[str, str] | str

    @property
    def attrs(self) -> dict[str, Any]:
        return self.target["attr"]

    def identity(self, pr: PullRequest) -> tuple[str, str | None]:
        item = record(**_pull_input(pr))
        key = self.rules.policy(self.target["key"])(item) if self.target.get("key") else f"{pr.number}@{pr.head_sha}"
        group = self.rules.policy(self.target["supersedes"])(item) if self.target.get("supersedes") else None
        if not isinstance(key, str) or not key.strip() or len(key) > 512:
            raise RuleError("a flow key must return a nonempty string up to 512 characters")
        if group is not None and (not isinstance(group, str) or not group.strip() or len(group) > 512):
            raise RuleError("a flow supersession group must return a nonempty string up to 512 characters")
        # Opting in requires a separate run even if a technical-only run already owns the snapshot.
        if _requires_acceptance(self.attrs):
            key = f"acceptance:{_digest(key)}"
        return key, group

    def resources(self, pr: PullRequest) -> dict[str, Any]:
        specs = self.target.get("resources", {})
        if not isinstance(specs, dict):
            return {}
        ctx = record(attr=record(**self.attrs), item=record(**_pull_input(pr)), name=self.target["name"])
        return {name: self.rules.policy(spec)(ctx) for name, spec in specs.items()}

    @property
    def legacy_options(self) -> bool:
        return isinstance(self.implementation, str)

    @property
    def panel_options(self) -> dict[str, Any]:
        panel = self.attrs.get("panel") or {}
        return panel.get("fields", {}) if isinstance(panel, dict) and panel.get("kind") == "starlark_struct" else {}

    def replay_attrs(self) -> dict[str, Any]:
        return (self.attrs.get(REVIEW_ROSTER_ATTR) or {}) if self.legacy_options else self.attrs

    def plan(self, event: dict[str, Any], settled: dict[str, Any]) -> dict[str, Any]:
        plan = self._plan(event, settled)
        # Apply this to every pinned graph/history dialect. Staging grants never
        # authorize writes to live history, even for older opt-in panels.
        for request in plan.get("host_effects", {}).values():
            args = request["args"]
            if args.get("collection") != _FINDING_ROUNDS:
                continue
            doc_ids = []
            if request["effect"] == "docs_put" and isinstance(args["documents"], list):
                doc_ids = [doc.get("doc_id") for doc in args["documents"] if isinstance(doc, dict)]
            elif request["effect"] == "docs_patch":
                doc_ids = [args["doc_id"]]
            if any(isinstance(doc_id, str) and doc_id.startswith("pr:") for doc_id in doc_ids):
                raise RuleError("only live publication may advance a live finding round")
        return plan

    def _plan(self, event: dict[str, Any], settled: dict[str, Any]) -> dict[str, Any]:
        ref = self.implementation
        if not is_graph(ref):
            return self.rules.history.replay(
                ref, event, self.replay_attrs(), settled, resources=event.get("resources"),
                allow_host_effects=not self.legacy_options,
            )

        # The roster and patch come from the admission pin. The host, not the graph,
        # owns durable waits and only invokes handoffs declared by the evaluated node.
        graph = self.rules.native.graph(ref)

        def effect_inputs(node: str, effect: str) -> set[str]:
            try:
                return set(graph.resolve_handoff(node, effect, effect).signature.inputs)
            except ValueError as exc:
                raise RuleError(str(exc)) from exc

        if self.attrs.get("panel") is not None:
            output, path = self.rules.native.evaluate(ref, event, self.attrs, settled)
            if not isinstance(output, dict) or output.keys() != {"actors", "host_effects", "publication"}:
                raise RuleError("a fresh-eyes panel must return actors, host_effects and publication")
            actors = self._actor_plan(output["actors"], path[-1], effect_inputs, settled=settled)
            effects = output["host_effects"]
            if not isinstance(effects, dict) or len(effects) + len(actors) > MAX_COROUTINE_FUTURES:
                raise RuleError(f"a fresh-eyes panel can declare at most {MAX_COROUTINE_FUTURES} futures")
            if actors.keys() & effects.keys() or any(not valid_key(key) for key in effects):
                raise RuleError("a fresh-eyes panel requires unique bounded actor and host future keys")
            for request in effects.values():
                if not isinstance(request, dict) or request.keys() != {"effect", "args"}:
                    raise RuleError("a fresh-eyes host effect must specify an effect and arguments")
                name, arguments = request["effect"], request["args"]
                if (
                    not isinstance(name, str)
                    or name not in PANEL_PLAN_HOST_EFFECTS
                    or not isinstance(arguments, dict)
                    or arguments.keys() != effect_inputs(path[-1], name)
                ):
                    raise RuleError("a fresh-eyes host effect must match a declared handoff signature")
            pending = bool((actors.keys() | effects.keys()) - settled.keys())
            publication = output["publication"]
            if pending and publication is not None:
                raise RuleError("a fresh-eyes panel cannot publish with unsettled futures")
            if not pending and publication is None:
                raise RuleError("a fresh-eyes panel must make progress or return a publication")
            return {
                "actors": actors,
                "host_effects": effects,
                "suspended": pending,
                "publications": [] if pending else [self._publication_plan(publication, path[-1], effect_inputs)],
                "completions": [],
            }

        args = (event["change"]["patch"], review_roster(self.attrs))
        offered, path = self.rules.native.evaluate(ref, OFFER_PHASE, *args, {})
        actors = self._actor_plan(offered, path[-1], effect_inputs)
        plan = {
            "actors": actors,
            "publications": [],
            "completions": [],
            "suspended": bool(actors.keys() - settled.keys()),
        }
        if not plan["suspended"]:
            publication, path = self.rules.native.evaluate(
                ref, AGGREGATE_PHASE, *args, {key: settled[key] for key in actors}
            )
            plan["publications"].append(self._publication_plan(publication, path[-1], effect_inputs))
        return plan

    @staticmethod
    def _actor_plan(
        offered: Any, node: str, effect_inputs: Callable[[str, str], set[str]],
        *, settled: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not isinstance(offered, list):
            raise RuleError("a pull workflow offer must return a list of actor requests")
        actors, forks = {}, {}
        if offered:
            fields = effect_inputs(node, "spawn_actor")
            for request in offered:
                if not isinstance(request, dict) or (
                    request.keys() != fields and (settled is None or request.keys() != fields | _FORK_FIELDS)
                ):
                    raise RuleError("a pull workflow offer must match the spawn_actor signature")
                key = request["key"]
                if not isinstance(key, str) or key in actors:
                    raise RuleError(f"invalid or repeated actor future: {key!r}")
                actors[key] = {name: request[name] for name in fields - {"key"}}
                if "fork_from" in request:
                    parent = (settled or {}).get(_PREWALK, {})
                    rewrite = request["rewrite_opening_user"]
                    if (
                        request["fork_from"] != _PREWALK or key == _PREWALK
                        or parent.get("state") != "completed" or not valid_key(parent.get("activation_id"))
                        or not isinstance(rewrite, str) or not rewrite.strip() or len(rewrite) > 4000
                    ):
                        raise RuleError(f"actor future {key} must fork from a completed prewalk with an opening rewrite")
                    forks[key] = {name: request[name] for name in _FORK_FIELDS}
        normalized = actor_requests(actors)
        for key, fork in forks.items():
            normalized[key].update(fork)
        return normalized

    @staticmethod
    def _publication_plan(
        publication: Any, node: str, effect_inputs: Callable[[str, str], set[str]],
    ) -> dict[str, Any]:
        # Even a record-only settlement binds to the publication runner (no forge write).
        fields = effect_inputs(node, "post")
        if (
            not isinstance(publication, dict)
            or publication.keys() != fields
            or type(publication["publish"]) is not bool
        ):
            raise RuleError("a pull workflow aggregate must return a publication plan")
        return publication

    @property
    def report_protocol(self) -> str:
        prompt = self.attrs.get("report_protocol") or {}
        digest = prompt.get("digest") or self.bundle.manifest.get("prompt_fragments", {}).get("review_report")
        return self.bundle.layers[digest] if digest else packaged_fragments()["review_report"]


class ReviewWorkflow:
    def __init__(self, review: Any) -> None:
        self.review = review
        self._prepared: ReviewRule | None = None
        self._base_checks: OrderedDict[tuple, bool] = OrderedDict()

    def _load(self, manifest_id: str) -> ReviewRule:
        if self._prepared is not None and self._prepared.bundle.manifest_id == manifest_id:
            return self._prepared
        try:
            bundle = read_pin(self.review.service.instance_root, manifest_id)
        except (BundleError, OSError) as exc:
            raise RuleError(f"cannot load the pinned flow bundle {manifest_id}: {exc}") from exc
        name = self.review.config.id
        target = next(bundle.named_targets(name), None)
        implementation = target and review_implementation_ref(target, pinned=True)
        if not implementation:
            raise RuleError(f"bundle {manifest_id} does not declare a pull flow for {name}")
        self._prepared = ReviewRule(bundle, target, PinnedRules(bundle, manifest_id), implementation)
        return self._prepared

    def _pinned_flow(self, manifest_id: str, values: dict[str, Any]) -> ReviewRule:
        """Replay against the immutable definition and the effective values saved at admission."""
        flow = self._load(manifest_id)
        if not values:
            return flow  # Includes historic runs with no parameter snapshot.
        target = deepcopy(flow.target)
        try:
            apply_param_values(target, flow.bundle.manifest.get("params", {}), values)
        except (KeyError, TypeError, ValueError) as exc:
            raise RuleError(f"invalid parameter snapshot for {manifest_id}: {exc}") from exc
        return replace(flow, target=target)

    def _merge_snapshot_matches(self, pr: PullRequest, run: Any) -> bool:
        if pr.state != "open" or pr.merged or pr.head_sha != run.head_sha or pr.base_ref != run.base_ref:
            return False
        if pr.base_sha == run.base_sha:
            return True
        event = json.loads(run.event_json)
        # Acceptance certifies this delivery against a pinned base, not an equivalent patch.
        if event.get("acceptance_required"):
            return False
        patch = event.get("change", {}).get("patch")
        return bool(patch) and self.base_matches(pr, run.base_sha, patch["from_sha"])

    def base_matches(self, pr: PullRequest, reviewed_base_sha: str, patch_base_sha: str) -> bool:
        """Prove a moved base only advanced and did not change the workflow's reviewed patch."""
        key = (pr.number, pr.base_ref, pr.head_sha, pr.base_sha, reviewed_base_sha, patch_base_sha, pr.mergeable)
        if key in self._base_checks:
            self._base_checks.move_to_end(key)
            return self._base_checks[key]
        matches = base_advance_matches(
            pr, reviewed_base_sha, patch_base_sha, self.review.checkout, self.review.config.trusted_ref,
        )
        if matches is None:
            return False  # Don't cache an inconclusive mergeability check.
        self._base_checks[key] = matches
        if len(self._base_checks) > 256:
            self._base_checks.popitem(last=False)
        return matches

    def _matches(self, pr: PullRequest, run: Any) -> bool:
        if run.state == "failed" and run.manifest_id != self.review.service.bound.manifest_id:
            return False
        # The run owns the head on this target branch. The base commit pins its
        # input patch, but is not grounds to replace the run or replay a review.
        if pr.state != "open" or pr.merged or pr.head_sha != run.head_sha or pr.base_ref != run.base_ref:
            return False
        event = json.loads(run.event_json)
        # Acceptance certifies the delivery at a pinned base, unlike a technical review.
        if pr.base_sha != run.base_sha and event.get("acceptance_required"):
            return False
        if run.rule_key is None or run.state == "failed":
            return True
        try:
            return self._identity_matches(pr, run, event)
        except RuleError:
            # The stored run owns this snapshot for scheduling, but publication must prove identity.
            return True

    def _identity_matches(self, pr: PullRequest, run: Any, event: dict[str, Any]) -> bool:
        if pr.base_sha != run.base_sha:
            # A base advance and resulting mergeability change do not change the declared identity.
            # All other fields (e.g. review-tier labels) must still come from the live pull.
            pr = replace(pr, base_sha=run.base_sha, mergeable=event.get("pr", {}).get("mergeable", pr.mergeable))
        identity = self._pinned_flow(run.manifest_id, event.get("param_values", {})).identity(pr)
        return (run.rule_key, run.supersession_group) == identity

    def requires_acceptance(self) -> bool:
        target = self.review.service.bound.target or {}
        return _requires_acceptance(target.get("attr") or {})

    def _runs(self, pr: PullRequest) -> Any:
        return self.review.cases.q.matching_review_runs(
            watch_id=self.review.config.id, pr=pr.number, head_sha=pr.head_sha, base_ref=pr.base_ref
        )

    def run(self, pr: PullRequest) -> Any:
        required = self.requires_acceptance()
        return next((
            row for row in self._runs(pr)
            if (not required or json.loads(row.event_json).get("acceptance_required")) and self._matches(pr, row)
        ), None)

    def acceptance_verdict(self, pr: PullRequest) -> str | None:
        run = self.run(pr)
        if run and run.base_sha == pr.base_sha:
            result = json.loads(run.result_json or "{}")
            if result.get("acceptance_live"):
                return (result.get("acceptance") or {}).get("acceptance_verdict")
        return None

    def acceptance_state(self, pr: PullRequest) -> str:
        # Compatibility view for the protected-landing chart ABI.
        return {"accepted": "success", "rejected": "failure"}.get(self.acceptance_verdict(pr), "pending")

    def begin_sweep(self, now: datetime) -> None:
        cases = self.review.cases
        with cases.db:
            cases.q.defer_due_review_runs(
                watch_id=self.review.config.id,
                now=now.astimezone(UTC).isoformat(),
                next_replay_at=(now + _REPLAY_BACKSTOP).astimezone(UTC).isoformat(),
            )

    def reconcile(
        self, opened: dict[int, PullRequest], blocked: set[int], now: datetime, *, closed: dict[int, PullRequest],
    ) -> None:
        # Fence publication first. Children can be reaped independently after a crash.
        cases = self.review.cases
        for run in cases.q.live_review_runs(watch_id=self.review.config.id).fetchall():
            pr = opened.get(run.pr)
            reason = self.review.snapshot_change(pr, run)
            if reason is None and pr is not None and pr.head_sha:
                event = json.loads(run.event_json)
                patch = event.get("change", {}).get("patch") or {}
                if event.get("acceptance_required") and pr.base_sha != run.base_sha:
                    reason = "acceptance_base_changed"
                elif not self._matches(pr, run):
                    reason = "workflow_identity_changed"
                elif reviewed_patch_changed(
                    pr,
                    run.base_sha,
                    patch.get("from_sha"),
                    self.review.checkout,
                    self.review.config.trusted_ref,
                ):
                    reason = "patch_changed"
                else:
                    reason = self.review.retention_reason(
                        pr, now, kind="panel", circuit_paused=run.pr in blocked,
                        run_id=run.id, manifest_id=run.manifest_id,
                    )
            if reason:
                result = {"cancellation_reason": reason}
                stale = self.review.stale_detail(run, pr or closed.get(run.pr))
                outcome = {"state": "stale", "pr_detail": stale}
                with cases.db:
                    cases.q.finish_review_run(id=run.id, state="stale", result_json=json.dumps(result))
                    self._record_result(run, outcome, None, now)
    def inactive_reason(self, activation_id: str) -> str | None:
        run = self.review.cases.review_run_for_activation(activation_id)
        if not run or run.state in _ACTIVE:
            return None
        result = json.loads(run.result_json or "{}") if run.state == "stale" else {}
        return result.get("cancellation_reason") or "workflow_retired"

    def _record_result(self, run: Any, outcome: dict[str, Any], verdict: str | None, now: datetime) -> None:
        review = self.review
        state = outcome["state"]
        review.cases.record_pr_feed_fact(
            review.config.id, run.pr, now, "review_result", [run.id, state],
            {**review.pr_location(run.pr), **revision(run), **outcome.get("pr_detail", {}),
             "state": state, "outcome": state, "verdict": verdict, "verdict_source": "firestorm_workflow",
             "review_url": outcome.get("review_url"), "summary": f"Workflow review {state} · PR #{run.pr}",
             "action_required": state == "publication_unresolved"},
        )

    def reconcile_acceptance_questions(self, opened: dict[int, PullRequest]) -> None:
        cases, store = self.review.cases, self.review.service.web_store
        for run in cases.q.live_acceptance_decisions(watch_id=self.review.config.id).fetchall():
            cid = json.loads(run.result_json)["consultation_id"]
            pr = opened.get(run.pr)
            if pr is None or not self._merge_snapshot_matches(pr, run):
                store.supersede_acceptance_question(cid)
            else:
                question = store.consultation_by_id(cid)
                if not question or question["state"] != "superseded":
                    continue
                # A saved answer means only the optional runner delivery was retired. Keep
                # this snapshot blocked until an explicit retry. Without an answer, recover
                # from a crash between superseding an obsolete question and retiring its run.
                if self._decision_clarification(run, question["job_id"]):
                    continue
            with cases.db:
                # Keep the result so a recorded clarification remains available to later runs.
                cases.q.retire_review_run(id=run.id)

    def _schedule(self, run_id: str, wake_at: datetime) -> None:
        with self.review.cases.db:
            self.review.cases.q.schedule_review_run_replay(
                id=run_id, next_replay_at=wake_at.astimezone(UTC).isoformat()
            )

    def running_in(self, run_id: str) -> bool:
        run = self.review.cases.q.review_run_by_id(id=run_id)
        return bool(run and run.state in _ACTIVE)

    def expired(self, activation_id: str, now: datetime, *, received_at: str | None = None) -> bool:
        queries = self.review.cases.q
        if not (future := queries.review_run_future(activation_id=activation_id)):
            return False
        effect = queries.review_run_effect(run_id=future.run_id, future_key=future.future_key)
        return effect is not None and _actor_expired(datetime.fromisoformat(effect.expires_at), now, received_at)

    def is_prewalk(self, activation_id: str) -> bool:
        queries = self.review.cases.q
        future = queries.review_run_future(activation_id=activation_id)
        if future is None or future.future_key != _PREWALK:
            return False
        run = queries.review_run_by_id(id=future.run_id)
        return bool(run and json.loads(run.event_json).get("report_contracts", {}).get(_PREWALK) == _PREWALK)

    def current_reviews(self, pr: PullRequest, reviews: list[Review], *, for_merge: bool = False) -> list[Review]:
        """A forge verdict at this head survives base movement, even if the old run went stale."""
        result = []
        for entry in reviews:
            if entry.user == self.review.config.login and entry.commit_id == pr.head_sha:
                if run_id := workflow_publication_id(entry):
                    run = self.review.cases.q.review_run_by_id(id=run_id)
                    if run and run.pr == pr.number and run.watch_id == self.review.config.id:
                        if run.base_ref != pr.base_ref:
                            continue
                        if (for_merge or json.loads(run.event_json).get("acceptance_required")) and (
                            run.state == "stale"
                            or not self._matches(pr, run)
                            or not self._merge_snapshot_matches(pr, run)
                        ):
                            continue
            result.append(entry)
        return result

    def approval_snapshot(
        self, pr: PullRequest, approval: Review, reviews: list[Review],
    ) -> tuple[str, str, str | None] | None:
        """Resolve the exact technical publication, excluding dry-run and acceptance results."""
        if not (run := next(iter(self._runs(pr)), None)):
            case = self.review.cases.q.latest_review_case_at_head(
                watch_id=self.review.config.id,
                pr=pr.number,
                head_sha=pr.head_sha,
            )
            if case and (case.state, case.verdict, case.review_id, case.base_ref) == (
                "posted",
                "approve",
                approval.id,
                pr.base_ref,
            ):
                # Older legacy rows may have only the reviewed base tip.
                return case.activation_id, case.base_sha, case.patch_base_sha
            return None
        if workflow_publication_id(approval) != run.id or run.state != "posted":
            return None
        if [entry.id for entry in reviews if self.publication(run, [entry])] != [approval.id]:
            return None
        event, result = json.loads(run.event_json), json.loads(run.result_json or "{}")
        pins, patch = event.get("pr", {}), event.get("change", {}).get("patch") or {}
        if (
            event.get("dry_run")
            or event.get("acceptance_required")
            or result.get("acceptance")
            or result.get("verdict") != "approve"
            or (pins.get("head_repo"), pins.get("head_ref"), pins.get("base_repo"))
            != (pr.head_repo, pr.head_ref, pr.base_repo)
            or patch.get("to_sha") != pr.head_sha
            or not patch.get("from_sha")
        ):
            return None
        return run.id, run.base_sha, patch["from_sha"]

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

    def _change(
        self, pr: PullRequest, fetched: Any, manifest_id: str, *, legacy: bool, fresh_eyes: bool = False,
    ) -> dict[str, Any]:
        review = self.review
        patch = review.checkout.patch(fetched.merge_base, fetched.head_sha)
        change = {
            "head_sha": pr.head_sha,
            "base_sha": pr.base_sha,
            "patch": patch,
            "previous": None,
        }
        if fresh_eyes:
            # Exact blob identity proves unchanged lines across heads. Paths outside the
            # patch need no special Git reads; without proof they are not suppressed.
            entries = review.checkout.tree_blobs(fetched.head_sha, tuple(row["path"] for row in patch["files"]))
            change["head_blobs"] = {path: oid for path, (mode, oid) in entries.items() if mode in {"100644", "100755"}}
            return change
        past = review.cases.q.last_posted_review_run(watch_id=review.config.id, pr=pr.number)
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

    def _decision_runs(self, number: int) -> Any:
        return self.review.cases.q.acceptance_decision_runs(watch_id=self.review.config.id, pr=number)

    def _decision_clarification(self, run: Any, owner_job_id: str) -> dict[str, str] | None:
        event = json.loads(run.event_json)
        if (event.get("acceptance_assignment") or {}).get("owner_job_id") != owner_job_id:
            return None
        cid = json.loads(run.result_json)["consultation_id"]
        return self.review.service.web_store.acceptance_clarification(cid, owner_job_id)

    def _clarification(self, pr: PullRequest, owner_job_id: str) -> dict[str, str] | None:
        for run in self._decision_runs(pr.number):
            if run.base_ref == pr.base_ref and (clarification := self._decision_clarification(run, owner_job_id)):
                return clarification
        return None

    def retry_answered_decisions(self, number: int) -> None:
        review = self.review
        if not (assignment := review.service.web_store.pr_original_assignment(review.config.repo_key, number)):
            return
        with review.cases.db:
            for run in self._decision_runs(number).fetchall():
                if run.state == "needs_decision" and self._decision_clarification(run, assignment["owner_job_id"]):
                    review.cases.q.retire_review_run(id=run.id)

    def _start(self, pr: PullRequest, reviews: list[Review], args: tuple[Any, ...]) -> Any:
        review, watch_id = self.review, self.review.config.id
        bound = review.service.bound
        manifest_id, values = bound.manifest_id, bound.param_values
        fetched = fetch_pull(review.checkout, pr, review.config.trusted_ref)
        if (fetched.head_sha, fetched.base_sha) != (pr.head_sha, pr.base_sha):
            raise CheckoutError("pull request moved while snapshotting the review flow")
        error = None
        key, group, resources, legacy = f"{pr.number}@{pr.head_sha}", None, {}, False
        pinned_directions = ""
        fresh_eyes, report_contracts = False, {}
        assignment, clarification = None, None
        acceptance_required = self.requires_acceptance()
        if acceptance_required:
            key = f"acceptance:{_digest(key)}"
        try:
            binding = self._pinned_flow(manifest_id, values)
            key, group = binding.identity(pr)
            resources = binding.resources(pr)
            legacy = binding.legacy_options
            options = binding.panel_options
            fresh_eyes = options.get("fresh_eyes", False)
            if options.get("report_version") == 2:
                report_contracts = {
                    lens["fields"]["name"]: "fragments"
                    for lens in options["reviewers"]
                    if lens["fields"]["actor"]["name"] != ACCEPTANCE_ACTOR
                }
                report_contracts["p0_recheck"] = "recheck"
                if options.get("prewalk_actor") is not None:
                    report_contracts[_PREWALK] = _PREWALK
            pinned_directions = review._storm_instructions(pr, bundle=binding.bundle)
            if acceptance_required:
                assignment = review.acceptance_assignment(pr)
                if assignment:
                    clarification = self._clarification(pr, assignment["owner_job_id"])
        except RuleError as exc:
            error = str(exc)
        run_id = uuid4().hex
        event = {
            **({"run_id": run_id, "report_contracts": report_contracts, "fresh_eyes": fresh_eyes} if report_contracts else {}),
            "change": self._change(pr, fetched, manifest_id, legacy=legacy, fresh_eyes=fresh_eyes),
            "pr": _pull_input(pr),
            "manifest_id": manifest_id,
            "param_values": values,
            "dry_run": review.config.dry_run,
            "resources": resources,
            "director_context": pinned_directions,
            "acceptance_required": acceptance_required,
            **({"acceptance_assignment": assignment} if assignment else {}),
            **({"acceptance_clarification": clarification} if clarification else {}),
            "actor_context": review.actor_context(pr, [] if fresh_eyes else reviews, *args[2:6], fetched, forge_access=False),
            "ci": {"state": args[2], "contexts": args[3]},
            "reviews": [
                {"user": review.user, "state": review.state, "commit_id": review.commit_id, "body": review.body[:3000]}
                for review in ([] if fresh_eyes else reviews[-24:])
            ],
            "args": {
                "requested_by": args[5].requester,
                "note": args[5].note[:6000],
            }
            if args[5] is not None
            else {},
        }
        with review.cases.db:
            review.cases.q.stale_failed_review_runs(watch_id=watch_id, pr=pr.number, manifest_id=manifest_id)
            inserted = review.cases.q.insert_review_run(
                id=run_id,
                watch_id=watch_id,
                pr=pr.number,
                head_sha=pr.head_sha,
                base_ref=pr.base_ref,
                base_sha=pr.base_sha,
                manifest_id=manifest_id,
                event_json=json.dumps(event),
                rule_key=key,
                supersession_group=group,
            )
            if inserted and group is not None:
                review.cases.q.supersede_review_run_group(watch_id=watch_id, supersession_group=group, id=run_id)
            if inserted and error:
                self._finish(run_id, "failed", {"error": error})
        return review.cases.q.review_run_by_id(id=run_id) if inserted else self.run(pr)

    def _finish(self, run_id: str, state: str, result: Any) -> None:
        with self.review.cases.db:
            self.review.cases.q.finish_review_run(id=run_id, state=state, result_json=json.dumps(result))

    def fail(self, run_id: str, pr: int, error: RuleError) -> None:
        detail = str(error)
        self._finish(run_id, "failed", {"error": detail})
        self.review.cases.note(self.review.config.id, pr, f"flow failed: {detail}"[:300])

    def requests(
        self,
        pr: PullRequest,
        reviews: list[Review],
        args: tuple[Any, ...],
        now: datetime,
        *,
        admit_new: bool,
        choose_held: Callable[[dict[str, Any]], str | None],
    ) -> list[WorkflowOffer]:
        run = self.run(pr)
        if run is None:
            if not admit_new:
                return []
            run = self._start(pr, reviews, args)
        if run.state not in _ACTIVE:
            result = json.loads(run.result_json) if run.result_json else {}
            detail = result.get("error") if isinstance(result, dict) else None
            self.review.cases.note(
                self.review.config.id, pr.number, f"flow {run.state}: {detail}"[:300] if detail else f"flow {run.state}"
            )
            return []
        if run.state == "held":
            result = json.loads(run.result_json)
            if (
                choose_held(
                    {
                        "activation_id": None,
                        "workflow_run_id": run.id,
                        "pr": run.pr,
                        "head_sha": run.head_sha,
                        "state": run.state,
                        "reported": True,
                        "verdict": result["verdict"],
                        "dry_run": self.review.config.dry_run,
                    }
                )
                != "release"
            ):
                return []
        try:
            return self._requests(run, pr, args, now, admit_new=admit_new)
        except RuleError as exc:
            self.fail(run.id, pr.number, exc)
            return []
        except (CheckoutError, ForgejoError):
            self._schedule(run.id, now + _REPLAY_BACKSTOP)
            raise

    def _requests(
        self,
        run: Any,
        pr: PullRequest,
        args: tuple[Any, ...],
        now: datetime,
        *,
        admit_new: bool,
    ) -> list[WorkflowOffer]:
        review = self.review
        event = json.loads(run.event_json)
        binding = self._pinned_flow(run.manifest_id, event.get("param_values", {}))
        rows = [row for row in review.cases.q.workflow_futures(run_id=run.id).fetchall() if row.state != "retired"]
        attempts = Counter(row.future_key for row in rows)
        latest = {row.future_key: row for row in rows}
        first = {row.future_key: row for row in reversed(rows)}
        effects = {effect.future_key: effect for effect in review.cases.q.workflow_effects(run_id=run.id)}
        host_effects = WorkflowHostEffects(
            review.cases.db,
            HostAccess(WORKFLOW_HOST_GRANTS, holds=lambda _: False, storm_id=review.config.id),
            run.id,
            now,
            lambda: EmbeddingClient.from_env(review.service.environ),
        )
        actor_keys = effects.keys() | latest.keys()
        settled: dict[str, Any] = {}
        declared_actors = {_digest(actor) for actor in _declared_actors(binding.attrs)}
        contracts = event.get("report_contracts", {})
        for _ in range(SYNC_REPLAY_LIMIT):  # A progressing pass settles at least one bounded future.
            plan = binding.plan(event, settled)
            offers, timestamp, fingerprints = [], len(settled), {}
            next_wakeups = [now + _REPLAY_BACKSTOP]
            for key, request in plan["actors"].items():
                if _digest(request["actor"]) not in declared_actors:
                    raise RuleError(f"actor future {key} must select an actor bundle declared on the target")
                contract = contracts.get(key)
                prewalk = contract == _PREWALK
                acceptance = request["actor"]["name"] == ACCEPTANCE_ACTOR
                if prewalk and (
                    acceptance or request["actor"] != binding.panel_options.get("prewalk_actor")
                    or request["inputs"].get("mode") != _PREWALK or request["retry"]["attempts"] != 1
                ):
                    raise RuleError("the prewalk future must select the declared prewalk actor without retries")
                if "fork_from" in request and (contract != "fragments" or acceptance):
                    raise RuleError("only a technical lens can fork the prewalk")
                if acceptance and not event.get("acceptance_assignment"):
                    # Nothing from the PR can substitute for an immutable task. Do not spend a slot guessing.
                    settled[key] = {
                        "state": "reported",
                        "report": {
                            "lens": "acceptance",
                            "acceptance_verdict": "inconclusive",
                            "summary": "No immutable original assignment is available for this pull request.",
                            "missing_verification": "A recorded original assignment from the registered PR owner.",
                        },
                    }
                    continue
                fingerprint = fingerprints[key] = _digest(request)
                effect = effects.get(key)
                row = latest.get(key)
                if (
                    row
                    and row.request_hash != fingerprint
                    and not (
                        binding.legacy_options
                        and row.request_hash == _digest({name: request[name] for name in ("actor", "inputs")})
                    )
                ):
                    raise RuleError(f"flow reused actor future {key} with different inputs")
                if effect is None:
                    if row is None:
                        # A proposed future has no deadline until the sweep selects its offer.
                        if admit_new:
                            offers.append((key, request, now + timedelta(seconds=request["deadline"]), True))
                        continue
                    # Older in-flight attempts may predate the deadline journal.
                    expires_at = datetime.fromisoformat(first[key].started_at) + timedelta(seconds=request["deadline"])
                    self._start_effect(run.id, key, fingerprint, expires_at)
                    effect = effects[key] = review.cases.q.review_run_effect(run_id=run.id, future_key=key)
                if effect.request_hash != fingerprint:
                    raise RuleError(f"flow reused actor future {key} with different inputs")
                expires_at = datetime.fromisoformat(effect.expires_at)
                if key in settled:
                    continue
                if prewalk and row and row.state == "completed":
                    # The collector fences completion against this future's deadline before closing it.
                    settled[key] = {"state": "completed", "activation_id": row.activation_id}
                    continue
                if not prewalk and row and row.state == "reported":
                    submitted = review.result(row.activation_id)
                    if not submitted or not isinstance(submitted.get("report"), dict):
                        raise RuleError(f"settled actor future {key} has no structured report")
                    settled[key] = {"state": "reported", "report": submitted["report"]}
                    if event.get("report_contracts"):
                        settled[key]["activation_id"] = row.activation_id
                    continue
                if now >= expires_at:
                    submitted = review.result(row.activation_id) if row and row.state == "running" else None
                    if _actor_expired(expires_at, now, submitted.get("created_at") if submitted else None):
                        settled[key] = {"state": "expired", "report": None}
                    # An on-time report still needs collector delivery; don't reschedule the elapsed deadline.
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
                if admit_new:
                    offers.append((key, request, expires_at, False))
            actor_keys.update(plan["actors"])
            try:
                host_effects.advance(plan, settled, actor_keys=actor_keys)
                if len(settled) == timestamp:
                    host_effects.require_complete_prefix(plan)
                    break
            except (TypeError, ValueError, PermissionError) as exc:
                raise RuleError(str(exc)) from exc
        else:
            raise RuleError("flow exceeded its synchronous replay limit")
        if set(effects) - plan["actors"].keys():
            raise RuleError("flow replay omitted a previously declared actor future")

        if plan["completions"]:
            [value] = plan["completions"]
            self._finish(run.id, "done", value)
            review.cases.note(review.config.id, pr.number, "flow done")
            return []
        if plan["publications"]:
            [publication] = plan["publications"]
            self._post(
                run,
                pr,
                publication,
                now,
                sign=binding.attrs.get("sign"),
                legacy=binding.legacy_options,
                # Pinned attrs also cover runs persisted before the effective execution guard was recorded.
                dry_run=bool(event.get("dry_run") or binding.attrs.get("dry_run")),
                policy=bind_publication(binding.bundle, binding.target),
            )
            return []
        self._schedule(run.id, min(next_wakeups))
        return [
            WorkflowOffer(
                replace(
                    self._offer(run, key, request, expires_at, fingerprints[key], binding, args, event, settled),
                    continuing=bool(event.get("report_contracts") and rows),
                ),
                (lambda key=key, expires_at=expires_at: self._start_effect(
                    run.id, key, fingerprints[key], expires_at, wake=True,
                )) if fresh else None,
            )
            for key, request, expires_at, fresh in offers
        ]

    def _start_effect(
        self, run_id: str, key: str, fingerprint: str, expires_at: datetime, *, wake: bool = False,
    ) -> None:
        cases = self.review.cases
        with cases.db:
            cases.q.insert_review_run_effect(
                run_id=run_id, future_key=key, request_hash=fingerprint, expires_at=expires_at.isoformat(),
            )
            if wake:
                wake_at = expires_at.astimezone(UTC).isoformat()
                scheduled = cases.q.review_run_by_id(id=run_id).next_replay_at
                cases.q.schedule_review_run_replay(id=run_id, next_replay_at=min(scheduled or wake_at, wake_at))


    def _offer(
        self,
        run: Any,
        key: str,
        request: dict[str, Any],
        expires_at: datetime,
        fingerprint: str,
        binding: ReviewRule,
        args: tuple[Any, ...],
        event: dict[str, Any],
        settled: dict[str, Any],
    ) -> Request:
        settings = actor_settings(request["actor"], binding.bundle.layers)
        template = settings["template_source"]
        if template is None:
            raise RuleError(f"pull future {key} needs a bundled prompt")
        acceptance = request["actor"]["name"] == ACCEPTANCE_ACTOR
        context = event.get("actor_context")
        inputs = {**request["inputs"], "lens": key}
        contract = event.get("report_contracts", {}).get(key)
        if event.get("report_contracts") and not acceptance and contract is None:
            raise RuleError(f"v2 panel future {key} must be a declared lens or the recheck")
        if event.get("fresh_eyes") and not acceptance:
            hidden = {"previous", "previous_review", "prior_reviews", "reviews", "last_reviewed_sha", "incremental_diff"}
            context = {name: value for name, value in context.items() if name not in hidden}
            inputs = {name: value for name, value in inputs.items() if name not in hidden}
            patch = event["change"]["patch"]
            inputs.update(patch=patch, novelty={**patch, "full": True})
        prewalk = contract == _PREWALK
        if contract == "fragments":
            inputs["review_report_version"] = 2
        if prewalk or (contract == "fragments" and event.get("fresh_eyes")):
            # Use admission-pinned author text, not a live forge read.
            context = {**context, "pr_title": context["title"], "pr_body": context["body"][:4000]}
        if acceptance:
            clarification = event.get("acceptance_clarification") or {}
            # For older runs replay the text they pinned; never consult mutable owner messages here.
            owner_clarification = clarification.get("text", "")
            if "question" in clarification:
                owner_clarification = f"Question: {clarification['question']}\n\nOwner answer: {clarification['answer']}"
            context = {
                **context,
                "original_assignment": event["acceptance_assignment"]["original_assignment"],
                "owner_clarification": owner_clarification,
            }
        fork = None
        if parent := request.get("fork_from"):
            fork = self._session_fork(settled[parent]["activation_id"], request["rewrite_opening_user"])
        return self.review._request(
            *args,
            future=(run.id, key, fingerprint),
            expires_at=expires_at,
            template=template,
            report_protocol="" if acceptance or prewalk or contract == "recheck" else binding.report_protocol,
            review_report_contract=None if prewalk else contract,
            canonical_workspace=contract is not None and not acceptance,
            fork_from_session=fork,
            pinned_directions="" if acceptance or prewalk else event.get("director_context", ""),
            pinned_context=context,
            inputs=inputs,
            actor=settings["persona"] | {"tool_timeouts": settings["tool_timeouts"], "manifest_id": run.manifest_id},
        )

    def _session_fork(self, parent_id: str, opening: str) -> SessionFork | None:
        # A prewalk starts a fresh session in its own activation directory. Refuse
        # ambiguous or redirected history rather than guessing which file to inherit.
        directory = self.review.service.instance_root / "activations" / parent_id / "pi-session"
        try:
            if not directory.is_symlink() and not directory.parent.is_symlink():
                files = list(directory.glob("*.jsonl"))
                if len(files) == 1 and not files[0].is_symlink() and files[0].is_file():
                    return SessionFork(source_transcript=files[0], rewrite_opening_user=opening)
        except OSError:
            pass
        log.warning("prewalk %s has no unique saved Pi transcript; launching lens without a fork", parent_id)
        return None

    def _post(
        self,
        run: Any,
        pr: PullRequest,
        publication: dict[str, Any],
        now: datetime,
        *,
        sign: bool | None,
        legacy: bool,
        dry_run: bool,
        policy: PublicationPolicy | None = None,
    ) -> None:
        review = self.review
        if not self.running_in(run.id):
            return  # A replay of a superseded run must never publish.
        result = publication["result"]
        verdict = result.get("verdict") if isinstance(result, dict) else None
        if verdict not in ("approve", "request_changes", "no_verdict"):
            raise RuleError("a pull flow publishes a verdict and a Markdown body")
        body, summary = result.get("body"), result.get("summary")
        if not isinstance(body, str) or not body.strip() or not isinstance(summary, str) or not summary.strip():
            raise RuleError("a pull flow publishes a nonempty body and summary")
        publish = publication["publish"]
        if type(publish) is not bool and not (legacy and publish is None):
            raise RuleError("a pull flow must declare whether its result goes to the forge")
        acceptance = result.get("acceptance")
        event = json.loads(run.event_json)
        structured_findings = bool(event.get("report_contracts"))
        finding_round = result.get("finding_round") if structured_findings else None
        if finding_round is not None and (
            type(finding_round) is not int or not 1 <= finding_round <= 999_999_999_999
            or result.get("schema_version") != 2 or verdict == "no_verdict" or not publish
        ):
            raise RuleError("only a publishable structured verdict can propose a finding round")
        if acceptance is not None:
            try:
                validate_acceptance_report(acceptance)
            except ValueError as exc:
                raise RuleError(str(exc)) from exc
            acceptance_verdict = acceptance["acceptance_verdict"]
            if acceptance_verdict in ("inconclusive", "needs_decision") and (publish or verdict != "no_verdict"):
                raise RuleError("unresolved acceptance cannot publish a verdict")
            if acceptance_verdict == "rejected" and verdict != "request_changes":
                raise RuleError("rejected acceptance requires changes")
            if acceptance_verdict != "inconclusive" and not event.get("acceptance_assignment"):
                raise RuleError("acceptance requires a pinned original assignment")
        limit = publication["max_body_chars"]
        if limit is None and legacy:
            limit = 59000
        if limit is not None:
            if type(limit) is not int or not 1 <= limit <= 64000:
                raise RuleError("post max_body_chars must be between 1 and 64000")
            if len(body) > limit:
                body = body[:limit] + "\n\nReview body truncated."
        if publish and len(body) > 64000:
            raise RuleError("pull flow publication exceeds the forge review size limit")
        case = SimpleNamespace(
            pr=pr.number,
            head_sha=run.head_sha,
            base_sha=run.base_sha,
            base_ref=run.base_ref,
            patch_base_sha=(event.get("change", {}).get("patch") or {}).get("from_sha"),
            activation_id=run.id,
        )

        def consult(current: PullRequest) -> str | None:
            return review.route_acceptance_decision(
                current,
                event["acceptance_assignment"]["owner_job_id"],
                acceptance,
                base_sha=run.base_sha,
                prior_consultation_id=(event.get("acceptance_clarification") or {}).get("id"),
            )

        def identity_matches(current: PullRequest) -> bool:
            return self._identity_matches(current, run, event)

        policy = policy or compatibility_policy()
        pr, outcome, answer = review._post(
            case,
            {**result, "body": body},
            now,
            policy=policy,
            sign=sign,
            manifest_id=run.manifest_id,
            dry_run=dry_run,
            publish=publish,
            require_exact_base=bool(event.get("acceptance_required")),
            pins=event.get("pr", {}),
            # Historic runs with no persisted key retain the exact-head/target checks.
            identity_matches=identity_matches if run.rule_key is not None else None,
            consult=consult if acceptance is not None else None,
            structured_findings=structured_findings,
        )
        findings_live = outcome.pop("findings_live", False)
        if consultation := outcome.pop("consultation_id", None):
            result = {**result, "consultation_id": consultation}
        if acceptance is not None:
            result = {
                **result,
                "acceptance_live": outcome.pop("acceptance_live"),
            }
        if outcome["state"] == "posted":
            result = {
                **result,
                "review_id": outcome["review_id"],
                "published_at": outcome.pop("published_at").isoformat(),
            }
        if outcome["state"] == "publication_unresolved":
            summary = outcome["detail"]
            result = {**result, "error": summary}
        with review.cases.db:
            review.cases.q.finish_review_run(id=run.id, state=outcome["state"], result_json=json.dumps(result))
            if findings_live and finding_round is not None:
                # Project the confirmed publication and its live baseline in the
                # same dispatch transaction. If interrupted, the forge receipt
                # can be recovered and the staged snapshot is still there.
                partition = f"pr:{run.pr}"
                docs = DocumentStore(
                    review.cases.q, HostAccess(frozenset(), holds=lambda _: False, storm_id=review.config.id),
                    run.id, now,
                )
                docs.put(_FINDING_ROUNDS, [dict(
                    doc_id=partition, doc=dict(run_id=run.id, round=finding_round),
                    partition_key=partition, schema_ver=2,
                )])
            self._record_result(run, outcome, verdict, now)
        review.cases.note(review.config.id, pr.number, f"flow {outcome['state']}: {summary}"[:300])
        if answer:
            review._answer(
                case, result, outcome["state"], outcome.get("review_url"), now,
                pr=pr, detail=outcome["detail"], include_body=True, policy=policy,
            )


def render_actor(template: str, context: dict[str, Any], inputs: dict[str, Any], report_protocol: str) -> str:
    try:
        # Older actors need not provide the optional PR-description variables.
        merged = {"pr_title": "", "pr_body": "", "prewalk_forked": False, **inputs, **context}
        render = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).from_string
        instructions = render(report_protocol).render(**merged)
        return instructions + render(template).render(**merged)
    except jinja2.TemplateError as exc:
        raise RuleError(f"could not render flow actor prompt: {exc}") from exc
