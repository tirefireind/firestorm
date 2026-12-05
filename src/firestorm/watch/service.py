"""Drive a workflow's source: bind revisions, collect finished runners, sweep, and launch."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import shutil
import sqlite3
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any, Callable, Mapping

import jinja2

from firestorm.agents import agent_id
from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER, LEDGER_ROLES, SEARCH
from firestorm.bundles.actions import for_job, prime_actions
from firestorm.bundles.binding import (
    active_manifest,
    applied_chart,
    applied_config,
    Resolved,
    credential_reference,
    job_binding,
    resolve,
    standing_targets,
)
from firestorm.bundles.runtime import FlowHost
from firestorm.statechart import StateChart
from firestorm.runtime.paths import driver_directory
from firestorm.runtime.runner_client import DriverClient, RunnerClient
from firestorm.storms import ARCHIVED, PAUSED, STOPPED
from firestorm.watch.audit import (
    ASSIGNMENT,
    CREDENTIAL,
    LEDGER_HOME,
    PULL_HOLD,
    SLOT,
    WORKSPACE,
    ResourceAudit,
    pull_resource,
)
from firestorm.watch.cases import WatchStore
from firestorm.watch.checkout import CheckoutError, ReviewCheckout
from firestorm.watch.chit import ChitCli, ChitError, Frontier
from firestorm.watch.config import CHIT, LEDGER, MEND, REVIEW, SUPERVISE, WatchConfig, resolve_credential, validate_source
from firestorm.watch.duty_records import observe_decision, project
from firestorm.watch.forgejo import Forgejo, ForgejoError
from firestorm.watch.mend import Mending
from firestorm.watch.midden import Midden, MiddenError
from firestorm.watch.review import Reviewing
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.supervise import HEAD, Supervising
from firestorm.workflow import OrchestrationWorkflow

#: What drives each kind of source.
WORK = {REVIEW: Reviewing, MEND: Mending, LEDGER: Mending, CHIT: Frontier, SUPERVISE: Supervising}
#: A runner may take this long to open its sockets before its absence means it is gone.
STARTUP_GRACE = timedelta(seconds=90)
log = logging.getLogger(__name__)


def _keep_operator_controls(
    applied: WatchConfig, current: WatchConfig, *, explicit_branch_prefix: bool
) -> WatchConfig:
    """Carry forward execution and scope restrictions during a legacy-to-Stormfile rebind."""
    policy = applied.policy
    existing = current.policy
    if applied.kind == REVIEW:
        policy = replace(
            policy,
            min_pr=existing.min_pr,
            only_pulls=existing.only_pulls,
            max_age_seconds=existing.max_age_seconds,
            exclude_labels=tuple(dict.fromkeys([*policy.exclude_labels, *existing.exclude_labels])),
            max_attempts=existing.max_attempts,
            redispatch_after_seconds=existing.redispatch_after_seconds,
            redispatch_backoff_cap_seconds=existing.redispatch_backoff_cap_seconds,
        )
    elif applied.kind in (MEND, LEDGER):
        policy = replace(
            policy,
            branch_prefix=policy.branch_prefix if explicit_branch_prefix else existing.branch_prefix,
            labels=existing.labels,
            only_spans=existing.only_spans,
            exclude_labels=existing.exclude_labels,
            min_age_seconds=existing.min_age_seconds,
            max_attempts=existing.max_attempts,
            redispatch_after_seconds=existing.redispatch_after_seconds,
            redispatch_backoff_cap_seconds=existing.redispatch_backoff_cap_seconds,
        )
    return replace(
        applied,
        policy=policy,
        enabled=current.enabled,
        dry_run=applied.dry_run or current.dry_run,
        agent_token=current.agent_token,
        max_nudges=current.max_nudges,
        runner_secrets=current.runner_secrets,
        readable_paths=current.readable_paths,
    )


def _never_started(summary: dict[str, Any]) -> bool:
    """A runner that is up but was never handed its activation: it says so, or, from a runner too old to say,
    it is idle, has streamed nothing and never heard back from its model."""
    if "activation_started" in summary:
        return summary["activation_started"] is False
    return (
        summary.get("agent_phase") == "idle"
        and not summary.get("is_streaming")
        and summary.get("last_model_response_at") is None
    )


#: A revision that could not be bound is tried again this often, not on every tick: binding
#: reads the credential, which may mean asking the password manager.
REBIND_AFTER = timedelta(seconds=60)


@dataclass(frozen=True)
class Bound:
    """The settings, workspace contract and actors loaded for one source."""

    graph_revision: int
    persona_revisions: dict[str, int]
    workflow: OrchestrationWorkflow | None
    config: WatchConfig
    templates: dict[str, jinja2.Template]
    inputs: dict[str, tuple[str, ...]]
    template_sources: dict[str, str]
    actors: dict[str, dict[str, Any]]
    manifest_id: str | None = None
    rule_workflow: str | dict[str, Any] | None = None
    target: dict[str, Any] | None = None
    bundle: Any = None
    turn_chart: StateChart | None = None
    review_verdicts: Callable[..., Any] | None = None
    rebase_conflict_phase: Callable[..., Any] | None = None
    skills: dict[str, tuple[Path, ...]] = field(default_factory=dict)
    #: The applied bundles this revision was bound against: a new one rebinds.
    bundles: str | None = None
    #: The actions the job's head may take, written for its tool, where its Stormfile adds its own.
    actions_manifest: Path | None = None


class WatchService:
    def __init__(
        self,
        job_id: str,
        *,
        store: WatchStore,
        web_store: Any,
        manager: Any,
        instance_root: Path,
        environ: Mapping[str, str] | None = None,
        forge: Callable[[WatchConfig, str], Any] = lambda config, token: Forgejo(
            config.forgejo_url, config.repo, token
        ),
        checkout: Callable[[WatchConfig, Path], Any] = lambda config, root: ReviewCheckout(root, config.clone_url),
        midden: Callable[[WatchConfig, str], Any] = lambda config, token: Midden(
            config.midden_url, config.midden_forge, config.repo, token
        ),
        chit: Callable[[WatchConfig], Any] = lambda config: ChitCli(),
        pi: str = "pi",
        driver: Callable[[Path], Any] = DriverClient,
        messenger: Callable[[str], Any] | None = None,
        runner_ready_timeout: float = 30,
        scheduler: Scheduler | None = None,
    ) -> None:
        self.job_id = job_id
        self.store = store
        self.web_store = web_store
        self.manager = manager
        self.instance_root = instance_root
        self.environ = os.environ if environ is None else environ
        self.forge = forge
        self.checkout_for = checkout
        self.midden = midden
        self.chit = chit
        self.pi = pi
        self.driver = driver
        #: What sends a message into a live activation's session, as the console's chat does.
        self.messenger = messenger or (
            lambda activation_id: RunnerClient(
                instance_root / "activations" / activation_id / "control.sock",
                instance_root / "activations" / activation_id / "events.sock",
                instance_root / "driver" / activation_id / "driver.sock",
            )
        )
        self.runner_ready_timeout = runner_ready_timeout
        #: Admits what the sweeps offer. The dispatcher shares one across every job and
        #: admits after all of them have ticked; a service on its own admits for itself.
        self.scheduler = scheduler or Scheduler()
        self.own_scheduler = scheduler is None
        self.bound: Bound | None = None
        self.conversation: dict[str, Any] | None = None
        self.binding: tuple[str, ...] | None = None
        #: The kind of source's own half: its clients, its sweep and what it does with an answer.
        self.work: Any = None
        self.fault: str | None = None
        self.faulted: tuple[int, datetime] | None = None
        self.store.ensure(job_id)
        self._finished_sessions = self.store.finished(job_id)
        self._may_have_suspended = True
        self._duty_at: datetime | None = None
        self._duty_pause_state = "unknown"
        self._settled_primes: dict[str, tuple[int, float]] = {}
        self.stopping: set[str] = set(self._finished_sessions)
        self.unreleased: set[str] = set()
        self.audit = ResourceAudit(self.store, job_id, self.instance_root / "audit" / f"{job_id}.jsonl")

    @property
    def backlog(self) -> bool:
        """Whether some of what this job's last sweep offered has not started."""
        return any(key[0] == self.job_id for key in self.scheduler.waiting)

    def offer(self, requests: list[Request], now: datetime) -> None:
        self.scheduler.offer(self.job_id, requests, now)

    def request_class(self, case: Any) -> str:
        return self.work.request_class(case)

    def keeps_alive(self, case: Any) -> bool:
        """Whether an activation stays up while settled, waiting to be told something."""
        keeps = getattr(self.work, "keeps_alive", None)
        return bool(keeps and keeps(case))

    def role_of(self, case: Any) -> str | None:
        """The role a running case is an activation of: the source's first, unless its kind says."""
        role_of = getattr(self.work, "role_of", None)
        return role_of(case) if role_of else self.config.role

    @property
    def config(self) -> WatchConfig:
        if self.bound is None:
            raise ValueError(f"{self.job_id} has no usable workflow")
        return self.bound.config

    def refresh(self, now: datetime) -> str | None:
        """Load the job's current graph revision if it has changed. Returns what is
        wrong with it, if anything; the last good revision keeps running meanwhile."""
        self.conversation = self.web_store.conversation_for_job(self.job_id)
        settings = self.web_store.conversation_configuration(self.job_id) or self.web_store.storm_configuration(
            self.job_id
        )
        bundle = None if settings else self.web_store.current_graph_bundle(self.job_id)
        current = settings or bundle
        revision = current["revision"] if current else 0
        if self.faulted and self.faulted[0] == revision and now - self.faulted[1] < REBIND_AFTER:
            return self.fault
        try:
            seen = active_manifest(self.instance_root)
            if (
                self.bound is None
                or self.bound.graph_revision != revision
                or self.bound.bundles != seen
                or (settings is not None and self.bound.workflow is not None)
            ):
                job = self.web_store.job(self.job_id) or {}
                repository = job.get("tracker", "").partition(":")[2]
                direct = standing_targets(self.instance_root).get(self.job_id) if seen and not self.conversation else None
                if direct and direct[0].repo == repository and (
                    not job.get("project_forge") or job["project_forge"] == direct[0].forgejo_url
                ):
                    if settings is None and bundle is not None:
                        settings = self.web_store.import_storm_configuration(self.job_id, bundle)
                    settings_revision = settings["revision"] if settings else revision
                    config = direct[0]
                    if settings and settings["kind"] == config.kind:
                        existing = validate_source(self.job_id, settings["kind"], settings["options"])
                        config = _keep_operator_controls(
                            config, existing, explicit_branch_prefix=bool(direct[1].target["attr"].get("branch_prefix"))
                        )
                    self._bind({"revision": settings_revision}, seen=seen, native=True, direct=(config, direct[1]))
                elif self.bound and self.bound.config.trigger_bound:
                    self.bound = replace(self.bound, config=replace(self.config, enabled=False), bundles=seen)
                else:
                    if current is None:
                        raise ValueError("the job has no workflow")
                    if settings is None and seen and not self.conversation:
                        forge = job.get("project_forge")
                        applied = resolve(
                            self.instance_root,
                            self.job_id,
                            title=job.get("title"),
                            repository=(forge, repository) if forge else None,
                            invoke=job.get("tracker", "").startswith("goal:"),
                        )
                        if applied and applied.target["attr"].get("repo", {}).get("repo") == repository:
                            settings = self.web_store.import_storm_configuration(self.job_id, bundle)
                    self._bind(settings or bundle, seen=seen, native=settings is not None)
            fault, self.faulted = None, None
        except (ValueError, ForgejoError, MiddenError, jinja2.TemplateError) as exc:
            fault, self.faulted = f"workflow revision cannot run: {exc}"[:300], (revision, now)
        if fault != self.fault:
            self.fault = fault
            self.store.record_error(self.job_id, fault)
        return fault

    def _bind(
        self, definition: dict[str, Any], *, seen: str | None, native: bool, direct: tuple[WatchConfig, Resolved] | None = None
    ) -> None:
        workflow = None
        persona_revisions = {}
        if direct is not None:
            config, _ = direct
            actors, sources, inputs = {}, {}, {}
        elif native:
            config = validate_source(self.job_id, definition["kind"], definition["options"])
            defaults = definition["defaults"]
            actors = dict(defaults["actors"])
            sources = dict(defaults["templates"])
            inputs = {role: tuple(names) for role, names in defaults["inputs"].items()}
        else:
            workflow = OrchestrationWorkflow()
            workflow.load(source=definition["source"], personas=definition["personas"])
            if len(workflow.sources) != 1:
                raise ValueError("a watched job's workflow declares exactly one source")
            [entry] = workflow.sources.values()
            config = replace(entry["settings"], id=self.job_id)
            for role in config.roles:
                if "workspace" not in workflow.resources.get(role, {}):
                    raise ValueError(f"the workflow declares no workspace for {role}")
            sources = dict(workflow.templates)
            inputs = dict(workflow.inputs)
            actors = {
                role: {**workflow.actors[role], "tool_timeouts": workflow.tool_timeouts.get(role, {})}
                for role in config.roles
            }
            persona_revisions = {role: definition["persona_refs"][role] for role in config.roles}
        environment = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)
        job = self.web_store.job(self.job_id) or {}
        found = (
            job_binding(
                self.instance_root,
                self.job_id,
                (*config.roles, "resolver", "watchdog"),
                title=job.get("title"),
                minions=config.minions if config.kind == SUPERVISE and not config.interactive else None,
                interactive=config.interactive,
                repository=(
                    (config.forgejo_url.rstrip("/"), config.repo)
                    if native or config.interactive or self.conversation
                    else None
                ),
                template=config.template,
                project_default=self.conversation is not None,
                invoke=config.kind == SUPERVISE and not config.interactive,
                resolved=direct[1] if direct else None,
            )
            if seen
            else None
        )
        if config.template and found is None:
            raise ValueError(f"applied prime template {config.template} is unavailable")
        if found is not None:
            for role, bound in found["roles"].items():
                if bound["template_source"]:
                    sources[role] = bound["template_source"]
                    inputs[role] = bound["inputs"]
                actors[role] = {
                    **actors.get(role, {}),
                    **bound["persona"],
                    "tool_timeouts": bound["tool_timeouts"] or actors.get(role, {}).get("tool_timeouts", {}),
                }
            if found["readable"]:
                config = replace(
                    config,
                    readable_paths=tuple(
                        dict.fromkeys([*config.readable_paths, *(Path(path) for path in found["readable"])])
                    ),
                )
            if config.interactive and (identity := found["identity"]):
                config = replace(
                    config,
                    credential=credential_reference(identity["token"]),
                    author_name=identity.get("name") or identity["login"],
                    author_email=identity.get("email") or config.author_email,
                    policy=replace(config.policy, author_login=identity["login"]),
                )
        if direct is None and found and not config.interactive:
            config = applied_config(config, found["resolved"])
        if config.role and config.role not in sources and not (found and found["workflow"]):
            raise ValueError(f"the target has no actor bound as {config.role}")
        if found and config.kind == SUPERVISE:
            task_ref = (found["target"]["attr"].get("minion_ref") or {}).get("ref")
            policy_target = found["targets"].get(task_ref, {})
        else:
            policy_target = found["target"] if found else {}
        turn = policy_target.get("decisions", {}).get("turn")
        turn_chart = applied_chart(found["bundle"], turn) if turn else None
        review_verdicts = rebase_conflict_phase = None
        if found:
            review_ref = (found["target"]["attr"].get("review_ref") or {}).get("ref")
            reviewer = found["targets"].get(review_ref, {})
            if select := reviewer.get("decisions", {}).get("verdicts_at_head"):
                review_verdicts = partial(FlowHost(found["bundle"]).call, select)
            rebase_ref = (found["target"]["attr"].get("rebase_ref") or {}).get("ref")
            rebase = found["targets"].get(rebase_ref, {})
            if phase := rebase.get("decisions", {}).get("conflict_phase"):
                rebase_conflict_phase = partial(FlowHost(found["bundle"]).call, phase)
        skills = (
            {**{role: bound["skills"] for role, bound in found["roles"].items()}, "resolver": found["resolver_skills"]}
            if found
            else {}
        )
        if config.binding != self.binding:
            # Reads the credentials and checks who they are before anything is started.
            self.work, self.binding = WORK[config.kind](self, config), config.binding
        self.bound = Bound(
            graph_revision=definition["revision"],
            workflow=workflow,
            config=config,
            inputs=inputs,
            persona_revisions=persona_revisions,
            template_sources=sources,
            templates={role: environment.from_string(source) for role, source in sources.items()},
            actors=actors,
            manifest_id=found["manifest_id"] if found else None,
            rule_workflow=found["workflow"] if found else None,
            target=found["target"] if found else None,
            bundle=found["bundle"] if found else None,
            turn_chart=turn_chart,
            review_verdicts=review_verdicts,
            rebase_conflict_phase=rebase_conflict_phase,
            skills=skills,
            bundles=seen,
            actions_manifest=self._actions_manifest(
                None if self.conversation else seen, config.template, invoke=config.kind == SUPERVISE
            ),
        )

    def _actions_manifest(self, seen: str | None, template: str | None, *, invoke: bool) -> Path | None:
        """Where the job's head reads what it may ask for, when its applied Stormfile adds actions of its own;
        None when it has only every prime's, which its tool already knows."""
        actions = for_job(self.instance_root, self.job_id, template=template, invoke=invoke) if seen else prime_actions()
        if actions is prime_actions():
            return None
        content = (json.dumps(actions.manifest_document(), indent=1, sort_keys=True) + "\n").encode()
        digest = hashlib.sha256(content).hexdigest()
        path = self.instance_root / "watch" / self.job_id / f"actions-{digest}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.is_file():
            staged = path.with_name(f".{path.name}.{os.getpid()}.tmp")
            staged.write_bytes(content)
            staged.replace(path)
        return path

    async def run_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        now = now or datetime.now(timezone.utc)
        result: dict[str, Any] = {"collected": [], "sweep": None}
        stopped = await self.reap()
        if stopped:
            result["stopped"] = stopped
        old_allocation = self.bound.config.allocation if self.bound else None
        old_manifest = self.bound.manifest_id if self.bound else None
        fault = self.refresh(now)
        if fault:
            result["fault"] = fault
        if self.work is not None:
            for activation_id in sorted(self.unreleased):
                self.release_resources(activation_id)
        state = (self.web_store.job(self.job_id) or {}).get("state")
        if self.work is not None and state == PAUSED:
            self._withdraw()
            self._may_have_suspended = True
            pending = await self._set_running_suspension("pause_activation")
            self._observe_prime_duty(now, "verified_wait" if pending else "verified_suspension")
            if pending:
                result["suspension_pending"] = pending
            return result
        if self.work is not None and state in (STOPPED, ARCHIVED):
            result["shut_down"] = await self._shut_down(now)
            self._withdraw()
            return result
        if self.work is not None and self._may_have_suspended:
            pending = await self._set_running_suspension("resume_activation")
            if pending:
                self._withdraw()
                result["resumption_pending"] = pending
                return result
            self._may_have_suspended = False
        self._shut = False
        if self.bound is None or not self.config.enabled:
            if self.bound is not None and self.config.trigger_bound:
                result["shut_down"] = await self._shut_down(now)
            self._withdraw()
            return result
        self._settled_primes.clear()
        result["collected"] = await self._collect(now)
        self._observe_prime_duty(now, "unknown")
        reason = self._due(now, freed=bool(result["collected"]))
        if reason is None and self.config.allocation != old_allocation:
            reason = "allocation_changed"
        if reason is None and self.bound.manifest_id != old_manifest:
            reason = "bundle_changed"
        if reason:
            # Before the sweep, so it reads the turn a release just changed.
            result["collected"] += self.work.release(now)
            summary: dict[str, Any] = {"reason": reason, "open": 0, "dispatched": [], "error": None}
            try:
                await self.work.sweep(now, summary)
            except (ForgejoError, MiddenError, CheckoutError, ChitError) as exc:
                summary["error"] = str(exc)[:300]
                searches = getattr(self.work, "searches", None)
                if searches is not None:
                    searches.reset()
            # A sweep on the last good revision does not hide that the current one cannot run.
            self.store.record_sweep(self.config.id, reason=reason, error=summary["error"] or self.fault, now=now)
            result["sweep"] = summary
        if self.own_scheduler:
            admission = await self.scheduler.grant({self.job_id: self}, now)
            started = [row["activation_id"] for row in admission if row.get("activation_id")]
            if failed := [row for row in admission if not row.get("activation_id")]:
                result["admission_failed"] = failed
            if result["sweep"] is not None:
                result["sweep"]["dispatched"] = started
            elif started:
                result["started"] = started
        return result

    def _observe_prime_duty(self, now: datetime, pause_state: str) -> None:
        if self.bound is None or self.config.kind != SUPERVISE or self.config.interactive or self.conversation:
            return
        if (
            self._duty_at is not None
            and now - self._duty_at < timedelta(seconds=15)
            and pause_state == self._duty_pause_state
        ):
            return
        self._duty_at, self._duty_pause_state = now, pause_state
        paused = pause_state != "unknown"
        try:
            project(self.store, self.web_store, self.job_id, now, {} if paused else self._settled_primes)
        except (AttributeError, sqlite3.Error, ValueError):
            log.exception("could not project prime duty for %s", self.job_id)
        observe_decision(
            self.store,
            self.job_id,
            source="storm_pause",
            scope="storm control",
            kind=pause_state,
            label="Storm paused by operator" if paused else "",
            now=now,
            max_gap_s=45,
        )

    def _due(self, now: datetime, *, freed: bool) -> str | None:
        triggers = self.web_store.take_watch_triggers(self.config.id)
        if self.config.trigger_bound:
            triggers = [
                trigger
                for trigger in triggers
                if not trigger["source"].startswith("webhook:")
                or trigger["source"].removeprefix("webhook:") in self.config.webhook_events
            ]
        if triggers:
            for item in sorted({item for trigger in triggers for item in trigger["retry"]}):
                self.work.retire(item)
            return "trigger:" + ",".join(sorted({trigger["source"] for trigger in triggers}))
        last = self.store.last_sweep(self.config.id)
        if last is None:
            return "startup"
        if self.config.interval_seconds and now - last >= timedelta(seconds=self.config.interval_seconds):
            return "interval"
        wants_replay = getattr(self.work, "wants_replay", None)
        if wants_replay and wants_replay(now, freed=freed):
            return "flow_replay"
        # A slot freed while this job had work waiting: read the forge again before it starts.
        if self.backlog and freed:
            return "slot_freed"
        return None

    # -- starting an activation ---------------------------------------------

    def _withdraw(self) -> None:
        self.scheduler.withdraw(self.job_id)
        searches = getattr(self.work, "searches", None)
        if searches is not None:
            searches.reset()

    def admission_cases(self) -> list[Any]:
        cases = self.work.running()
        searches = getattr(self.work, "searches", None)
        if searches is not None:
            cases.extend(searches.stopping())
        return cases

    async def yield_search(self, case: Any, now: datetime) -> bool:
        state = (self.web_store.job(self.job_id) or {}).get("state")
        if case.kind != SEARCH or state in {PAUSED, STOPPED, ARCHIVED} or self._may_have_suspended:
            return False
        return await self.work.searches.yield_slot(case, now, "eligible work needs the capacity")

    def free_slots(self) -> list[int]:
        live = {case.slot for case in self.work.running()}
        leased = {int(row.resource) for row in self.store.q.held_watch_slots(watch_id=self.job_id).fetchall()}
        return sorted(set(range(self.config.slots)) - live - leased)

    def activation_id(self, prefix: str, item: int, sha: str, attempt: int) -> str:
        # Short: an activation's socket paths must fit Linux's 107 bytes.
        tag = hashlib.sha256(self.config.id.encode()).hexdigest()[:4]
        return f"{prefix}{tag}-{item}-{sha[:10]}-{attempt}"

    def workspace(self, slot: int, sha: str, *, role: str | None = None, **extra: Any) -> dict[str, Any]:
        """Ask the workflow what a workspace is; the kind of source is the provider that makes one."""
        if self.bound.workflow is None:
            return {"slot": slot, "commit": sha, **extra}
        try:
            step = self.bound.workflow.resource_enter(
                role or self.config.role, "workspace", {"slot": slot, "head_sha": sha, **extra}
            )
        except ValueError as exc:
            raise CheckoutError(f"workspace hook: {exc}") from exc
        if step.get("slot") != slot or step.get("commit") != sha:
            raise CheckoutError("the workflow's workspace hook must check the assigned slot out at the commit")
        return step

    def saved_session(self, root: str | None) -> str | None:
        """The Pi session an earlier activation left, for a later one to continue; None
        when there is none to continue, and the later one starts afresh."""
        if not root:
            return None
        saved = sorted(
            (self.instance_root / "activations" / root / "pi-session").glob("*_*.jsonl"),
            key=lambda path: path.stat().st_mtime,
        )
        return saved[-1].stem.rpartition("_")[2] if saved else None

    async def launch(
        self,
        *,
        activation_id: str,
        task_ref: str,
        tasking: str,
        worktree: Path,
        context: dict[str, Any],
        record: Callable[..., None],
        forge: dict[str, str] | None,
        now: datetime,
        resume: tuple[str, str] | None = None,
        role: str | None = None,
        actor_override: dict[str, Any] | None = None,
        model_override: dict[str, str] | None = None,
        prompt_override: str | None = None,
        system_prompt: str | None = None,
        prompt_prefix: str = "",
        test_policy: str | None = None,
        test_base: str | None = None,
        test_target: str | None = None,
        skill_paths: tuple[Path, ...] | None = None,
        ship_when_green: bool | None = None,
        checks_json: str | None = None,
        guard_json: str | None = None,
        hold_pull: int | None = None,
    ) -> str | None:
        """Start one activation of one of the source's roles, its first by default. Returns why it
        did not start, if it did not. `resume` is the activation whose Pi session this one
        continues, and that session's id."""
        bound = self.bound
        role = role or self.config.role
        # Only what the workflow's input manifest declares reaches the template.
        prompt = (
            prompt_override
            if prompt_override is not None
            else bound.templates[role].render(**{name: context[name] for name in bound.inputs[role]})
        )
        prompt = prompt_prefix + prompt
        actor = actor_override if actor_override is not None else bound.actors[role]
        if role == "critic" and "max_elapsed_seconds" not in actor["budget"]:
            actor = {**actor, "budget": {**actor["budget"], "max_elapsed_seconds": 3600}}
        if model_override is not None:
            same_model = all(actor[key] == model_override[key] for key in ("provider", "model"))
            actor = {**actor, **model_override, "parameters": actor["parameters"] if same_model else {}}
        if self.conversation and "max_elapsed_seconds" in actor["budget"]:
            actor = {
                **actor,
                "budget": {key: limit for key, limit in actor["budget"].items() if key != "max_elapsed_seconds"},
            }
        if skill_paths is None and role == "mender":
            skill_paths = bound.skills.get(role)
        # Recorded before launch, with exactly what it is launched with: a crash from here
        # on leaves a case the next tick collects.
        # A daemon role has no persona of the job's: it runs on the overrides it was given.
        packet_actor = {"manifest_id": bound.manifest_id, **actor} if bound.manifest_id else actor
        record(
            graph_revision=bound.graph_revision,
            persona_revision=bound.persona_revisions.get(role, 0),
            actor=packet_actor,
            prompt=prompt,
        )
        agent = agent_id(self.config.id, self.config.kind, role, task_ref, activation_id)
        self.audit.bind(agent, role, activation_id, now)
        try:
            secrets = (
                self._runner_secrets("mender")
                if role == INTERACTIVE_IMPLEMENTER
                else self._runner_secrets(role)
                if actor_override is None
                else {}
            )
            for variable, marker in actor.get("secret_env", {}).items():
                reference = credential_reference(marker)
                privileged = {"OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_TOKEN", "OP_CONNECT_HOST"}
                if variable in privileged or reference.removeprefix("env:") in privileged:
                    raise ValueError("actor environment cannot carry password manager credentials")
                value = resolve_credential(reference, self.environ)
                if "\0" in value:
                    raise ValueError(f"actor environment variable {variable} contains a null byte")
                secrets[variable] = value
            credential = self._credential_file(activation_id, forge, secrets) if forge or secrets else None
            ledger_home = self.ledger_home() if role in LEDGER_ROLES and not self.conversation else None
            self.audit.record(activation_id, WORKSPACE, str(worktree), "acquire", now)
            slot = next((case.slot for case in self.work.running() if case.activation_id == activation_id), None)
            if slot is not None and slot >= 0:  # A head holds none: its case marks that with -1.
                self.audit.record(activation_id, SLOT, str(slot), "acquire", now)
            if hold_pull is not None:
                self.audit.record(
                    activation_id, PULL_HOLD, pull_resource(self.config.repo_key, hold_pull), "acquire", now
                )
            use_ship = (
                ship_when_green
                if ship_when_green is not None
                else self.config.kind == SUPERVISE and role == "mender" and not task_ref.startswith("trusted-refresh:")
            )
            activation = self.manager.launch(
                campaign_id=self.config.id,
                activation_id=activation_id,
                cwd=worktree,
                pi=self.pi,
                role=role,
                task_ref=task_ref,
                model_config={
                    key: actor[key]
                    for key in ("template", "provider", "model", "thinking", "parameters", "budget", "tool_timeouts")
                    if key in actor
                },
                agent_id=agent,
                bazel_cache_dir=self.instance_root / "watch" / self.config.id / "bazel-cache",
                readable_paths=() if role == SEARCH else self.config.readable_paths,
                forge_file=credential,
                **({"ledger_home": ledger_home} if ledger_home else {}),
                **(
                    {"actions_manifest": bound.actions_manifest}
                    if role == "supervisor" and bound.actions_manifest
                    else {}
                ),
                **({"ship_when_green": True} if use_ship else {}),
                **({"checks_json": checks_json} if checks_json is not None else {}),
                **({"guard_json": guard_json} if guard_json is not None else {}),
                **(
                    {"test_policy": test_policy, "test_base": test_base, "test_target": test_target}
                    if test_policy is not None
                    else {}
                ),
                **({"skill_paths": skill_paths} if skill_paths else {}),
                **({"system_prompt": system_prompt} if system_prompt is not None else {}),
                **({"worker_session_root": resume[0], "worker_pi_session_id": resume[1]} if resume else {}),
            )
            self.audit.record(
                activation_id,
                ASSIGNMENT,
                task_ref.partition("@")[0] or activation_id,
                "acquire",
                now,
                detail=tasking[:200],
            )
            if credential is not None:
                self.audit.record(
                    activation_id,
                    CREDENTIAL,
                    str(credential),
                    "acquire",
                    now,
                    detail=",".join(sorted([*(forge or {}), *secrets])),
                )
            if ledger_home is not None:
                self.audit.record(activation_id, LEDGER_HOME, str(ledger_home), "use", now)
            self.web_store.register_activation(
                activation_id=activation_id, job_id=self.config.id, role=role, task_ref=task_ref, tasking=tasking[:200]
            )
            client = self.driver(activation.driver_socket)
            deadline = asyncio.get_running_loop().time() + self.runner_ready_timeout
            while True:
                try:
                    await client.summary()
                    break
                except (OSError, ConnectionError):
                    if asyncio.get_running_loop().time() >= deadline:
                        raise TimeoutError("runner did not become ready")
                    await asyncio.sleep(0.2)
            await client.start_activation(
                activation_id=activation_id, role=role, task_ref=task_ref, task_revision=None, message=prompt
            )
        except Exception as exc:
            detail = f"launch failed: {exc}"
            try:
                await self.close(activation_id, "failed", now, detail=detail)
            except (sqlite3.Error, OSError, RuntimeError) as cleanup_error:
                # Keep the workspace lease until the case can be finished, but stop its process now.
                await self.stop(activation_id)
                log.warning("could not finish failed launch %s: %s", activation_id, cleanup_error)
            return detail[:300]
        return None

    def _runner_secrets(self, role: str) -> dict[str, str]:
        """Resolve only the credentials provisioned to runners and selected for this role."""
        secrets = {}
        directory = self.environ.get("CREDENTIALS_DIRECTORY")
        for variable, name in self.config.runner_secrets.get(role, {}).items():
            credential = f"runner-{name}"
            try:
                value = (Path(directory) / credential).read_text().rstrip("\n") if directory else ""
            except (OSError, UnicodeError):
                value = ""
            if not value or "\0" in value:
                raise ValueError(f"runner secret {credential} requested by role {role} is unavailable")
            secrets[variable] = value
        return secrets

    def ledger_home(self) -> Path:
        """The job's tattle ledgers. Leaky on purpose: no activation's ending, restart or
        cleanup removes it, so the same head keeps the same ledgers through a whole run and
        they stay on disk afterwards for audit and recovery."""
        home = self.instance_root / "ledgers" / self.config.id
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        return home

    def _credential_file(self, activation_id: str, forge: dict[str, str] | None, secrets: dict[str, str]) -> Path:
        """Credentials for one runner to read; `close` removes the file."""
        directory = self.instance_root / "activations" / activation_id
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = directory / "forge.json"
        payload: dict[str, Any] = dict(forge or {})
        if secrets:
            payload["secrets"] = secrets
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            json.dump(payload, stream)
        return path

    # -- collecting ---------------------------------------------------------

    async def _collect(self, now: datetime) -> list[dict[str, Any]]:
        finished = []
        owed = self.work.owed  # what the agent was to hand back: "a verdict", "an outcome"
        for case in self.work.running():
            answer = self.work.result(case.activation_id)
            if answer:
                finished.append(await self.work.deliver(case, answer, now))
                continue
            deadline = getattr(self.work, "deadline_elapsed", None)
            if deadline and deadline(case, now):
                finished.append(await self.work.expire(case, now))
                continue
            socket = self.instance_root / "driver" / case.activation_id / "driver.sock"
            try:
                summary = await self.driver(socket).summary()
            except (OSError, ConnectionError, RuntimeError):
                if now - datetime.fromisoformat(case.started_at) > STARTUP_GRACE:
                    finished.append(await self.work.abandoned(case, now, f"runner is gone without {owed}"))
                continue
            self.audit.alias(case.activation_id, summary.get("agent_name"), now)
            if (
                summary.get("role") == HEAD
                and summary.get("agent_phase") == "settled"
                and not summary.get("is_streaming")
                and not summary.get("execution_suspended")
                and type(summary.get("last_sequence")) is int
            ):
                self._settled_primes[case.activation_id] = (summary["last_sequence"], now.timestamp())
            if (
                getattr(case, "kind", "") == "trusted_refresh"
                and summary.get("agent_phase") == "settled"
                and not summary.get("is_streaming")
            ):
                finished.append(await self.work.refreshes.collect(case, {}, now))
                continue
            if getattr(case, "kind", "") == SEARCH:
                if closed := await self.work.searches.collect(case, summary, now):
                    finished.append(closed)
                if not _never_started(summary) or closed:
                    continue
            if _never_started(summary) and now - datetime.fromisoformat(case.started_at) > STARTUP_GRACE:
                # Launched, but the dispatcher that launched it went away before handing it its task: the
                # runner waits for a task nobody will send. Hand it the one it was launched for.
                await self._restart_activation(case.activation_id, summary, socket)
                continue
            if summary["budget"]["state"] != "within":
                finished.append(await self.work.abandoned(case, now, f"activation budget reached without {owed}"))
            elif self.keeps_alive(case):
                continue  # Settled is waiting: a head is woken by what it is told, never nudged.
            elif summary["agent_phase"] == "settled" and not summary["is_streaming"]:
                sequence = self.web_store.undriven_settled_sequence(case.activation_id, summary["last_sequence"])
                if not sequence:
                    continue
                queued = self.web_store.continuation_commands(case.activation_id)
                if f"continue:{case.activation_id}:{sequence}" in queued:
                    continue
                if len(queued) >= self.config.max_nudges:
                    finished.append(
                        await self.work.abandoned(
                            case, now, f"settled {len(queued) + 1} times without submitting {owed}"
                        )
                    )
                else:
                    self.web_store.queue_continuation(case.activation_id, sequence)
        return finished

    async def _restart_activation(self, activation_id: str, summary: dict[str, Any], socket: Path) -> None:
        packet = self.store.q.packet(activation_id=activation_id)
        if packet is None:
            log.warning("runner %s never started its activation and has no recorded prompt", activation_id)
            return
        log.warning("runner %s never started its activation; handing it its task again", activation_id)
        # The same command id the launch used: a runner that did receive it answers that it already has.
        await self.driver(socket).start_activation(
            activation_id=activation_id,
            role=summary["role"],
            task_ref=summary["task_ref"],
            task_revision=None,
            message=packet.prompt,
        )

    async def _set_running_suspension(self, operation: str) -> list[str]:
        pending = []
        apply = getattr(self.manager, operation, None)
        for case in self.work.running():
            try:
                if apply and await asyncio.to_thread(apply, case.activation_id):
                    continue
            except (OSError, RuntimeError, ValueError) as exc:
                log.warning("%s failed for %s: %s", operation, case.activation_id, exc)
            pending.append(case.activation_id)
        return pending

    async def _shut_down(self, now: datetime) -> list[str]:
        """Stop every agent the storm runs; once per stop, let its work release what it holds on the forge."""
        if not getattr(self, "_shut", False):
            hook = getattr(self.work, "shut_down", None)
            if hook is not None:
                hook(now)
            self._shut = True
        closed = []
        for case in list(self.work.running()):
            await self.close(case.activation_id, "failed", now, detail="stopped: the storm was stopped")
            closed.append(case.activation_id)
        return closed

    async def stop(self, activation_id: str) -> bool:
        """Stop a finished activation, keeping its lease while the runner refuses or is shutting down."""
        cancelled = (self.web_store.job(self.job_id) or {}).get("state") == STOPPED
        resume = getattr(self.manager, "resume_activation", None)
        if resume:
            try:
                if not await asyncio.to_thread(resume, activation_id):
                    return await self._stop_orphaned(activation_id) if cancelled else False
            except (OSError, RuntimeError, ValueError) as exc:
                log.warning("could not release suspension for finished runner %s: %s", activation_id, exc)
                return await self._stop_orphaned(activation_id) if cancelled else False
        try:
            socket = driver_directory(self.instance_root / "activations", activation_id) / "driver.sock"
            driver = self.driver(socket)
            await asyncio.wait_for(driver.stop_after_settled(activation_id), timeout=5)
            return True
        except TimeoutError:
            return await self._stop_orphaned(activation_id) if cancelled else False
        except (OSError, ConnectionError):
            pass
        except ValueError:
            return False
        except RuntimeError as exc:
            if cancelled:
                if str(exc) == "Pi turn is not settled" and await self._interrupt_and_stop(driver, activation_id):
                    return True
            elif str(exc) != "initial activation command is not accepted":
                return False
            else:
                try:
                    initial = await asyncio.wait_for(driver.initial_status(), timeout=5)
                except (OSError, RuntimeError, ValueError):
                    return False
                if initial["status"] not in {"absent", "rejected"}:
                    return False
        return await self._stop_orphaned(activation_id)

    async def _interrupt_and_stop(self, driver: Any, activation_id: str) -> bool:
        session = self.web_store.session(activation_id)
        if not session or session["job_id"] != self.job_id:
            return False
        try:
            result = await asyncio.wait_for(
                driver.interrupt_activation(
                    activation_id=activation_id,
                    outcome="cancelled",
                    role=session["persona"],
                    task_ref=session["task_ref"],
                    task_revision=None,
                ),
                timeout=5,
            )
            if result["status"] != "confirmed":
                return False
            await asyncio.wait_for(driver.stop_after_settled(activation_id), timeout=5)
            return True
        except (OSError, RuntimeError, ValueError):
            return False

    async def _stop_orphaned(self, activation_id: str) -> bool:
        stop_orphaned = getattr(self.manager, "stop_orphaned", None)
        if stop_orphaned is None:
            return not (self.instance_root / "activations" / activation_id / "control.sock").is_socket()
        try:
            return await asyncio.to_thread(stop_orphaned, activation_id)
        except (OSError, RuntimeError, ValueError) as exc:
            log.warning("could not verify or stop runner %s: %s", activation_id, exc)
            return False

    async def alive(self, activation_id: str) -> bool:
        """Whether an activation's runner still answers."""
        socket = self.instance_root / "driver" / activation_id / "driver.sock"
        try:
            await self.driver(socket).summary()
        except (OSError, ConnectionError, RuntimeError):
            return False
        return True

    async def reap(self) -> list[str]:
        """Repeat the stop request to every finished runner that has not yet agreed."""
        stopped = []
        for activation_id in sorted(self.stopping):
            if await self.stop(activation_id):
                self.stopping.discard(activation_id)
                # Already released activations are also reaped on startup. Their old slot
                # can now belong to an entirely different repair.
                if self.store.q.held_resources(activation_id=activation_id).fetchall():
                    self.unreleased.add(activation_id)
                stopped.append(activation_id)
        for activation_id in list(self._finished_sessions):
            self._archive_finished_session(activation_id)
        return stopped

    def _archive_finished_session(self, activation_id: str) -> None:
        if activation_id in self.stopping and (self.web_store.job(self.job_id) or {}).get("state") == STOPPED:
            return
        try:
            session = self.web_store.session(activation_id)
            if (
                session
                and session["job_id"] == self.job_id
                and (session["status"] != "archived" or session["ended_at"] is None)
            ):
                self.web_store.set_session_status(
                    activation_id, "archived", ended_at=self._finished_sessions[activation_id]
                )
        except (sqlite3.Error, OSError, RuntimeError) as exc:
            log.warning("could not archive finished session %s: %s", activation_id, exc)
        else:
            self._finished_sessions.pop(activation_id, None)

    def release_resources(self, activation_id: str) -> None:
        """Once an activation's runner has stopped: its worktree goes, with the scratch in it,
        and so does its Pi session's `tool-logs/` scratch. The session log stays: it holds what
        the agent consumed, and is the record. Neither goes while another activation uses it."""
        free = getattr(self.work, "free", None)
        try:
            if free is not None:
                free(activation_id)
        except (CheckoutError, OSError) as exc:
            # Keep the lease and retry before another activation can overwrite the slot.
            self.unreleased.add(activation_id)
            log.warning("could not release workspace for %s: %s", activation_id, exc)
            return
        self.audit.release_all(activation_id, datetime.now(timezone.utc), detail="runner stopped")
        self.unreleased.discard(activation_id)
        root_of = getattr(self.work, "session_root_of", lambda _activation_id: None)
        live = {
            session
            for case in self.work.running()
            for session in (case.activation_id, root_of(case.activation_id))
            if session
        }
        for session in {activation_id, root_of(activation_id)} - live - {None}:
            shutil.rmtree(self.instance_root / "activations" / session / "pi-session" / "tool-logs", ignore_errors=True)

    async def close(
        self, activation_id: str, state: str, now: datetime, *, stop_accepted: bool = False, **fields: Any
    ) -> dict[str, Any]:
        self.work.finish(activation_id, state, now=now, **fields)
        self._finished_sessions[activation_id] = now.isoformat()
        credential = self.instance_root / "activations" / activation_id / "forge.json"
        credential.unlink(missing_ok=True)
        if (CREDENTIAL, str(credential)) in {
            (row.kind, row.resource) for row in self.store.q.held_resources(activation_id=activation_id).fetchall()
        }:
            self.audit.record(activation_id, CREDENTIAL, str(credential), "release", now, detail=state)
        if stop_accepted or await self.stop(activation_id):
            self.release_resources(activation_id)
        else:
            self.stopping.add(activation_id)
        self._archive_finished_session(activation_id)
        return {"activation_id": activation_id, "state": state, **fields}
