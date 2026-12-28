"""Drive a workflow's source: bind revisions, collect finished runners, sweep, and launch."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import logging
import math
import os
import shutil
import sqlite3
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta, timezone
from functools import partial
from importlib.resources import files
from pathlib import Path
from typing import Any

import jinja2
from starlark import StarlarkError

from firestorm.agents import agent_id
from firestorm.bundles.actions import for_job, prime_actions
from firestorm.bundles.binding import (
    Resolved,
    active_manifest,
    applied_config,
    bind_event_source,
    credential_reference,
    job_binding,
    resolve,
    standing_job_settings,
    standing_target_for_job,
    target_scope,
)
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.follow import conflict_phase
from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER, SavedGraphBundle
from firestorm.bundles.prompt_fragments import actor_prompt_environment
from firestorm.bundles.repair import DEFAULT_VERDICT, RepairPolicy
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.runtime import RuleError
from firestorm.plugins.agent import (
    EFFICACY_AUDIT,
    conversation_policy,
    goal_session_routing,
    profile_for,
    worktree_conversation_modes,
)
from firestorm.plugins.chit import ChitCli, ChitError
from firestorm.plugins.forgejo import Forgejo, ForgejoError, PullRequest
from firestorm.plugins.git import CheckoutError, ReviewCheckout
from firestorm.plugins.midden import Midden, MiddenError
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.saved import SEARCH
from firestorm.runtime.activation import SessionFork, prepare_pi_fork
from firestorm.runtime.control_sandbox import project_scratch_path
from firestorm.runtime.handoff import PhaseHandoff
from firestorm.runtime.journal import runner_journal_path
from firestorm.runtime.paths import ACTIVATION_BAZEL_CACHE_DIR, driver_directory, worker_pi_transcript
from firestorm.runtime.pi_resources import head_pi_resources
from firestorm.runtime.runner_client import DriverClient, RunnerClient, reload_idle_sequence, settled_model_failure
from firestorm.statechart import StateChart
from firestorm.storms import ARCHIVED, DETACH_CONVERSATION_TRIGGER, DONE, PAUSED, STOPPED
from firestorm.trackers.tattle import ensure_plan_default
from firestorm.watch import commands
from firestorm.watch.audit import (
    ASSIGNMENT,
    CREDENTIAL,
    LEDGER_HOME,
    PULL_HOLD,
    SLOT,
    VISIBLE_PULL_HOLD,
    WORKSPACE,
    ResourceAudit,
    pull_resource,
)
from firestorm.watch.audit_operations import audit_operation_help
from firestorm.watch.cases import ADMISSION_FAILED, WatchStore
from firestorm.watch.chit import Frontier
from firestorm.watch.ci_diagnostics import RunnerDiagnostics
from firestorm.watch.config import (
    CHIT,
    INGRESS_TRIGGER_PREFIX,
    LEDGER,
    MEND,
    REVIEW,
    SUPERVISE,
    TRACKER_BY_KIND,
    WatchConfig,
    resolve_credential,
    validate_source,
)
from firestorm.watch.duty_records import observe_decision, project
from firestorm.watch.efficacy import SamplingPolicy
from firestorm.watch.lifecycle import remove_scratch_tree, seconds
from firestorm.watch.mend import Mending
from firestorm.watch.mend_policy import bind_mend_turn
from firestorm.watch.owner_ci_wake import OwnerCIWakePolicy
from firestorm.watch.pull_hold import VisiblePullHold
from firestorm.watch.review import CIRCUIT_PAUSE_DETAIL, Reviewing
from firestorm.watch.review_continuation import ContinuationPolicy
from firestorm.watch.review_reactor import REACTOR, ReactorDecision, ReactorError, ReviewReactor
from firestorm.watch.review_sweep import SWEEP, ReviewSweep
from firestorm.watch.review_turn import ReviewTurnBinding, ReviewTurns, TurnSlot
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.sources import EventSource
from firestorm.watch.supervise import HEAD, Supervising
from firestorm.workflow import SavedGraph

#: What drives each kind of source.
WORK = {REVIEW: Reviewing, MEND: Mending, LEDGER: Mending, CHIT: Frontier, SUPERVISE: Supervising}
#: A runner may take this long to open its sockets before its absence means it is gone.
STARTUP_GRACE = timedelta(seconds=90)
_RUNNER_INPUT_EVENTS = {"activation_prompt", "owner_message", "firestorm_notice"}
log = logging.getLogger(__name__)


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
class _CoordinationContext:
    """Facts from the current settings and conversation, not from an activation's saved pin."""

    config: WatchConfig
    detached: bool

    @property
    def coordinates(self) -> bool:
        return self.config.kind == SUPERVISE

    @property
    def invokes_binding(self) -> bool:
        return self.coordinates and not self.config.interactive

    @property
    def repository(self) -> tuple[str, str] | None:
        if self.config.repo and self.config.forgejo_url:
            return self.config.forgejo_url.rstrip("/"), self.config.repo
        return None

    @property
    def seeds_missing_plan(self) -> bool:
        return self.coordinates and not self.detached

    def defaults_to_worker_checks(self, task_ref: str) -> bool:
        return self.coordinates and not task_ref.startswith("trusted-refresh:")


@dataclass(frozen=True)
class Bound:
    """The settings, workspace contract and actors loaded for one source."""

    graph_revision: int
    actor_profile_revisions: dict[str, int]
    workflow: SavedGraph | None
    config: WatchConfig
    templates: dict[str, jinja2.Template]
    inputs: dict[str, tuple[str, ...]]
    template_sources: dict[str, str]
    actors: dict[str, dict[str, Any]]
    manifest_id: str | None = None
    rule_workflow: str | dict[str, Any] | None = None
    target: dict[str, Any] | None = None
    mend_strategy: str = "heavy"
    bundle: Any = None
    rules: PinnedRules | None = None
    efficacy_policy: SamplingPolicy = field(default_factory=SamplingPolicy)
    review_turns: ReviewTurns | None = None
    turn_chart: StateChart | None = None
    turn_offer_chart: StateChart | None = None
    turn_baseline_chart: StateChart | None = None
    turn_compat_chart: StateChart | None = None
    review_sweep: ReviewSweep | None = None
    auto_rebase_chart: StateChart | None = None
    landing_chart: StateChart | None = None
    review_continuation: ContinuationPolicy | None = None
    review_reactor: ReviewReactor | None = None
    owner_ci_wake: OwnerCIWakePolicy | None = None
    review_verdicts: Callable[..., Any] | None = None
    on_review_verdict: RepairPolicy | None = None
    repair_step: dict[str, str] | None = None
    repair_policy: RepairPolicy | None = None
    rebase_conflict_phase: dict[str, str] | None = None
    skills: dict[str, tuple[Path, ...]] = field(default_factory=dict)
    #: The applied bundles this revision was bound against: a new one rebinds.
    bundles: str | None = None
    overrides: dict[str, Any] = field(default_factory=dict)
    param_values: dict[str, Any] = field(default_factory=dict)
    advisory_slots: tuple[str, int, int] | None = None
    #: The actions the job's head may take, written for its tool, where its Stormfile adds its own.
    actions_manifest: Path | None = None

    def render_prompt(self, role: str, context: dict[str, Any]) -> str:
        # Only what the workflow's input manifest declares reaches the template.
        return self.templates[role].render(**{name: context[name] for name in self.inputs[role]})

    def resolve_audit_activation(self, *, job: str, authority: str, dossier: str) -> tuple[dict[str, Any], str]:
        """Use the current binding for both model and prompt, with independent installed fallbacks."""
        activation = EFFICACY_AUDIT
        actor = self.actors.get(activation.session_class)
        if not actor:
            fallback = self.actors[activation.fallback_class]
            actor = {
                **fallback,
                "budget": {**fallback["budget"], "max_elapsed_seconds": activation.elapsed_seconds},
            }
        template = self.templates.get(activation.session_class)
        context = {"job": job, "authority": authority, "dossier": dossier}
        if template is None or "audit_operation_help" in self.inputs.get(activation.session_class, ()):
            context["audit_operation_help"] = audit_operation_help(authority)
        if template is None:
            source = files("firestorm").joinpath("templates", "prompts", activation.fallback_prompt).read_text()
            template = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).from_string(source)
        return actor, template.render(**context)

    def attr_graph(self, name: str) -> RuleGraph | None:
        """Resolve an optional policy on this binding, never on a reused worker's old pin."""
        ref = (self.target or {}).get("attr", {}).get(name)
        if ref is None:
            return None
        if self.rules is None:
            raise RuleError(f"cannot resolve {name!r} without pinned rules")
        return self.rules.native.graph(ref)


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
        self.idle_hibernate_seconds = seconds(self.environ, "FIRESTORM_IDLE_HIBERNATE_SECONDS", 900)
        self._idle_heads: dict[str, tuple[int, datetime]] = {}
        self._parking_missing_since: dict[str, datetime] = {}
        #: Continuous dispatch collects offers here and forwards them to the instance
        #: scheduler. A standalone service admits for itself.
        self.scheduler = scheduler or Scheduler()
        self.own_scheduler = scheduler is None
        self._review_offers_invalidated = False
        self.bound: Bound | None = None
        self.conversation: dict[str, Any] | None = None
        self.binding: tuple[str, ...] | None = None
        #: The source's policy and its already-authorized clients.
        self.work: Any = None
        self.source: EventSource[Any] | None = None
        self.fault: str | None = None
        self.faulted: tuple[int, datetime] | None = None
        self.store.ensure(job_id)
        self._finished_sessions = self.store.finished(job_id)
        self._may_have_suspended = True
        self._suspended: set[str] = set()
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

    def drained(self, state: str) -> bool:
        """Whether a successful terminal pass has finished its local cleanup."""
        if self.stopping or self.unreleased or self._finished_sessions or self.backlog:
            return False
        if self.work is None:
            return not self.fault
        investigation = getattr(getattr(self.work, "investigators", None), "future", None)
        return (
            not self.admission_cases()
            and (investigation is None or investigation.done())
            and (state == DONE or getattr(self, "_shut", False))
        )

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
        revision = settings["revision"] if settings else bundle.revision if bundle else 0
        if self.faulted and self.faulted[0] == revision and now - self.faulted[1] < REBIND_AFTER:
            return self.fault
        try:
            seen = active_manifest(self.instance_root)
            use_applied = bool(seen and not self.conversation)
            overrides = self.web_store.tunable_overrides(self.job_id, now=now) if use_applied else {}
            if (
                self.bound is None
                or self.bound.graph_revision != revision
                or self.bound.bundles != seen
                or self.bound.overrides != overrides
                or (settings is not None and self.bound.workflow is not None)
            ):
                job = self.web_store.job(self.job_id) or {}
                repository = job.get("tracker", "").partition(":")[2]
                direct = None
                if use_applied:
                    direct = standing_target_for_job(self.instance_root, self.job_id, job, overrides=overrides)
                if direct:
                    if settings is None and bundle is not None:
                        settings = self.web_store.import_storm_configuration(self.job_id, bundle)
                    settings_revision = settings["revision"] if settings else revision
                    config = standing_job_settings(direct, settings)
                    self._bind(
                        {"revision": settings_revision},
                        seen=seen,
                        direct=(config, direct[1]),
                        overrides=overrides,
                    )
                elif self.bound and self.bound.config.trigger_bound:
                    self.bound = replace(
                        self.bound, config=replace(self.config, enabled=False), bundles=seen, overrides=overrides
                    )
                else:
                    definition: dict[str, Any] | SavedGraphBundle
                    if settings is not None:
                        definition = settings
                    elif bundle is None:
                        raise ValueError("the job has no workflow")
                    else:
                        definition = bundle
                        if use_applied:
                            forge = job.get("project_forge")
                            applied = (
                                resolve(
                                    self.instance_root,
                                    self.job_id,
                                    title=job.get("title"),
                                    repository=(forge, repository),
                                    invoke=job.get("tracker", "").startswith("goal:"),
                                )
                                if forge and repository
                                else None
                            )
                            if applied and applied.target["attr"].get("repo", {}).get("repo") == repository:
                                definition = self.web_store.import_storm_configuration(self.job_id, bundle)
                    self._bind(definition, seen=seen, overrides=overrides)
            fault, self.faulted = None, None
        except (ValueError, ForgejoError, MiddenError, jinja2.TemplateError) as exc:
            fault, self.faulted = f"workflow revision cannot run: {exc}"[:300], (revision, now)
        if fault != self.fault:
            self.fault = fault
            self.store.record_error(self.job_id, fault, now)
        return fault

    def _bind(
        self,
        definition: dict[str, Any] | SavedGraphBundle,
        *,
        seen: str | None,
        overrides: dict[str, Any],
        direct: tuple[WatchConfig, Resolved] | None = None,
    ) -> None:
        workflow = None
        actor_profile_revisions = {}
        if direct is not None:
            config, _ = direct
            actors, sources, inputs = {}, {}, {}
        elif isinstance(definition, SavedGraphBundle):
            workflow = SavedGraph.from_bundle(definition)
            if len(workflow.sources) != 1:
                raise ValueError("a watched job's workflow declares exactly one source")
            [entry] = workflow.sources.values()
            config = replace(entry["settings"], id=self.job_id)
            for role in config.roles:
                if "workspace" not in workflow.actors[role].resources:
                    raise ValueError(f"the workflow declares no workspace for {role}")
            defaults = workflow.actor_defaults()
            sources = defaults["templates"]
            inputs = defaults["inputs"]
            actors = {role: defaults["actors"][role] for role in config.roles}
            actor_profile_revisions = {role: definition.actor_revisions[role].revision for role in config.roles}
        else:
            config = validate_source(self.job_id, definition["kind"], definition["options"])
            defaults = definition["defaults"]
            actors = dict(defaults["actors"])
            sources = dict(defaults["templates"])
            inputs = {role: tuple(names) for role, names in defaults["inputs"].items()}
        job = self.web_store.job(self.job_id) or {}
        coordination = _CoordinationContext(config, detached=bool(self.conversation))
        repository = coordination.repository
        repo_spec = None
        if repository is not None:
            forge, repo = repository
            repo_spec = {
                "kind": "git_repo",
                "name": repo.split("/")[-1],
                "forge": forge,
                "repo": repo,
                "clone": config.clone_url,
                "trusted_ref": config.trusted_ref,
            }
        invoke_binding = coordination.invokes_binding
        # A detached conversation keeps the observed revision but does not use applied bindings or actions.
        applied = seen if not coordination.detached else None
        found = (
            job_binding(
                self.instance_root,
                self.job_id,
                (*config.roles, "finisher", "planner", "resolver", EFFICACY_AUDIT.session_class),
                title=job.get("title"),
                minions=config.minions if invoke_binding else None,
                interactive=config.interactive,
                repository=repository,
                project_repo=repo_spec,
                template=config.template,
                project_default=False,
                invoke=invoke_binding,
                resolved=direct[1] if direct else None,
                overrides=overrides,
            )
            if applied
            else None
        )
        if config.template and found is None:
            raise ValueError(f"applied prime template {config.template} is unavailable")
        pinned_sources = set()
        if found is not None:
            for role, bound in found["roles"].items():
                if bound["template_source"]:
                    sources[role] = bound["template_source"]
                    inputs[role] = bound["inputs"]
                    pinned_sources.add(role)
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
        if found and coordination.coordinates:
            policy_target = found["resolved"].attachment("mend")
        else:
            policy_target = found["target"] if found else {}
        rules = PinnedRules(found["bundle"]) if found else None
        decisions = policy_target.get("decisions", {})
        review_decisions = decisions if config.kind == REVIEW else {}
        review_turns = ReviewTurnBinding(review_decisions, rules).resolved() if config.kind == REVIEW else None
        if review_turns is not None:
            turn_chart = review_turns.scope_chart
            turn_baseline_chart = review_turns.chart(TurnSlot.BASELINE)
            turn_offer_chart = (
                review_turns.chart(TurnSlot.TURN)
                if review_turns.scope_slot is TurnSlot.BASELINE and review_turns.turn is not review_turns.baseline
                else None
            )
            turn_compat_chart = review_turns.chart(TurnSlot.COMPAT)
        else:
            turn = decisions.get("turn")
            turn_chart = rules.decision(turn) if turn else None
            turn_baseline_chart = turn_offer_chart = turn_compat_chart = None
        if config.kind in {MEND, LEDGER, SUPERVISE}:
            turn_chart = bind_mend_turn(turn_chart)
        sweep = review_decisions.get(SWEEP)
        review_sweep = ReviewSweep(found["bundle"], sweep) if sweep else None
        replay = review_decisions.get("auto_rebase")
        auto_rebase_chart = rules.decision(replay) if replay else None
        if auto_rebase_chart is not None and auto_rebase_chart.arity != 1:
            raise ValueError("a pinned auto_rebase must decide on one facts record")
        if turn_compat_chart is not None and (
            turn_compat_chart.arity != 3 or not {"observe_review", "admit_offer"}.issubset(turn_compat_chart.entries)
        ):
            raise ValueError("a pinned review turn_compat must support v2 observation and admission")
        landing = (
            policy_target.get("decisions", {}).get("landing")
            if config.kind == REVIEW and config.trigger_bound
            else None
        )
        landing_chart = rules.decision(landing) if landing else None
        review_verdicts = rebase_conflict_phase = on_review_verdict = None
        repair_step = None
        if found:
            if config.kind == REVIEW:
                attrs = found["target"]["attr"]
                route = attrs.get("on_verdict")
                repair_step = attrs.get("repair_step")
                # Before repair_step, stock routes used trunk's compatibility policy.
                if route and (repair_step or route != DEFAULT_VERDICT):
                    on_review_verdict = RepairPolicy(found["bundle"], route, "verdict")
            review_ref = (found["target"]["attr"].get("review_ref") or {}).get("ref")
            reviewer = found["targets"].get(review_ref, {})
            if select := reviewer.get("decisions", {}).get("verdicts_at_head"):
                review_verdicts = rules.policy(select)
            rebase_conflict_phase = conflict_phase(found["target"], found["targets"])
        skills = (
            {**{role: bound["skills"] for role, bound in found["roles"].items()}, "resolver": found["resolver_skills"]}
            if found
            else {}
        )
        work, source = self.work, self.source
        if config.binding != self.binding:
            # Reads the credentials and checks who they are before anything is started.
            work = WORK[config.kind](self, config)
            source = bind_event_source(config.kind, work)
        bundle = found["bundle"] if found else None
        pinned_environment = actor_prompt_environment(bundle)
        snapshot_environment = actor_prompt_environment(None)
        bound = Bound(
            graph_revision=definition.revision if isinstance(definition, SavedGraphBundle) else definition["revision"],
            workflow=workflow,
            config=config,
            inputs=inputs,
            actor_profile_revisions=actor_profile_revisions,
            template_sources=sources,
            templates={
                role: (pinned_environment if role in pinned_sources else snapshot_environment).from_string(source)
                for role, source in sources.items()
            },
            actors=actors,
            manifest_id=found["manifest_id"] if found else None,
            rule_workflow=found["workflow"] if found else None,
            target=found["target"] if found else None,
            mend_strategy=policy_target.get("attr", {}).get("strategy", "heavy"),
            bundle=bundle,
            rules=rules,
            efficacy_policy=SamplingPolicy(found["bundle"], found["efficacy_decisions"]) if found else SamplingPolicy(),
            review_turns=review_turns,
            turn_chart=turn_chart,
            turn_offer_chart=turn_offer_chart,
            turn_baseline_chart=turn_baseline_chart,
            turn_compat_chart=turn_compat_chart,
            review_sweep=review_sweep,
            landing_chart=landing_chart,
            auto_rebase_chart=auto_rebase_chart,
            review_continuation=ContinuationPolicy.bind(found["bundle"] if found else None, policy_target)
            if config.kind == REVIEW
            else None,
            review_reactor=ReviewReactor.bind(found["bundle"] if found else None, policy_target)
            if config.kind == REVIEW else None,
            owner_ci_wake=OwnerCIWakePolicy.bind(found["bundle"] if found else None, policy_target)
            if config.kind == REVIEW else None,
            review_verdicts=review_verdicts,
            on_review_verdict=on_review_verdict,
            repair_step=repair_step,
            repair_policy=RepairPolicy(found["bundle"], repair_step, "step") if repair_step else None,
            rebase_conflict_phase=rebase_conflict_phase,
            skills=skills,
            bundles=seen,
            overrides=overrides,
            param_values=found["resolved"].param_values if found else {},
            advisory_slots=found["resolved"].advisory_slots(config) if found else None,
            actions_manifest=self._actions_manifest(
                applied,
                config.template,
                invoke=coordination.coordinates,  # Unlike binding, action lookup does not use interactive mode.
                repository=repository,
            ),
        )
        role = INTERACTIVE_IMPLEMENTER if config.interactive else (config.role or HEAD)
        declaration = (found or {}).get("roles", {}).get(role, {}).get("mailbox", {})
        self.store.mailbox.configure(config.id, {**declaration, "primary_role": role})
        reviewing = isinstance(self.work, Reviewing)
        if reviewing:
            self._review_offers_invalidated |= self.backlog
        if reviewing or (self.bound is not None and self.bound.manifest_id != bound.manifest_id):
            # Queued callbacks belong to the old pin, even if the worker is reused.
            # Withdraw before publishing the new binding: its first sweep can fail before offering.
            self.scheduler.withdraw(self.job_id)
        self.work, self.source, self.binding, self.bound = work, source, config.binding, bound

    def _actions_manifest(
        self,
        applied: str | None,
        template: str | None,
        *,
        invoke: bool,
        repository: tuple[str, str] | None = None,
    ) -> Path | None:
        """Where the job's head reads what it may ask for, when its applied Stormfile adds actions of its own;
        None when it has only every prime's, which its tool already knows."""
        actions = (
            for_job(self.instance_root, self.job_id, template=template, invoke=invoke, repository=repository)
            if applied
            else prime_actions()
        )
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

    def notify_review_merge(self, pr: PullRequest) -> None:
        """A successful host merge is reason to refresh review watches' normal PR snapshots."""
        config = self.config
        for job in self.web_store.jobs():
            if job["tracker"] == f"{TRACKER_BY_KIND[REVIEW]}:{config.repo}" and (
                job.get("project_forge") or config.forgejo_url
            ).rstrip("/") == config.forgejo_url.rstrip("/"):
                self.web_store.submit_watch_trigger(job["id"], source="host_pr_merge", reason=f"PR #{pr.number} merged")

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
            self._idle_heads.clear()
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
        reviewing = isinstance(self.work, Reviewing)
        allocation_changed = self.config.allocation != old_allocation
        bundle_changed = self.bound.manifest_id != old_manifest
        pulls, observation_error = None, None
        if reviewing:
            try:
                reason, triggers, webhook_pulls, pulls, observation_error = await self._review_tick(
                    now,
                    result,
                    stopped=bool(stopped),
                    allocation_changed=allocation_changed,
                    bundle_changed=bundle_changed,
                )
            except RuleError as exc:
                self._withdraw()
                self._review_fault(now, result, exc)
                return result
        else:
            result["collected"] = await self._collect(now)
            if self.conversation and state == "running":
                self._retire_finished_conversation(now)
            needs_head = self._fire_wakes(now, result)
            self._observe_prime_duty(now, "unknown")
            reason, triggers, _ = await self._due(now, freed=bool(result["collected"]))
            if reason is None and needs_head and (self.job_id, "head") not in self.scheduler.waiting:
                reason = "scheduled_wake"
            if reason is None and stopped and self.conversation and state != DONE:
                reason = "runner_retired"  # A reopen may have arrived while the old Pi session was compacting.
            if reason is None and allocation_changed:
                reason = "allocation_changed"
            if reason is None and bundle_changed:
                reason = "bundle_changed"
        if reason:
            with self.store.feed_sweep(self.config.id):
                watermark = self.store.sweep_watermark()
                summary: dict[str, Any] = {"reason": reason, "open": 0, "dispatched": [], "error": None}
                released = []
                try:
                    if observation_error:
                        raise observation_error
                    if reviewing and pulls is None:
                        pulls, retired = await self.work.observe(
                            now, partial(self.source.poll, None, now), hinted_pulls=webhook_pulls,
                        )
                        result["collected"] += retired
                    # Before the sweep, so it reads the turn a release just changed.
                    if reviewing:
                        choose = partial(
                            self._review_choice, now, result, self.bound.review_reactor, "held", allowed=["release", "wait"]
                        )
                        released = self.work.release(now, choose)
                    else:
                        released = self.work.release(now)
                    result["collected"] += released
                    if reviewing:
                        await self.work.sweep(now, summary, pulls=pulls, choose_held=choose)
                        self._review_offers_invalidated = False
                    elif self.source is None:
                        await self.work.sweep(now, summary)
                    else:
                        # These sources are full snapshots. The trigger queue and event
                        # feed watermark are not source cursors. Poll at the sweep's
                        # existing read point, after any policy preparation.
                        await self.work.sweep(now, summary, poll=partial(self.source.poll, None, now))
                except (ValueError, StarlarkError):
                    if reviewing:
                        # No request from an earlier sweep may survive a policy refusal.
                        self.scheduler.withdraw(self.job_id)
                    raise
                except (ForgejoError, MiddenError, CheckoutError, ChitError) as exc:
                    summary["error"] = str(exc)[:300]
                    searches = getattr(self.work, "searches", None)
                    if searches is not None:
                        searches.reset()
                # A sweep on the last good revision does not hide that the current one cannot run.
                self.store.record_sweep(
                    self.config.id,
                    reason=reason,
                    error=summary["error"] or result.get("fault"),
                    now=now,
                    watermark=watermark,
                    triggers=triggers,
                    released=bool(released),
                )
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

    def _fire_wakes(self, now: datetime, result: dict[str, Any]) -> bool:
        fired, needs_head = self.web_store.fire_due_agent_wakes(self.job_id, now)
        if fired:
            result["agent_wakes_fired"] = fired
        return needs_head

    def _review_schedule_facts(
        self,
        now: datetime,
        *,
        freed: bool,
        triggers: list[dict[str, Any]],
    ) -> dict[str, Any]:
        last = self.store.last_sweep(self.job_id)
        clock = self.store.q.review_run_replay_clock(watch_id=self.job_id).next_at
        wakes = self.web_store.q.due_agent_wakes(job_id=self.job_id, now=now.astimezone(timezone.utc).isoformat())
        return {
            "triggers": [{key: t[key] for key in ("id", "source", "retry")} for t in triggers],
            "trigger_bound": self.config.trigger_bound,
            "webhook_events": list(self.config.webhook_events),
            "sweep_age": math.floor((now - last).total_seconds()) if last is not None else None,
            "interval": self.config.interval_seconds,
            "workflow_replay_in": math.ceil((datetime.fromisoformat(clock) - now).total_seconds())
            if clock
            else (0 if clock == "" else None),
            "dry_run": self.config.dry_run,
            "repair_pending": self.work.repairs.has_pending_work(),
            "agent_wakes_due": wakes.fetchone() is not None,
            "freed": freed,
            "backlog": self.backlog,
            "offers_invalidated": self._review_offers_invalidated,
        }

    async def _review_tick(
        self,
        now: datetime,
        result: dict[str, Any],
        *,
        stopped: bool,
        allocation_changed: bool,
        bundle_changed: bool,
    ) -> tuple[str | None, tuple[str, ...], frozenset[int], list[PullRequest] | None, Exception | None]:
        reactor = self.bound.review_reactor
        pending = self.web_store.watch_triggers(self.job_id)
        try:
            decision = self._review_decision(
                now,
                reactor,
                "before_collect",
                self._review_schedule_facts(now, freed=stopped, triggers=pending),
            )
        except ReactorError:
            # A bad schedule must not strand exhausted runners. Fence before
            # reading results, but do not authorize any discretionary effect.
            try:
                _, result["collected"] = await self.work.observe(now, partial(self.source.poll, None, now))
            except (ForgejoError, CheckoutError):
                pass
            else:
                await self._collect_reviews(now, None, result)
            raise
        plan = decision.outcome
        reason, triggers, dropped = plan["reason"], tuple(plan["triggers"]), plan["drop_triggers"]
        webhook_pulls = (
            self._take_review_triggers(pending, triggers, dropped)
            if "review_take_triggers" in decision.handoffs else frozenset()
        )
        pulls, observation_error = None, None
        if "review_sweep" in decision.handoffs or bundle_changed:
            # A due sweep or a changed bundle must fence the observed revision before report reads
            # or timeouts, regardless of what the reactor chooses to do with that report.
            try:
                pulls, result["collected"] = await self.work.observe(
                    now, partial(self.source.poll, None, now), hinted_pulls=webhook_pulls,
                )
            except (ForgejoError, CheckoutError) as exc:
                observation_error = exc
        needs_head = False
        for effect in decision.handoffs:
            if effect == "review_collect" and observation_error is None:
                await self._collect_reviews(now, reactor, result)
            elif effect == "review_fire_wakes":
                needs_head = self._fire_wakes(now, result)
        self._observe_prime_duty(now, "unknown")
        # A collection can free a slot or make a flow runnable within the same tick.
        if not reason:
            deferred = [t for t in pending if t["id"] not in dropped]
            decision = self._review_decision(
                now,
                reactor,
                "after_collect",
                {
                    **self._review_schedule_facts(now, freed=bool(result["collected"]), triggers=deferred),
                    "wake_needs_head": needs_head,
                    "head_waiting": (self.job_id, "head") in self.scheduler.waiting,
                    "allocation_changed": allocation_changed,
                    "bundle_changed": bundle_changed,
                },
            )
            plan = decision.outcome
            reason, triggers = plan["reason"], tuple(plan["triggers"])
            if "review_take_triggers" in decision.handoffs:
                webhook_pulls = self._take_review_triggers(deferred, triggers, plan["drop_triggers"])
            if triggers:
                # The bundle fence may have polled while these triggers were still pending
                # and able to coalesce. Sweep from a new observation after taking them.
                pulls, observation_error = None, None
        if observation_error is not None and not reason:
            raise ReactorError(str(observation_error))
        return reason, triggers, webhook_pulls, pulls, observation_error

    def _take_review_triggers(
        self, pending: list[dict[str, Any]], selected: tuple[str, ...], dropped: list[str]
    ) -> frozenset[int]:
        taken = [t for t in pending if t["id"] in selected]
        # Native ingress names pulls to observe, not cases to retire or retry.
        retries = {item for t in taken if not t["source"].startswith(INGRESS_TRIGGER_PREFIX) for item in t["retry"]}
        for item in sorted(retries):
            self.work.retire(item)
        # Close the selected batch before polling so a request during collection
        # cannot coalesce into a sweep that has already observed the forge.
        self.web_store.consume_watch_triggers(self.job_id, taken, dropped=tuple(dropped))
        return frozenset(
            item for t in taken if t["source"].startswith(INGRESS_TRIGGER_PREFIX) for item in t["retry"]
        )

    def _retire_finished_conversation(self, now: datetime) -> None:
        """Close through the normal conversation path, only after the runner has durably parked."""
        web, job = self.web_store, self.job_id
        parked = web.q.hibernated_conversation_head(job_id=job)
        if (
            not parked
            or web.q.pending_head_reload(job_id=job)
            or not (receipt := web.conversation_finish_request(job, parked.id, parked=True))
        ):
            return
        if conversation_policy(self.conversation["mode"]).owns_worktree:
            # A direct PR publication and finish can happen in the same turn.
            # Once parked the runner cannot publish another PR, so read the forge
            # now, before the transaction checks for unfinished owned work.
            if web.q.conversation_has_open_children(job_id=job) or not isinstance(self.work, Supervising):
                return
            try:
                self.work.observe_conversation_publications()
            except ForgejoError as exc:
                log.warning("deferring finish of %s: cannot verify pull request state: %s", job, exc)
                return

        # A command receipt can land after the last runner delivery pass. Consume
        # dispatcher notices without waking a parked head; directed mail remains a close guard.
        records = self.work.records
        events = records.q.undelivered_dispatch_events(watch_id=job).fetchall()
        if events:
            records.delivered(job, events[-1].seq, now)
        summary = receipt["summary"]
        if web.close_conversation(
            self.conversation["id"],
            idle_sessions=(),
            auto_close_at=now,
            finished_head=parked.id,
            summary=summary,
            has_pending_mail=self._conversation_has_pending_mail,
        ):
            # Cross-job authorities already get the durable terminal notice from the store.
            parent = self.conversation["parent_job_id"]
            if (
                parent
                and (web.conversation_configuration(job) or {}).get("bounded")
                and (web.job(parent) or {}).get("state") == "running"
                and parent not in web.cross_job_authorities()
            ):
                records.event(parent, f"Helper {job} finished: {summary}", now)
                web.submit_watch_trigger(parent, source="helper-completion", reason=f"helper {job} finished")
            commands.wake_dispatcher(self.instance_root)

    def _conversation_has_pending_mail(self, job_id: str) -> bool:
        return self.store.mailbox.has_pending(job_id) or bool(self.store.q.pending_dispatch_wake(watch_id=job_id))

    async def reconcile_conversation_closures(self, now: datetime) -> None:
        """Retry after a fresh PR snapshot, even if an owner was busy when its last PR finished."""
        web = self.web_store
        candidates = web.q.conversation_terminal_pr_candidates(
            repo=self.config.repo_key, worktree_modes=json.dumps(worktree_conversation_modes())
        ).fetchall()
        for candidate in candidates:
            conversation = web.conversation(candidate.id)
            if conversation is None:
                continue
            job_id = conversation["job_id"]
            if not web.conversation_allows_auto_close(job_id, conversation["mode"]):
                continue
            idle = await commands.idle_conversation_sessions(web, job_id, self.instance_root, driver=self.driver)
            if idle is not None and web.close_conversation(
                candidate.id,
                idle_sessions=idle,
                auto_close_at=now,
                has_pending_mail=self._conversation_has_pending_mail,
            ):
                commands.wake_dispatcher(self.instance_root)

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

    async def _due(self, now: datetime, *, freed: bool) -> tuple[str | None, tuple[str, ...], frozenset[int]]:
        triggers = self.web_store.take_watch_triggers(self.config.id)
        if self.config.trigger_bound:
            triggers = [
                trigger
                for trigger in triggers
                if not trigger["source"].startswith("webhook:")
                or trigger["source"].removeprefix("webhook:") in self.config.webhook_events
            ]
        if triggers:
            if any(trigger["source"] == DETACH_CONVERSATION_TRIGGER for trigger in triggers):
                detach = getattr(self.work, "compact_detached_head", None)
                if self.conversation and detach:
                    await detach()
            # A native hook's retry is a PR scope hint, not an operator request to
            # retire the existing review case or to repeat a failed review.
            for item in sorted(
                {
                    item
                    for trigger in triggers
                    if not trigger["source"].startswith(INGRESS_TRIGGER_PREFIX)
                    for item in trigger["retry"]
                }
            ):
                self.work.retire(item)
            source = "trigger:" + ",".join(sorted({trigger["source"] for trigger in triggers}))
            hinted_pulls = frozenset(
                item for trigger in triggers if trigger["source"].startswith(INGRESS_TRIGGER_PREFIX)
                for item in trigger["retry"]
            )
            return source, tuple(trigger["id"] for trigger in triggers), hinted_pulls
        if (
            self.conversation
            and not self.work.running()
            and self.web_store.conversation_wake_pending(self.job_id)
        ):
            return "conversation_wake", (), frozenset()
        if self.web_store.q.pending_head_reload(job_id=self.job_id):
            return "session_reload", (), frozenset()
        last = self.store.last_sweep(self.config.id)
        if last is None:
            return "startup", (), frozenset()
        if self.config.interval_seconds and now - last >= timedelta(seconds=self.config.interval_seconds):
            return "interval", (), frozenset()
        # A slot freed while this job had work waiting: read the forge again before it starts.
        if self.backlog and freed:
            return "slot_freed", (), frozenset()
        return None, (), frozenset()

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
        if isinstance(self.work, Reviewing):
            # A fenced review still occupies instance capacity until its stop is safe.
            cases.extend(
                case
                for sid in sorted(self.stopping)
                if (case := self.store.case(sid))
                and any(row.kind == SLOT for row in self.store.q.held_resources(activation_id=sid))
            )
        return cases

    def admission_fence(self, case: Any) -> str | None:
        """Watch-owned overrides to the durable runner activity used for admission."""
        if isinstance(self.work, Reviewing) and case.activation_id in self.stopping:
            return "starting"  # Conservatively charge compute until the runner stop is confirmed.
        if case.activation_id in self._suspended:
            return "paused"
        return None

    def admission_phase(self, case: Any) -> str:
        # A dispatch case exists before the runner may have published its first event.
        return self.admission_fence(case) or self.web_store.session_activity(
            case.activation_id, "running", include_since=False
        )["phase"]

    async def yield_search(self, case: Any, now: datetime) -> bool:
        state = (self.web_store.job(self.job_id) or {}).get("state")
        if case.kind != SEARCH or state in {PAUSED, STOPPED, ARCHIVED} or self._may_have_suspended:
            return False
        return await self.work.searches.yield_slot(case, now, "eligible work needs the capacity")

    def occupied_slots(self) -> set[int]:
        # An idle or suspended runner does not use compute, but still owns its checkout.
        live = {case.slot for case in self.work.running() if case.slot >= 0}
        leased = {int(row.resource) for row in self.store.q.held_watch_slots(watch_id=self.job_id).fetchall()}
        return live | leased

    def free_slots(self) -> list[int]:
        return sorted(set(range(self.config.slots)) - self.occupied_slots())

    def resource_usage(self) -> dict[str, Any]:
        allocation = self.config.allocation
        return {
            "slots": self.config.slots,
            "slots_used": len(self.occupied_slots()),
            "allocation": {
                "tokens": allocation.tokens,
                "limits": dict(allocation.limits),
                "used": dict(self.store.assignment_occupancy(self.job_id).by_bucket),
            }
            if allocation
            else None,
        }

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
        # The prefix is a timestamp (or a staging label); explicit Pi IDs may contain underscores.
        return saved[-1].stem.partition("_")[2] if saved else None

    def _runner_events(self, activation_id: str) -> Iterator[dict[str, Any]]:
        # Read directly even if the web process has not yet tailed the old runner.
        path = runner_journal_path(self.instance_root / "activations" / activation_id)
        try:
            with path.open("rb") as stream:
                for line in stream:
                    if not line.endswith(b"\n"):
                        break
                    yield json.loads(line)
        except FileNotFoundError:
            pass

    def initial_prompt_accounted_for(self, activation_id: str) -> bool:
        """Whether to suppress the launch prompt: it was delivered or this runner resumed idle."""
        initial = f"initial:{activation_id}"
        pending = False
        for event in self._runner_events(activation_id):
            kind = event.get("type")
            if kind == "runner_ready" and event.get("start_idle") is True:
                return True
            if kind in _RUNNER_INPUT_EVENTS:
                pending = event.get("command_id") == initial
            if kind == "command_result" and event.get("command_id") == initial:
                if event.get("status") == "accepted":
                    return True
                pending = False
            if kind == "agent_start" and pending:
                return True  # Pi started before the runner could journal its RPC result.
        return False

    def runner_may_have_taken_input(self, activation_id: str) -> bool:
        # Prompt events are durable before the RPC to Pi. An absent result does not prove
        # the command had no effect. Startup readiness by itself, though, is not input.
        turn_events = _RUNNER_INPUT_EVENTS | {"agent_start"}
        return any(event.get("type") in turn_events for event in self._runner_events(activation_id))

    def _launch_readable_paths(self, role: str, worktree: Path) -> tuple[Path, ...]:
        if role == SEARCH:
            return ()
        readable = self.config.readable_paths
        if not profile_for(role).allows("readable_mounts") or not self.config.repo:
            return readable
        project = self.web_store.project(self.config.repo)
        if (
            not project
            or project.get("error")
            or not project.get("path")
            or project.get("forge") != self.config.forgejo_url.rstrip("/")
        ):
            return readable
        if scratch := project_scratch_path(Path(project["path"])):
            # Web state may live outside the dispatcher instance and has its own artifact root.
            instance = self.instance_root.resolve()
            managed = (
                worktree.resolve(),
                *((instance / name).resolve() for name in ("activations", "watch", "ledgers", "artifacts")),
                self.web_store.state_path,
                self.web_store.artifact_root.resolve(),
            )
            overlap = next(
                (root for root in managed if scratch.is_relative_to(root) or root.is_relative_to(scratch)), None
            )
            if instance.is_relative_to(scratch):
                overlap = instance
            if overlap is None:
                return tuple(dict.fromkeys((*readable, scratch)))
            log.warning(
                "Project scratch mount skipped for %s: %s overlaps private Firestorm path %s. "
                "Keep the instance, web database, and artifact storage outside the registered project's .tmp "
                "to enable scratch access.",
                self.job_id,
                scratch,
                overlap,
            )
        return readable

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
        fork_from_session: SessionFork | None = None,
        phase_handoff: PhaseHandoff | None = None,
        phase1_prompt_prefix: str = "",
        canonical_workspace: bool = False,
        start_idle: bool = False,
        role: str | None = None,
        unsandboxed: bool = False,
        actor_override: dict[str, Any] | None = None,
        actor_binding: str | None = None,
        model_override: dict[str, str] | None = None,
        compact_at_tokens: int | None = None,
        attachments: list[dict[str, Any]] | None = None,
        prompt_override: str | None = None,
        unforked_prompt_override: str | None = None,
        system_prompt: str | None = None,
        review_report_contract: str | None = None,
        prompt_prefix: str = "",
        test_policy: str | None = None,
        test_base: str | None = None,
        test_target: str | None = None,
        skill_paths: tuple[Path, ...] | None = None,
        ship_when_green: bool | None = None,
        checks_json: str | None = None,
        guard_json: str | None = None,
        hold_pull: int | None = None,
        visible_hold: PullRequest | None = None,
        root_id: str | None = None,
        causes: tuple[str, ...] = (),
    ) -> str | None:
        """Start one activation of one of the source's roles, its first by default. Returns why it
        did not start, if it did not. `resume` is the activation whose Pi session this one
        continues, and that session's id. A `fork_from_session` instead copies a prefix to a new ID and
        private file. `start_idle` opens the session without a new turn. A plan with a\n        `phase1_prompt_prefix` restores the unprefixed launch prompt after the handoff."""
        bound = self.bound
        config = self.config
        coordination = _CoordinationContext(config, detached=bool(self.conversation))
        role = role or config.role
        profile = profile_for(role)
        if phase1_prompt_prefix and (
            phase_handoff is None or phase_handoff.mode != "plan" or phase_handoff.rewrite_opening_user is not None
        ):
            raise ValueError("a phase-one prompt prefix requires a plan handoff without an explicit opening rewrite")
        if phase_handoff is not None:
            phase_handoff.validate_launch(
                continuing=resume is not None or fork_from_session is not None,
                start_idle=start_idle,
                canonical_workspace=canonical_workspace,
                unsandboxed=unsandboxed,
                filesystem=profile.filesystem,
            )
        # A different actor bundle can run with the same session permissions and lifecycle.
        if actor_binding is not None and actor_override is not None:
            raise ValueError("choose a bound actor or an actor override, not both")
        actor_key = role if actor_binding is None else actor_binding
        # Persisted forks must not inspect or inherit the project scratch/readable mounts.
        local_only = bool(self.web_store.fork_metadata(config.id))
        text_only = config.text_only
        readable_paths = () if local_only or text_only or canonical_workspace else self._launch_readable_paths(role, worktree)
        prepared_pi_id = None
        if unforked_prompt_override is not None:
            if fork_from_session is None or resume is not None or start_idle or not canonical_workspace:
                raise ValueError("an unforked prompt fallback requires a new canonical workspace fork")
            # Resolve optional inheritance before recording a case or giving a runner a
            # prompt. Refusing a transcript must not create a failed attempt or leave
            # a second actor competing for the lens's slot.
            try:
                prepared_pi_id = prepare_pi_fork(
                    self.instance_root / "activations" / activation_id, fork_from_session, worktree, canonical_workspace,
                )
            except (OSError, ValueError, RecursionError) as exc:
                log.warning("could not fork Pi session for %s; launching without a fork: %s", activation_id, exc)
                prompt_override = unforked_prompt_override
            fork_from_session = None
        if "readable" in context:
            context = {**context, "readable": [str(path) for path in readable_paths]}
        prompt = ""
        if not start_idle:
            prompt = prompt_prefix + (
                prompt_override if prompt_override is not None else bound.render_prompt(actor_key, context)
            )
        if phase_handoff is not None and phase1_prompt_prefix:
            phase_handoff = replace(phase_handoff, rewrite_opening_user=prompt)
            prompt = phase1_prompt_prefix + prompt
        actor = actor_override if actor_override is not None else bound.actors[actor_key]
        if profile.default_elapsed_seconds is not None and "max_elapsed_seconds" not in actor["budget"]:
            actor = {**actor, "budget": {**actor["budget"], "max_elapsed_seconds": profile.default_elapsed_seconds}}
        if model_override is not None:
            same_model = all(actor[key] == model_override[key] for key in ("provider", "model"))
            actor = {**actor, **model_override, "parameters": actor["parameters"] if same_model else {}}
        if coordination.detached and "max_elapsed_seconds" in actor["budget"]:
            actor = {
                **actor,
                "budget": {key: limit for key, limit in actor["budget"].items() if key != "max_elapsed_seconds"},
            }
        if skill_paths is None and profile.allows("explicit_skills"):
            skill_paths = bound.skills.get(actor_key)
        # Recorded before launch, with exactly what it is launched with: a crash from here
        # on leaves a case the next tick collects.
        # Launches without a saved profile run on overrides and record revision zero.
        packet_actor = {"manifest_id": bound.manifest_id, **actor} if bound.manifest_id else actor
        record(
            graph_revision=bound.graph_revision,
            actor_profile_revision=bound.actor_profile_revisions.get(actor_key, 0),
            actor=packet_actor,
            prompt=prompt,
        )
        agent = agent_id(self.config.id, self.config.kind, role, task_ref, activation_id)
        self.audit.bind(agent, role, activation_id, now)
        # Mutable actor options must not restore a fork's ambient remote authority.
        if local_only or text_only or not profile.allows("actor_environment"):
            forge = None
        failure_state = ADMISSION_FAILED if visible_hold is not None else "failed"
        try:
            self.web_store.register_activation(
                activation_id=activation_id,
                job_id=self.config.id,
                role=role,
                task_ref=task_ref,
                tasking=tasking[:200],
                root_id=root_id,
                causes=causes,
                now=now,
            )
            secrets = (
                {}
                if local_only or text_only or not profile.allows("actor_environment")
                else self._runner_secrets("mender")
                if profile.allows("implementation_secrets")
                else self._runner_secrets(role)
                if actor_override is None
                else {}
            )
            for variable, marker in (
                {} if local_only or text_only or not profile.allows("actor_environment") else actor.get("secret_env", {})
            ).items():
                reference = credential_reference(marker)
                privileged = {"OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_TOKEN", "OP_CONNECT_HOST"}
                if variable in privileged or reference.removeprefix("env:") in privileged:
                    raise ValueError("actor environment cannot carry password manager credentials")
                value = resolve_credential(reference, self.environ)
                if "\0" in value:
                    raise ValueError(f"actor environment variable {variable} contains a null byte")
                secrets[variable] = value
            credential = self._credential_file(activation_id, forge, secrets) if forge or secrets else None
            ledger_home = (
                self.ledger_home()
                if not text_only
                and profile.allows("ledger")
                and (not coordination.detached or profile.allows("conversation_ledger"))
                else None
            )
            self.audit.record(activation_id, WORKSPACE, str(worktree), "acquire", now)
            slot = next((case.slot for case in self.work.running() if case.activation_id == activation_id), None)
            if slot is not None and slot >= 0:  # A head holds none: its case marks that with -1.
                self.audit.record(activation_id, SLOT, str(slot), "acquire", now)
            if hold_pull is not None:
                self.audit.record(
                    activation_id, PULL_HOLD, pull_resource(self.config.repo_key, hold_pull), "acquire", now
                )
            if visible_hold is not None:
                if forge is None or hold_pull != visible_hold.number:
                    raise ValueError("a visible hold needs an authorized mender with a local pull hold")
                repo_key = self.config.repo_key
                if self.store.pull_held(repo_key, hold_pull, except_activation=activation_id):
                    raise ForgejoError("pull request held by another activation")
                VisiblePullHold.acquire(
                    self.work.forgejo,
                    visible_hold,
                    self.config.policy.hold_label,
                    self.config.login,
                    lambda detail: self.audit.record(
                        activation_id, VISIBLE_PULL_HOLD, pull_resource(repo_key, hold_pull), "acquire", now, detail
                    ),
                )
            use_ship = ship_when_green
            if use_ship is None:
                use_ship = profile.allows("worker_checks") and coordination.defaults_to_worker_checks(task_ref)
            ci_diagnostics = not text_only and profile.allows("ci_diagnostics") and RunnerDiagnostics.configured_for(
                self.environ, self.config.forgejo_url, self.config.repo
            )
            resources = (
                head_pi_resources(self.instance_root, config.repo_key)
                if not text_only and task_ref == f"goal:{config.id}" and goal_session_routing(role).receiver
                else None
            )
            activation = PLUGINS.effects["spawn_actor"].run(
                HostAccess(
                    frozenset({"launch_session"}),
                    lambda kind: any(
                        row.kind == kind and row.resource == str(worktree)
                        for row in self.store.q.held_resources(activation_id=activation_id).fetchall()
                    ),
                    profile.filesystem,
                ),
                self.manager,
                campaign_id=self.config.id,
                activation_id=activation_id,
                cwd=worktree,
                pi=self.pi,
                role=role,
                task_ref=task_ref,
                **({"unsandboxed": True} if unsandboxed else {}),
                model_config={
                    key: actor[key]
                    for key in ("template", "provider", "model", "thinking", "parameters", "budget", "tool_timeouts")
                    if key in actor
                },
                agent_id=agent,
                bazel_cache_dir=self.instance_root / "watch" / self.config.id / "bazel-cache",
                readable_paths=readable_paths,
                forge_file=credential,
                ci_diagnostics=ci_diagnostics,
                **({"local_only": True} if local_only else {}),
                **({"text_only": True} if text_only else {}),
                **({"ledger_home": ledger_home} if ledger_home else {}),
                **(
                    {"actions_manifest": bound.actions_manifest}
                    if not text_only and profile.allows("action_manifest") and bound.actions_manifest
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
                **({"head_resources": resources} if resources is not None else {}),
                **({"system_prompt": system_prompt} if system_prompt is not None else {}),
                **({"review_report_contract": review_report_contract} if review_report_contract is not None else {}),
                **({"worker_session_root": resume[0], "worker_pi_session_id": resume[1]} if resume else {}),
                **({"prepared_fork_id": prepared_pi_id} if prepared_pi_id is not None else {}),
                **({"fork_from_session": fork_from_session} if fork_from_session is not None else {}),
                **({"phase_handoff": phase_handoff} if phase_handoff is not None else {}),
                **({"canonical_workspace": True} if canonical_workspace else {}),
                **({"start_idle": True} if start_idle else {}),
                **({"compact_at_tokens": compact_at_tokens} if compact_at_tokens is not None else {}),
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
            client = self.driver(activation.driver_socket)
            failure_marker = activation.driver_socket.with_name("failure.json")
            deadline = asyncio.get_running_loop().time() + self.runner_ready_timeout
            while True:
                try:
                    await client.summary()
                    break
                except OSError:
                    if error := self._startup_failure(failure_marker, activation_id):
                        raise RuntimeError(error) from None
                    if asyncio.get_running_loop().time() >= deadline:
                        raise TimeoutError("runner did not become ready") from None
                    await asyncio.sleep(0.2)
            started = start_idle
            if not start_idle:
                # Once we send the prompt, a lost reply no longer proves the turn did not start.
                failure_state = "failed"
                initial = await client.start_activation(
                    activation_id=activation_id,
                    role=role,
                    task_ref=task_ref,
                    task_revision=None,
                    message=prompt,
                    **({"attachments": attachments} if attachments else {}),
                )
                if initial["status"] == "rejected":
                    raise RuntimeError("runner rejected the initial prompt")
                started = initial["status"] in {"accepted", "uncertain"}
            if self.conversation and started:
                self.web_store.resume_conversation_delivery(self.job_id, activation_id)
        except Exception as exc:
            detail = f"launch failed: {exc}"
            try:
                await self.close(activation_id, failure_state, now, detail=detail)
            except (sqlite3.Error, OSError, RuntimeError) as cleanup_error:
                # Keep the workspace lease until the case can be finished, but stop its process now.
                await self.stop(activation_id)
                log.warning("could not finish failed launch %s: %s", activation_id, cleanup_error)
            return detail[:300]
        return None

    @staticmethod
    def _startup_failure(marker: Path, activation_id: str) -> str | None:
        try:
            failure = json.loads(marker.read_text())
        except (OSError, ValueError):
            return None
        if not isinstance(failure, dict) or failure.get("activation_id") != activation_id:
            return None
        detail = failure.get("startup_error")
        if isinstance(detail, str) and detail:
            return f"runner failed during startup: {detail}"
        code = failure.get("pi_returncode")
        if type(code) is int:
            return f"runner failed during startup: Pi exited with code {code}"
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
        config = self.config
        coordination = _CoordinationContext(config, detached=bool(self.conversation))
        home = self.instance_root / "ledgers" / config.id
        home.mkdir(parents=True, exist_ok=True, mode=0o700)
        if coordination.seeds_missing_plan or (home / "plan.jsonl").is_file():
            ensure_plan_default(home)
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

    def _review_fault(self, now: datetime, result: dict[str, Any], exc: ValueError) -> None:
        result["fault"] = str(exc)[:300]
        self.store.record_error(self.job_id, result["fault"], now)

    def _review_decision(
        self,
        now: datetime,
        reactor: ReviewReactor,
        phase: str,
        facts: dict[str, Any],
        *,
        allowed: list[str] | None = None,
        activation_id: str | None = None,
    ) -> ReactorDecision:
        decision = reactor.evaluate(phase, facts, allowed)
        activation_id = activation_id or facts.get("activation_id")
        if activation_id:
            entity = f"activation:{activation_id}"
        elif run_id := facts.get("workflow_run_id"):
            entity = f"workflow:{run_id}"
        else:
            entity = "watch"
        target = self.bound.target or {}
        self.store.record_decision(
            self.job_id,
            entity,
            reactor.policy["manifest_id"],
            reactor.trace(facts, allowed, decision),
            now,
            phase=phase,
            decision_slot=REACTOR,
            invoked_from=target.get("invoked_from"),
            target_scope=target_scope(target),
        )
        return decision

    def _review_choice(
        self,
        now: datetime,
        result: dict[str, Any],
        reactor: ReviewReactor,
        phase: str,
        facts: dict[str, Any],
        allowed: list[str],
        *,
        activation_id: str | None = None,
    ) -> str | None:
        try:
            decision = self._review_decision(now, reactor, phase, facts, allowed=allowed, activation_id=activation_id)
            return decision.outcome["action"]
        except ReactorError as exc:
            self._review_fault(now, result, exc)
            return None

    async def _collect_reviews(self, now: datetime, reactor: ReviewReactor | None, result: dict[str, Any]) -> None:
        finished = result["collected"]
        for case in self.work.running():
            sid = case.activation_id
            inactive = self.work.workflows.inactive_reason(sid)
            answer = self.work.result(sid)
            expired = self.work.workflows.expired(sid, now, received_at=answer.get("created_at") if answer else None)
            if inactive:
                allowed = ["retire"]
            else:
                allowed = ["expire"] if expired else ["inspect_runner", "wait"]
                if answer:
                    allowed.append("deliver")
            action = (
                self._review_choice(
                    now,
                    result,
                    reactor,
                    "collect",
                    {
                        "inactive": inactive,
                        "reported": bool(answer),
                        "expired": expired,
                    },
                    allowed,
                    activation_id=sid,
                )
                if reactor is not None
                else None
            )
            if action == "retire":
                finished.append(await self.work.retire_inactive(case, now, inactive))
            elif action == "deliver":
                finished.append(await self.work.deliver(case, answer, now))
            elif action == "expire":
                finished.append(await self.work.expire(case, now))
            else:
                runner_policy = reactor if action == "inspect_runner" else None
                if outcome := await self._inspect_review_runner(case, now, runner_policy, result, reported=bool(answer)):
                    finished.append(outcome)

    async def _inspect_review_runner(
        self,
        case: Any,
        now: datetime,
        reactor: ReviewReactor | None,
        result: dict[str, Any],
        *,
        reported: bool,
    ) -> dict | None:
        sid = case.activation_id
        socket = self.instance_root / "driver" / sid / "driver.sock"
        past_grace = now - datetime.fromisoformat(case.started_at) > STARTUP_GRACE
        try:
            summary = await asyncio.wait_for(self.driver(socket).summary(), timeout=5)
        except (OSError, RuntimeError, TimeoutError):
            if reactor is None or reported or self.work.result(sid):
                return None
            action = self._review_choice(
                now,
                result,
                reactor,
                "runner",
                {"present": False, "past_startup_grace": past_grace},
                ["wait", "abandon_missing"] if past_grace else ["wait"],
                activation_id=sid,
            )
            if action == "abandon_missing":
                return await self.work.abandoned(case, now, f"runner is gone without {self.work.owed}")
            return None
        self.audit.alias(sid, summary.get("agent_name"), now)
        budget_reached = summary["budget"]["state"] != "within"
        if reported or self.work.result(sid):  # A report may have arrived during the driver read.
            if budget_reached:
                # Stop the runner, not the review. Keep the report pending for a later
                # delivery decision and retain its lease until the case closes normally.
                await self.stop(sid)
            return None
        if self.work.workflows.is_prewalk(sid):
            if budget_reached:
                return await self.work.expire(case, now)
            if not _never_started(summary) and summary.get("agent_phase") == "settled" and not (
                summary.get("is_streaming") or summary.get("pending_messages")
            ):
                return await self.work.settle_prewalk(case, summary, now)
            # Before settling, retain normal runner recovery for an undelivered start.
        if not budget_reached and settled_model_failure(summary):
            return await self.work.abandoned(case, now, f"model turn failed without submitting {self.work.owed}")
        action = None
        if reactor is not None:
            sequence, queued = self._continuations(sid, summary)
            already_queued = f"continue:{sid}:{sequence}" in queued
            max_nudges = self.config.max_nudges
            never_started = _never_started(summary)
            allowed = ["abandon_budget"] if budget_reached else ["wait"]
            if not budget_reached and never_started and past_grace:
                allowed.append("restart")
            if not budget_reached and sequence and not already_queued:
                allowed.append("abandon_settled")
                if len(queued) < max_nudges:
                    allowed.append("continue")
            action = self._review_choice(
                now,
                result,
                reactor,
                "runner",
                {
                    "present": True,
                    "past_startup_grace": past_grace,
                    "never_started": never_started,
                    "budget_reached": budget_reached,
                    "settled_sequence": sequence,
                    "continuation_queued": already_queued,
                    "continuations": len(queued),
                    "max_nudges": max_nudges,
                },
                allowed,
                activation_id=sid,
            )
        # Waiting and invalid decisions are not leases on an exhausted runner.
        if budget_reached:
            return await self.work.abandoned(case, now, f"activation budget reached without {self.work.owed}")
        if action == "restart":
            await self._restart_activation(sid, summary, socket)
        elif action == "abandon_settled":
            return await self.work.abandoned(
                case, now, f"settled {len(queued) + 1} times without submitting {self.work.owed}"
            )
        elif action == "continue":
            self.web_store.queue_continuation(sid, sequence)
        return None

    def _continuations(self, sid: str, summary: dict[str, Any]) -> tuple[int | None, list[str]]:
        if summary["agent_phase"] == "settled" and not summary["is_streaming"]:
            sequence = self.web_store.undriven_settled_sequence(sid, summary["last_sequence"])
            if sequence:
                return sequence, self.web_store.continuation_commands(sid)
        return None, []

    async def _collect(self, now: datetime) -> list[dict[str, Any]]:
        finished = []
        owed = self.work.owed  # what the agent was to hand back: "a verdict", "an outcome"
        running = self.work.running()
        live = {case.activation_id for case in running}
        self._idle_heads = {sid: held for sid, held in self._idle_heads.items() if sid in live}
        self._parking_missing_since = {sid: at for sid, at in self._parking_missing_since.items() if sid in live}
        for case in running:
            sid = case.activation_id
            is_head = self.keeps_alive(case)
            detached_head = bool(self.conversation and is_head)
            session = self.web_store.console_session(sid) if is_head else None
            # Promotion can remove the conversation while its head is still parking.
            parking = bool(session and session["status"] in {"hibernating", "hibernated"})
            if parking and self._finish_hibernation(sid, now):
                finished.append({"activation_id": sid, "state": "hibernated"})
                continue
            answer = self.work.result(sid)
            if answer:
                finished.append(await self.work.deliver(case, answer, now))
                continue
            socket = self.instance_root / "driver" / case.activation_id / "driver.sock"
            try:
                summary = await asyncio.wait_for(self.driver(socket).summary(), timeout=5)
            except (OSError, RuntimeError, TimeoutError):
                summary = None
            # A worker can commit its result while the driver read is in flight.
            # Collect that result before acting on a failed settlement or missing runner.
            if answer := self.work.result(sid):
                finished.append(await self.work.deliver(case, answer, now))
                continue
            # Like a finish handback, /reload can arrive during the summary RPC
            # and takes precedence over automatic auth recovery.
            reload = self.web_store.q.session_reload(session_id=sid) if session else None
            if reload and (reload.successor_id or (reload.error and not reload.checkpoint)):
                reload = None
            if summary is None:
                if reload and not parking:
                    self.web_store.reject_session_reload(sid, "The runner is no longer available")
                self._idle_heads.pop(sid, None)
                # The stop protocol closes listeners before it writes the exit receipt.
                absent_since = (
                    self._parking_missing_since.setdefault(sid, now)
                    if parking
                    else datetime.fromisoformat(case.started_at)
                )
                if now - absent_since > STARTUP_GRACE:
                    if reload and reload.checkpoint:
                        # Loss of the socket does not prove the writer has exited. Never enter
                        # ordinary lost-head recovery, which can reclaim this checkout.
                        with self.web_store.db:
                            self.web_store.q.note_session_reload_wait(
                                session_id=sid, error="Waiting for the retiring runner's exit receipt",
                            )
                    else:
                        finished.append(await self.work.abandoned(case, now, f"runner is gone without {owed}"))
                continue
            self._parking_missing_since.pop(sid, None)
            if parking:
                if summary.get("phase") == "stopping":
                    continue
                # A restart before the runner accepted the request, or a stop refused by its fence.
                if reload and reload.checkpoint:
                    self.web_store.reject_session_reload(sid, "The runner did not accept the reload stop", unpark=True)
                    continue
                self.web_store.set_session_status(sid, "running")
                self._idle_heads.pop(sid, None)
            if reload:
                await self._reload_head(case, reload, summary, socket)
                continue
            if detached_head and summary.get("initial_status") == "rejected":
                finished.append(await self.close(sid, "failed", now, detail="runner rejected the initial prompt"))
                continue
            if is_head and summary.get("start_idle") and summary.get("initial_status") == "accepted":
                # Recover a launch whose driver was restarted after Pi became ready but before
                # it linked the handoff. A normal wake has no pending reload checkpoint.
                handoff = self.web_store.q.pending_head_reload(job_id=self.job_id)
                if (
                    handoff
                    and self.work.session_root_of(sid)
                    == (self.work.session_root_of(handoff.session_id) or handoff.session_id)
                    and summary.get("pi_session_id") == json.loads(handoff.settings)["pi_id"]
                ):
                    with self.web_store.db:
                        self.web_store.q.complete_session_reload(session_id=handoff.session_id, successor_id=sid)
            self.audit.alias(sid, summary.get("agent_name"), now)
            failed_turn = settled_model_failure(summary)
            if failed_turn and not is_head and summary["budget"]["state"] == "within":
                # The worker can be torn down through its normal failure path;
                # a resident head remains available for a new owner/lead turn.
                finished.append(await self.work.abandoned(case, now, f"model turn failed without submitting {owed}"))
                continue
            if (
                not failed_turn
                and summary.get("role") == HEAD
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
                if await self._restart_activation(sid, summary, socket) == "rejected" and detached_head:
                    finished.append(await self.close(sid, "failed", now, detail="runner rejected the initial prompt"))
                continue
            if summary["budget"]["state"] != "within":
                finished.append(await self.work.abandoned(case, now, f"activation budget reached without {owed}"))
            elif is_head:
                if failed_turn:
                    await self._retry_head_auth(sid, summary, socket, detached=detached_head)
                if detached_head and session and not _never_started(summary):
                    initial_status = summary.get("initial_status", "accepted")
                    if initial_status in {"accepted", "uncertain"}:
                        self.web_store.resume_conversation_delivery(self.job_id, sid)
                    if initial_status == "accepted":
                        await self._hibernate_if_idle(case, summary, socket, now)
                continue  # No ordinary continuation nudges for heads.
            else:
                sequence, queued = self._continuations(sid, summary)
                if not sequence:
                    continue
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

    async def _retry_head_auth(self, sid: str, summary: dict[str, Any], socket: Path, *, detached: bool) -> None:
        # Missing metadata means an older runner or no provable provider rotation.
        fingerprint = summary.get("auth_retry_fingerprint")
        sequence = summary.get("settled_sequence")
        if (
            not fingerprint
            or summary.get("model_error_auth") is not True
            or summary.get("phase") != "running"
            or summary.get("execution_suspended")
            or type(sequence) is not int
            or (self.web_store.job(self.job_id) or {}).get("state") != "running"
        ):
            return
        session = self.web_store.console_session(sid)
        if not session or session["status"] != "running":
            return
        if detached and self.web_store.conversation_finish_request(self.job_id, sid, parked=False):
            return  # An eligible finish handback takes precedence over recovery.
        try:
            await asyncio.wait_for(self.driver(socket).retry_model_auth(sequence, fingerprint), timeout=5)
        except (OSError, RuntimeError, TimeoutError):
            pass  # If the response was lost, the runner's journal still fences this command.

    def refresh_conversation_branch(self, branch: str) -> None:
        config = self.config
        self.store.refresh_conversation_branch(
            self.web_store, config.repo_key, config.repo, self.job_id, branch, config.trusted_ref,
        )

    async def _reload_head(self, case: Any, request: Any, summary: dict[str, Any], socket: Path) -> None:
        """Park without initiating compaction; only the dispatcher may hand off the head."""
        sid = case.activation_id
        try:
            if reload_idle_sequence(summary) != request.settled_sequence:
                raise ValueError("Another turn took place; run /reload again when idle")
            if self.web_store.conversation_finish_request(self.job_id, sid, parked=False):
                raise ValueError("The conversation is already finishing")
            settings = json.loads(request.settings)
            root = self.work.session_root_of(sid) or sid
            pi_id = settings["pi_id"]
            if summary.get("pi_session_id") != pi_id:
                raise ValueError("Pi is no longer on the saved session selected for /reload")
            transcript = worker_pi_transcript(self.instance_root / "activations" / root / "pi-session", pi_id)
            checkpoint = json.dumps(self.work.reload_checkout(transcript, pi_id))
        except (OSError, ValueError, RuntimeError, TimeoutError) as exc:
            self.web_store.reject_session_reload(sid, str(exc) or "Could not verify the live reload checkpoint")
            return
        if not self.web_store.begin_hibernation(
            self.job_id,
            sid,
            reload_request=request.request_id,
            checkpoint=checkpoint,
        ):
            self.web_store.reject_session_reload(sid, "The session is no longer idle or could not be parked")
            return
        try:
            # Plain settled stop on older residents (which ignore the new guard). Neither
            # version will abort a turn or start compaction. Keep the fence on lost ACKs.
            with (self.instance_root / "release.lock").open("a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
                except BlockingIOError:
                    self.web_store.reject_session_reload(
                        sid, "A Firestorm deploy is in progress; retry /reload", unpark=True
                    )
                    return
                result = await asyncio.wait_for(
                    self.driver(socket).stop_after_settled(sid, reload_at=summary.get("settled_sequence")),
                    timeout=5,
                )
            if result["status"] != "accepted":
                self.web_store.reject_session_reload(sid, "Wait for Pi to finish compacting", unpark=True)
        except RuntimeError as exc:
            self.web_store.reject_session_reload(sid, str(exc), unpark=True)
        except (OSError, TimeoutError):
            pass  # Let the exit receipt or the next live summary resolve the uncertainty.

    def reload_settings(self, sid: str, settings: dict[str, Any]) -> tuple[dict[str, Any], int | None]:
        """Pick up settings applied after the snapshot but before the settled stop."""
        model, compact = settings["model"], settings["compact_at_tokens"]
        for event in self._runner_events(sid):
            if event["sequence"] <= settings["sequence"]:
                continue
            if event["type"] == "chat_model_changed":
                model = event["chat_model"]
            elif event["type"] == "chat_settings_changed":
                compact = event["compact_at_tokens"]
        return model, compact

    async def _hibernate_if_idle(self, case: Any, summary: dict[str, Any], socket: Path, now: datetime) -> None:
        sid = case.activation_id
        legacy = "settled_sequence" not in summary
        sequence = summary.get("last_sequence" if legacy else "settled_sequence")
        settled = summary.get("agent_phase") == "settled" or (
            summary.get("start_idle") and summary.get("agent_phase") == "idle"
        )
        if (
            summary.get("phase") != "running"
            or not settled
            or summary.get("is_streaming")
            or summary.get("execution_suspended")
            or type(sequence) is not int
            or sequence <= 0
        ):
            self._idle_heads.pop(sid, None)
            return
        failed_turn = settled_model_failure(summary)
        if failed_turn:
            self._idle_heads.pop(sid, None)
            # Only an already accepted, still-current finish handback may park
            # a failed head. The delivery fence rechecks it after journal replay.
            if not self.web_store.conversation_finish_request(self.job_id, sid, parked=False):
                return
        else:
            observed, since = self._idle_heads.get(sid, (None, now))
            if observed != sequence:
                since = now
                self._idle_heads[sid] = (sequence, since)
            if (
                (now - since).total_seconds() < self.idle_hibernate_seconds
                and not self.web_store.conversation_finish_request(self.job_id, sid, parked=False)
            ):
                return
        try:
            checkout = self.work.hibernation_checkout()
            if not self.saved_session(self.work.session_root_of(sid) or sid):
                raise CheckoutError("saved Pi session is unavailable")
        except CheckoutError as exc:
            self.web_store.record_hibernation(sid, reason=str(exc))
            return  # Leave the runner resident if a replacement could not resume it.
        # Persist before the delivery fence and settled stop. A refused park does not use
        # this checkpoint: only a head with a hibernation exit receipt can resume from it.
        self.web_store.record_hibernation(sid, checkout=checkout.checkpoint() if checkout else None)
        if not self.web_store.begin_hibernation(
            self.job_id, sid, finish_sequence=sequence if failed_turn else None,
        ):
            return
        try:
            # A guarded hibernation can ask the runner to compact before stopping.
            # Already-resident legacy runners only support the ordinary settled stop.
            guard = {} if legacy else {"hibernate_at": sequence}
            if failed_turn and not legacy:
                guard["finish_handback"] = True
            stopped = await asyncio.wait_for(self.driver(socket).stop_after_settled(sid, **guard), timeout=5)
            if stopped["status"] != "accepted":
                # The runner may first compact. It still owns the session and can take input.
                self.web_store.set_session_status(sid, "running")
        except RuntimeError:
            self.web_store.set_session_status(sid, "running")
            self._idle_heads.pop(sid, None)
        except (OSError, TimeoutError):
            pass  # A lost response is not a refusal; check for the exit receipt on the next tick.

    def _finish_hibernation(self, sid: str, now: datetime) -> bool:
        root = self.instance_root / "activations"
        try:
            receipt = json.loads((driver_directory(root, sid) / "exit.json").read_text())
        except (OSError, ValueError):
            return False
        if not isinstance(receipt, dict) or (
            receipt.get("activation_id") != sid
            or receipt.get("stop_command_id") not in {f"hibernate:{sid}", f"stop:{sid}"}
        ):
            return False
        reload = self.web_store.q.session_reload(session_id=sid)
        reloading = bool(reload and reload.checkpoint)
        if not reloading and self.conversation and conversation_policy(self.conversation["mode"]).owns_worktree:
            parked = self.web_store.q.conversation_hibernation(session_id=sid)
            if parked and parked.checkout:
                try:
                    checkout = self.work.hibernation_checkout()
                except CheckoutError:
                    checkout = None
                if checkout and checkout.checkpoint() == parked.checkout:
                    self.refresh_conversation_branch(checkout.branch)
        # The exit receipt fences delivery. A cancelled notice can now reconcile
        # against the stopped runner's journal without racing another attempt.
        self.web_store.recover_retired_agent_wakes(sid, runner_journal_path(root / sid))
        self.web_store.set_session_status(sid, "hibernated", ended_at=now.isoformat())
        (root / sid / "forge.json").unlink(missing_ok=True)
        detail = "parked for /reload" if reloading else "hibernated after idle timeout"
        self.audit.release_all(sid, now, detail=detail)
        self.work.finish(sid, "hibernated", now=now, detail=detail)
        return True

    async def _restart_activation(self, activation_id: str, summary: dict[str, Any], socket: Path) -> str | None:
        packet = self.store.q.packet(activation_id=activation_id)
        if packet is None:
            log.warning("runner %s never started its activation and has no recorded prompt", activation_id)
            return None
        log.warning("runner %s never started its activation; handing it its task again", activation_id)
        # The same command id the launch used: a runner that did receive it answers that it already has.
        result = await self.driver(socket).start_activation(
            activation_id=activation_id,
            role=summary["role"],
            task_ref=summary["task_ref"],
            task_revision=None,
            message=packet.prompt,
        )
        return result["status"]

    async def _set_running_suspension(self, operation: str) -> list[str]:
        pending = []
        apply = getattr(self.manager, operation, None)
        running = self.work.running()
        self._suspended.intersection_update(case.activation_id for case in running)
        for case in running:
            try:
                if apply and await asyncio.to_thread(apply, case.activation_id):
                    if operation == "pause_activation":
                        self._suspended.add(case.activation_id)
                    else:
                        self._suspended.discard(case.activation_id)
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
        cancelled = (
            (self.web_store.job(self.job_id) or {}).get("state") == STOPPED
            or self.web_store.conversation_closed(self.job_id)
        )
        # Once finish is recorded, reopening the job cannot make this runner live
        # again. The same retirement is reconstructed in `stopping` on restart.
        # Review retirement is durable, even when the startup reaper runs before config binding.
        case = self.store.case(activation_id)
        abort_review = bool(
            case
            and case.watch_id == self.job_id
            and (
                case.state in {"stale", "expired"}
                or (case.state == "held" and case.detail == CIRCUIT_PAUSE_DETAIL)
                or self.superseded_review_child(activation_id)
            )
        )
        force_if_unreachable = (
            abort_review or cancelled or activation_id in self.stopping or activation_id in self._finished_sessions
        )
        resume = getattr(self.manager, "resume_activation", None)
        if resume:
            try:
                if not await asyncio.to_thread(resume, activation_id):
                    return await self._stop_orphaned(activation_id) if force_if_unreachable else False
            except (OSError, RuntimeError, ValueError) as exc:
                log.warning("could not release suspension for finished runner %s: %s", activation_id, exc)
                return await self._stop_orphaned(activation_id) if force_if_unreachable else False
        try:
            socket = driver_directory(self.instance_root / "activations", activation_id) / "driver.sock"
            driver = self.driver(socket)
            stopped = await asyncio.wait_for(driver.stop_after_settled(activation_id), timeout=5)
            return stopped["status"] == "accepted"
        except TimeoutError:
            return await self._stop_orphaned(activation_id) if force_if_unreachable else False
        except (OSError, ConnectionError):
            pass
        except ValueError:
            return False
        except RuntimeError as exc:
            if abort_review:
                # Use the runner's immutable assignment, not the watch's current role/config.
                # If the initial prompt raced the fence or Pi cannot confirm abort, stop the
                # identity-checked runner and keep its slot until the process exits.
                stopped = await self._interrupt_and_stop(driver, activation_id)
                return stopped if stopped is not None else await self._stop_orphaned(activation_id)
            if cancelled:
                if (
                    str(exc) == "Pi turn is not settled"
                    and await self._interrupt_and_stop(driver, activation_id) is True
                ):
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

    async def _interrupt_and_stop(self, driver: Any, activation_id: str) -> bool | None:
        """True on accepted stop, False on graceful shutdown in progress, None if unconfirmed."""
        session = self.web_store.console_session(activation_id)
        if not session or session["job_id"] != self.job_id:
            return None
        try:
            result = await asyncio.wait_for(
                driver.interrupt_activation(
                    activation_id=activation_id,
                    outcome="cancelled",
                    role=session["session_class"],
                    task_ref=session["task_ref"],
                    task_revision=None,
                ),
                timeout=5,
            )
            if result["status"] != "confirmed":
                return None
            stopped = await asyncio.wait_for(driver.stop_after_settled(activation_id), timeout=5)
            return stopped["status"] == "accepted"
        except (OSError, RuntimeError, TimeoutError, ValueError):
            return None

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

    def superseded_review_child(self, activation_id: str) -> bool:
        run = self.store.review_run_for_activation(activation_id)
        return bool(run and run.watch_id == self.job_id and run.state in {"stale", "superseded"})

    async def reap(self, *, only: set[str] | None = None) -> list[str]:
        """Repeat the stop request to finished runners that have not yet agreed."""
        stopped = []
        for activation_id in sorted(self.stopping if only is None else self.stopping & only):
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
            session = self.web_store.console_session(activation_id)
            if session and session["job_id"] == self.job_id:
                if session["status"] != "archived" or session["ended_at"] is None:
                    self.web_store.set_session_status(
                        activation_id, "archived", ended_at=self._finished_sessions[activation_id]
                    )
                if activation_id not in self.stopping:
                    # Archival alone is not a fence: in-flight deliveries may still reach a live runner.
                    journal = runner_journal_path(self.instance_root / "activations" / activation_id)
                    self.web_store.recover_retired_agent_wakes(activation_id, journal)
        except (sqlite3.Error, OSError, RuntimeError) as exc:
            log.warning("could not archive or reconcile finished session %s: %s", activation_id, exc)
        else:
            if activation_id not in self.stopping:
                self._finished_sessions.pop(activation_id, None)

    def release_resources(self, activation_id: str) -> None:
        """Release the stopped activation's leases; reclaim its private build cache best-effort.

        Session tool logs may still be shared by a live runner. The transcript stays: it holds
        what the agent consumed and is the record.
        """
        free = getattr(self.work, "free", None)
        now = datetime.now(timezone.utc)
        try:
            for row in self.store.q.held_resources(activation_id=activation_id).fetchall():
                if row.kind == VISIBLE_PULL_HOLD:
                    hold = VisiblePullHold(**json.loads(row.detail))
                    repo_key, _, number = row.resource.rpartition("/pulls/")
                    if self.config.repo_key != repo_key or self.config.login != hold.login:
                        raise ForgejoError("the visible hold's repository or identity is no longer bound")
                    hold.release(self.work.forgejo, int(number))
                    self.audit.record(activation_id, row.kind, row.resource, "release", now, "runner stopped")
            if free is not None:
                free(activation_id)
        except (CheckoutError, ForgejoError, OSError) as exc:
            # Keep the local leases and retry after a transient forge or workspace failure.
            self.unreleased.add(activation_id)
            log.warning("could not release resources for %s: %s", activation_id, exc)
            return
        self.audit.release_all(activation_id, now, detail="runner stopped")
        self.unreleased.discard(activation_id)
        cache = self.instance_root / "activations" / activation_id / ACTIVATION_BAZEL_CACHE_DIR
        try:
            remove_scratch_tree(cache)
        except FileNotFoundError:
            pass  # Most activations have no private cache.
        except OSError as exc:
            log.warning("could not reclaim private build cache for %s: %s", activation_id, exc)
        if self.conversation:
            return  # Retain conversation tool receipts alongside its saved transcript.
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
