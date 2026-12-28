"""Host-owned agent capabilities. A bundle's role, name and label are not grants."""

from __future__ import annotations

import json
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

import starlark as sl

from firestorm.bundles import params
from firestorm.chat_models import PARAMETER_BOUNDS
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
from firestorm.plugins.saved import ASSIGNMENT_ACTION_IDS, ASSIGNMENT_BUCKET_KEYS, EFFICACY_AUDIT_BINDING_CLASS
from firestorm.plugins.values import require, valid_key


@dataclass(frozen=True)
class CapabilityProfile:
    tools: tuple[str, ...]
    filesystem: str
    scope: str
    grants: frozenset[str]
    lifecycle: str
    label: str
    admission: frozenset[str]
    default_elapsed_seconds: int | None = None
    default_linear_git: bool = False

    def allows(self, grant: str) -> bool:
        return grant in self.grants

    def allows_unsandboxed(self, *, local_only: bool) -> bool:
        """Direct execution requires a host grant and is never allowed for local-only sessions."""
        return self.allows("unsandboxed") and not local_only


def _load_host_policy() -> dict[str, Any]:
    """Load only the installed policy, without Stormfile builtins or a module loader."""
    name = "host/profiles.star"
    module = sl.Module()
    sl.eval(module, sl.parse(name, files("firestorm_starlark").joinpath(name).read_text()), sl.Globals.standard())
    return module.freeze().call("host_policy")


_HOST = _load_host_policy()
AUDIT_REPORT_GRANT = _HOST["audit_report_grant"]
DELEGATED_ANSWER_NAMESPACE = _HOST["consultation_author"]["namespace"]
#: What policy calls a session that acts on every storm.
CROSS_STORM_LABEL: str = _HOST["consultation_author"]["label"]
SCHEDULER_RECOVERY_COMPUTE_FLOOR: int = _HOST["scheduler_recovery_compute_floor"]
if type(SCHEDULER_RECOVERY_COMPUTE_FLOOR) is not int or SCHEDULER_RECOVERY_COMPUTE_FLOOR < 1:
    raise ValueError("installed scheduler charge policy needs a positive recovery compute floor")

PROFILES = MappingProxyType(
    {
        key: CapabilityProfile(
            **(
                value
                | {
                    "tools": tuple(value["tools"]),
                    "grants": frozenset(value["grants"]),
                    "admission": frozenset(value["admission"]),
                }
            )
        )
        for key, value in _HOST["profiles"].items()
    }
)


@dataclass(frozen=True)
class AssignmentBucket:
    key: str
    label: str
    default_cap: int | None = None
    reservation_purpose: str = ""


@dataclass(frozen=True)
class AssignmentPolicy:
    buckets: Mapping[str, AssignmentBucket]
    task_action: str
    child_action: str
    last_token: AssignmentBucket

    @classmethod
    def load(cls, policy: Mapping[str, Any]) -> AssignmentPolicy:
        buckets = {intent: AssignmentBucket(**fields) for intent, fields in policy["buckets"].items()}
        if tuple(buckets) != ("new_task", "pull_takeover", "child_coordinator"):
            raise ValueError("installed assignment buckets must list new tasks, PR takeovers and child jobs in order")
        for bucket in buckets.values():
            cap = bucket.default_cap
            if (
                not isinstance(bucket.label, str)
                or not bucket.label.strip()
                or not isinstance(bucket.reservation_purpose, str)
            ):
                raise ValueError("invalid installed assignment bucket display metadata")
            if cap is not None and (type(cap) is not int or cap < 0):
                raise ValueError("invalid installed assignment bucket default cap")
        if tuple(bucket.key for bucket in buckets.values()) != ASSIGNMENT_BUCKET_KEYS:
            raise ValueError("installed assignment bucket keys must match the saved allocation protocol in order")
        task_action, child_action = policy["task_action"], policy["child_action"]
        if (task_action, child_action) != ASSIGNMENT_ACTION_IDS:
            raise ValueError("installed assignment actions must match the command queue protocol")
        beneficiary = policy["last_token"]
        if not isinstance(beneficiary, str) or beneficiary not in buckets:
            raise ValueError("invalid installed last-token reservation")
        return cls(MappingProxyType(buckets), task_action, child_action, buckets[beneficiary])

    @property
    def last_token_recipient(self) -> str:
        label = self.last_token.label
        article = "an" if label[0].lower() in "aeiou" else "a"
        return f"{article} {label}"

    @property
    def keys(self) -> tuple[str, ...]:
        return tuple(bucket.key for bucket in self.buckets.values())

    def label(self, key: str) -> str:
        return next(bucket.label for bucket in self.buckets.values() if bucket.key == key)

    def default_limits(self, tokens: int) -> dict[str, int]:
        return {
            bucket.key: tokens if bucket.default_cap is None else min(bucket.default_cap, tokens)
            for bucket in self.buckets.values()
        }

    def task_bucket(self, *, has_pr: bool = False) -> str:
        return self.buckets["pull_takeover" if has_pr else "new_task"].key

    @property
    def child_bucket(self) -> str:
        return self.buckets["child_coordinator"].key

    def reservation_bucket(self, action: str, payload: Mapping[str, Any]) -> str | None:
        if action == self.task_action:
            # Incident takeover deduplicates before checking capacity at dispatch.
            return None if "incident_key" in payload else self.task_bucket(has_pr="pr" in payload)
        return self.child_bucket if action == self.child_action else None


ASSIGNMENT_POLICY = AssignmentPolicy.load(_HOST["assignment"])


def delegated_answer_principal(job_id: str) -> str:
    return f"{DELEGATED_ANSWER_NAMESPACE}:{job_id}"


def delegated_answer_job(principal: str) -> str | None:
    namespace, _, job_id = principal.partition(":")
    return job_id if namespace == DELEGATED_ANSWER_NAMESPACE and job_id else None


def delegated_answer_attribution(principal: str) -> str | None:
    job_id = delegated_answer_job(principal)
    return f"{CROSS_STORM_LABEL} ({job_id})" if job_id else None


def admitted_session_classes(surface: str) -> tuple[str, ...]:
    """List installed classes accepted at this entry point, in policy order."""
    return tuple(name for name, profile in PROFILES.items() if surface in profile.admission)


@dataclass(frozen=True)
class InteractiveSessionPolicy:
    head_class: str
    close_class: str
    repair_receiver_class: str
    checkout_history_class: str

    @classmethod
    def load(cls, fields: Mapping[str, Any]) -> InteractiveSessionPolicy:
        policy = cls(**fields)
        if policy.head_class not in admitted_session_classes("source"):
            raise ValueError("installed interactive head must be an admitted source class")
        # A predicate can refer to a historical class even if it no longer launches.
        for key in (policy.close_class, policy.repair_receiver_class, policy.checkout_history_class):
            if not isinstance(key, str) or not key:
                raise ValueError("installed interactive predicates need exact persisted class IDs")
        return policy

    def matches_close(self, session_class: str) -> bool:
        return session_class == self.close_class

    def matches_repair_receiver(self, session_class: str) -> bool:
        return session_class == self.repair_receiver_class


INTERACTIVE_SESSION_POLICY = InteractiveSessionPolicy.load(_HOST["interactive_sessions"])


def interactive_head_session_class() -> str:
    """Select the installed class for an interactive head, without granting authority."""
    return INTERACTIVE_SESSION_POLICY.head_class


def owner_question_plan_limit(session_class: str) -> int | None:
    """Return the limit for decision-scoped questions, or None for session-scoped questions."""
    return _HOST["owner_question_plan_limits"].get(session_class)


@dataclass(frozen=True)
class AuditActivation:
    """An installed audit launch selection; it does not confer session grants."""

    session_class: str
    fallback_class: str
    fallback_prompt: str
    elapsed_seconds: int

    def __post_init__(self) -> None:
        if self.session_class != EFFICACY_AUDIT_BINDING_CLASS:
            raise ValueError("installed audit activation must match the saved audit binding class")
        profile = PROFILES.get(self.session_class)
        if profile is None or "runner" not in profile.admission:
            raise ValueError("installed audit activation needs an admitted runner class")
        if not profile.allows(AUDIT_REPORT_GRANT) or profile.allows("supervise"):
            raise ValueError("installed audit activation needs audit reporting without ordinary command authority")
        if self.fallback_class not in admitted_session_classes("source"):
            raise ValueError("installed audit activation needs an admitted source fallback class")
        if type(self.elapsed_seconds) is not int or self.elapsed_seconds <= 0:
            raise ValueError("installed audit activation needs a positive elapsed budget")


EFFICACY_AUDIT = AuditActivation(**_HOST["efficacy_audit"])


@dataclass(frozen=True)
class GoalSessionRouting:
    receiver: bool = False
    lane: str | None = None
    storm_authority: bool = False


def _goal_session_routing(key: str, profile: CapabilityProfile) -> GoalSessionRouting:
    resident = profile.lifecycle == "conversation"
    return GoalSessionRouting(
        receiver=resident and "console" in profile.admission,
        # Preserve per-class continuity even when two installed profiles have the same grants.
        lane=key if resident else None,
        storm_authority=profile.scope == "coordination" and profile.allows("directions"),
    )


GOAL_SESSION_ROUTING = MappingProxyType({key: _goal_session_routing(key, profile) for key, profile in PROFILES.items()})


def goal_session_routing(session_class: str) -> GoalSessionRouting:
    return GOAL_SESSION_ROUTING.get(session_class, GoalSessionRouting())


def room_session_class(*, read_only: bool) -> str:
    """Select the unique installed runner for the room's checkout access."""
    if type(read_only) is not bool:
        raise ValueError("room read_only selector must be a boolean")
    filesystem = "room_read_only" if read_only else "room_writable"
    matches = [
        name
        for name, profile in PROFILES.items()
        if profile.scope == "room" and profile.filesystem == filesystem and {"room", "runner"} <= profile.admission
    ]
    if len(matches) != 1:
        raise ValueError(f"expected exactly one installed room runner for {filesystem}, found {len(matches)}")
    return matches[0]


def fallback_actor_config(session_class: str) -> dict[str, Any] | None:
    """Return a detached copy of the installed default, independent of grants."""
    return deepcopy(_HOST["fallback_actors"].get(session_class))


def coordinator_launch_defaults() -> dict[str, Any]:
    """Native launch options, copied so context-specific overrides stay local."""
    return deepcopy(_HOST["coordinator_creation"]["options"])


def coordinator_actor_presets() -> dict[str, Any]:
    """Prompt overrides, input names and tool timeouts keyed by saved actor class."""
    return deepcopy(_HOST["coordinator_creation"]["actors"])


RUNNER_DEFAULT_SESSION_CLASS = _HOST["runner_default"]
RUNNER_HOST_DEFAULT_SESSION_CLASS = _HOST["runner_host_default"]
if not {RUNNER_DEFAULT_SESSION_CLASS, RUNNER_HOST_DEFAULT_SESSION_CLASS} <= set(admitted_session_classes("runner")):
    raise ValueError("installed runner default is not admitted")


@dataclass(frozen=True)
class SessionDisplay:
    label: str
    summary_label: str
    coordinates: bool
    interactive: bool
    review_labels: bool
    links_task: bool


@dataclass(frozen=True)
class ConversationDisplay:
    label: str
    session_class: str


def session_display(session_class: str) -> SessionDisplay:
    """Describe a persisted class for the console, without resolving any grants."""
    fields = _HOST["console"]["sessions"].get(session_class, {})
    profile = PROFILES.get(session_class)
    label = fields.get("label", profile.label if profile else session_class or "Session")
    return SessionDisplay(
        label=label,
        summary_label=fields.get("summary_label", label),
        coordinates=fields.get("coordinates", False),
        interactive=fields.get("interactive", False),
        review_labels=fields.get("review_labels", False),
        links_task=fields.get("links_task", False),
    )


_EVENT_FEED = _HOST["console"]["event_feed"]
FEED_SOURCE_ALIASES = MappingProxyType(_EVENT_FEED["source_aliases"])
FEED_SESSION_PRESENTATION = json.dumps(
    {key: _EVENT_FEED[key] for key in ("fixed_actors", "task_actors", "class_actors")}
)


def session_actor_node(session_class: str | None, task_ref: str | None) -> str | None:
    """Project stored session facts onto a public feed scope, without resolving grants."""
    if (actor := _EVENT_FEED["fixed_actors"].get(session_class)) is not None:
        return "actor:" + actor
    # Match the original SQLite LIKE behavior for the installed ASCII task prefixes.
    task = (task_ref or "").lower()
    for prefix, actor in _EVENT_FEED["task_actors"].items():
        if task.startswith(prefix):
            return "actor:" + actor
    actor = _EVENT_FEED["class_actors"].get(session_class, session_class)
    return "actor:" + actor if actor is not None else None


def conversation_display(mode: str) -> ConversationDisplay:
    """Describe a persisted mode, including the transcript class preferred by the console."""
    console = _HOST["console"]
    return ConversationDisplay(**(console["conversation_default"] | console["conversations"].get(mode, {})))


@dataclass(frozen=True)
class ConversationPolicy:
    """Lifecycle of a wire/persisted mode, not an authorization to use a host effect."""

    kind: Literal["conversation", "storm"] = "conversation"
    label: str = ""
    does: str = ""
    tokens: int | None = None
    interactive: bool = False
    control: bool = False
    director_only: bool = False
    bounded: bool = False
    standalone_finish: bool = False
    owns_worktree: bool = False
    bundle_edits: bool = False
    text_only: bool = False
    opening_goal: str | None = None
    import_requires_control: bool = False
    subgoals: tuple[str, ...] = ()
    actions: frozenset[str] = frozenset()


_LIFECYCLE = _HOST["conversation_lifecycle"]
_CONVERSATION_POLICIES = MappingProxyType(
    {
        mode: ConversationPolicy(
            **(
                entry
                | {
                    "subgoals": tuple(entry.get("subgoals", ())),
                    "actions": frozenset(entry.get("actions", ())),
                }
            )
        )
        for mode, entry in _LIFECYCLE["modes"].items()
    }
)
_MODE_ADMISSION = MappingProxyType({surface: tuple(modes) for surface, modes in _LIFECYCLE["admission"].items()})
if any(set(modes) - _CONVERSATION_POLICIES.keys() for modes in _MODE_ADMISSION.values()):
    raise ValueError("installed launch admission names an unknown mode")
DEFAULT_CONVERSATION_MODE: str = _LIFECYCLE["default_conversation"]
DEFAULT_STORM_MODE: str = _LIFECYCLE["default_storm"]
CONVERSATION_COMMON_ACTIONS: frozenset[str] = frozenset(_LIFECYCLE["common_actions"])
CONTROL_ACTIONS: frozenset[str] = frozenset(_LIFECYCLE["control_actions"])
_FALLBACK_CONVERSATION_POLICY = ConversationPolicy()


def conversation_modes(surface: str) -> tuple[str, ...]:
    return _MODE_ADMISSION[surface]


def conversation_policy(mode: str) -> ConversationPolicy:
    """Historical modes may be absent; they have no mode-specific privileges."""
    return _CONVERSATION_POLICIES.get(mode, _FALLBACK_CONVERSATION_POLICY)


def worktree_conversation_modes() -> tuple[str, ...]:
    return tuple(mode for mode, policy in _CONVERSATION_POLICIES.items() if policy.owns_worktree)


def legacy_storm_mode(*, interactive: bool, control: bool) -> str:
    key = "interactive" if interactive else "control" if control else "default"
    return _LIFECYCLE["legacy_storm_modes"][key]


def profile_for(session_class: str) -> CapabilityProfile:
    """Resolve a trusted scheduler/runner class, not an actor declaration's label."""
    if session_class not in PROFILES:
        raise ValueError("invalid activation role")
    return PROFILES[session_class]


def session_allows(session_class: str, status: str, grant: str) -> bool:
    """The persisted host session class is authenticated separately by the bridge token."""
    profile = PROFILES.get(session_class)
    return status == "running" and profile is not None and profile.allows(grant)


def _launch(manager: Any, **options: Any) -> Any:
    return manager.launch(**options)


HOST_ONLY_ENV = frozenset({"OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_TOKEN", "FIRESTORM_LANDING_TOKEN"})
MODEL_TIERS = tuple(_HOST["model_tiers"])


def model_ref(
    ref: str,
    thinking: str | None = None,
    parameters: dict[str, Any] | None = None,
    tier: str | None = None,
) -> dict[str, Any]:
    if "/" not in ref:
        raise ValueError(f"ModelRef {ref}: name the provider and the model, provider/model")
    if tier is not None and tier not in MODEL_TIERS:
        raise ValueError(f"ModelRef {ref}: tier must be one of {MODEL_TIERS}")
    if parameters is not None:
        if not isinstance(parameters, dict):
            raise ValueError(f"ModelRef {ref}: provider request parameters must be a dictionary")
        unsupported = parameters.keys() - PARAMETER_BOUNDS.keys()
        if unsupported:
            names = ", ".join(sorted(map(repr, unsupported)))
            raise ValueError(f"ModelRef {ref}: unsupported provider request parameter(s): {names}")
    provider, model = ref.split("/", 1)
    return {
        "kind": "model",
        "provider": provider,
        "model": model,
        "thinking": thinking,
        "parameters": dict(parameters or {}),
        **({"tier": tier} if tier is not None else {}),
    }


def actor_bundle(
    name: str,
    role: str,
    model: Any,
    template: Any,
    skill: Any = None,
    env: dict[str, Any] | None = None,
    budget: Any = None,
    timeouts: dict[str, Any] | None = None,
    skills: list[Any] | None = None,
    accepts: list[str] | None = None,
    send_to: list[str] | None = None,
    max_queue_depth: int = 16,
    max_outbound_parked: int = 16,
) -> dict[str, Any]:
    for field, edges in (("accepts", accepts), ("send_to", send_to)):
        if edges is not None and (
            not isinstance(edges, list) or any(not valid_key(edge) for edge in edges) or len(set(edges)) != len(edges)
        ):
            raise ValueError(f"actor_bundle {name}: {field} must list unique explicit actor names")
    for field, cap in (("max_queue_depth", max_queue_depth), ("max_outbound_parked", max_outbound_parked)):
        if type(cap) is not int or cap < 1:
            raise ValueError(f"actor_bundle {name}: {field} must be a positive integer")
    if skills is not None and not isinstance(skills, list):
        raise ValueError(f"actor_bundle {name}: skills must be a list of SkillRef values")
    explicit = [require(value, "skill", "an explicit skill") for value in skills or []]
    for value in explicit:
        path = Path(value["path"])
        if not path.parts or path.is_absolute() or ".." in path.parts:
            raise ValueError(f"actor_bundle {name}: a skill path must be relative to its repository")
    environment = {key: require(value, "secret", f"env {key}") for key, value in (env or {}).items()}
    for key, secret in environment.items():
        if key in HOST_ONLY_ENV or (secret["source"] == "env" and secret["ref"] in HOST_ONLY_ENV):
            raise ValueError(f"actor_bundle {name}: {key} would forward host-only credentials")
    return {
        "kind": "actor_bundle",
        "name": name,
        "role": role,
        "model": model
        if isinstance(model, dict) and model.get("kind") == params.MARKER and model["schema"]["kind"] == "model"
        else require(model, "model", "a model"),
        "template": require(template, "prompt", "a template"),
        "skill": None if skill is None else require(skill, "skill", "a skill"),
        "env": environment,
        "budget": budget,
        "timeouts": dict(timeouts or {}),
        **({"skills": explicit} if explicit else {}),
        **({"accepts": accepts} if accepts is not None else {}),
        **({"send_to": send_to} if send_to is not None else {}),
        "max_queue_depth": max_queue_depth,
        "max_outbound_parked": max_outbound_parked,
    }


PLUGIN = NativePlugin(
    "agent",
    facts={"ModelRef": model_ref, "actor_bundle": actor_bundle},
    effects={
        "follow_resolve": Effect(
            EffectSignature(("pull", "workspace", "conflicts"), "activation", "launch_session", "workspace")
        ),
        "follow_mend": Effect(EffectSignature(("pull", "workspace"), "activation", "launch_session", "workspace")),
        "spawn_actor": Effect(
            EffectSignature(
                ("key", "actor", "inputs", "deadline", "retry"), "actor_future", "launch_session", "workspace"
            ),
            _launch,
            """    def spawn_actor(key, actor, inputs = {}, deadline = None, retry = None):
        if key in actors:
            fail("duplicate actor future: %s" % key)
        if deadline == None and legacy:
            deadline = 7200
        if deadline == None:
            fail("spawn_actor requires a deadline")
        actors[key] = {"actor": actor, "inputs": inputs, "deadline": deadline, "retry": retry}
        return key
""",
        ),
    },
)
