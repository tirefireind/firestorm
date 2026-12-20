"""Host-owned agent capabilities. A bundle's role, name and label are not grants."""

from dataclasses import dataclass
from importlib.resources import files
from pathlib import Path
from types import MappingProxyType
from typing import Any

import starlark as sl

from firestorm.bundles import params
from firestorm.chat_models import PARAMETER_BOUNDS
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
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

    @property
    def filesystem_family(self) -> str:
        return self.filesystem.partition("_")[0]


def _load_host_policy() -> dict[str, Any]:
    """Load only the installed policy, without Stormfile builtins or a module loader."""
    name = "host/profiles.star"
    module = sl.Module()
    sl.eval(module, sl.parse(name, files("firestorm_starlark").joinpath(name).read_text()), sl.Globals.standard())
    return module.freeze().call("host_policy")


_HOST = _load_host_policy()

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


def admitted_session_classes(surface: str) -> tuple[str, ...]:
    """List installed classes accepted at this entry point, in policy order."""
    return tuple(name for name, profile in PROFILES.items() if surface in profile.admission)


RUNNER_DEFAULT_SESSION_CLASS = _HOST["runner_default"]
if RUNNER_DEFAULT_SESSION_CLASS not in admitted_session_classes("runner"):
    raise ValueError("installed runner default is not admitted")


@dataclass(frozen=True)
class SessionDisplay:
    label: str
    summary_label: str
    coordinates: bool
    interactive: bool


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
        label, fields.get("summary_label", label), fields.get("coordinates", False), fields.get("interactive", False)
    )


def conversation_display(mode: str) -> ConversationDisplay:
    """Describe a persisted mode, including the transcript class preferred by the console."""
    console = _HOST["console"]
    return ConversationDisplay(**(console["conversation_default"] | console["conversations"].get(mode, {})))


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
        "follow_resolve": Effect(EffectSignature(
            ("pull", "workspace", "conflicts"), "activation", "launch_session", "workspace"
        )),
        "follow_mend": Effect(EffectSignature(
            ("pull", "workspace"), "activation", "launch_session", "workspace"
        )),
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
