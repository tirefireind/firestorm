"""Saved actor and graph records, and validation of actor profiles."""

from __future__ import annotations

import re
from dataclasses import dataclass
from importlib.resources import files
from typing import Any

import jinja2

from firestorm.bundles.prompt_fragments import snapshot_actor_prompt
from firestorm.chat_models import PARAMETER_BOUNDS
from firestorm.plugins.agent import admitted_session_classes, coordinator_actor_presets, fallback_actor_config

INTERACTIVE_IMPLEMENTER = "implementer"

BUDGET_KEYS = {"max_input_tokens", "max_output_tokens", "max_elapsed_seconds", "max_prompt_chars"}


@dataclass(frozen=True)
class ActorProfile:
    config: dict[str, Any]
    template_source: str


@dataclass(frozen=True)
class ActorRevision(ActorProfile):
    job_id: str
    session_class: str
    revision: int
    note: str
    created_at: str


ActorRefs = dict[str, int]  # Session class to exact saved actor revision.


@dataclass(frozen=True)
class GraphRevision:
    job_id: str
    revision: int
    source: str
    actor_refs: ActorRefs
    note: str
    created_at: str


@dataclass(frozen=True)
class SavedGraphBundle(GraphRevision):
    actor_revisions: dict[str, ActorRevision]


def default_actor_profile(session_class: str, template: str | None = None) -> ActorProfile:
    """Load packaged actor settings and prompt. A workflow may name a different
    installed `template` for an agent doing a different job in the same role."""
    config = fallback_actor_config(session_class)
    if config is None:
        raise ValueError("no packaged persona for this role")
    config = _validate_config(session_class, config)
    if template is not None:
        _validate_template_name(template)
        config["template"] = template
    try:
        source = files("firestorm").joinpath("templates", config["template"]).read_text()
    except FileNotFoundError as exc:
        raise ValueError(f"no packaged persona template {config['template']}") from exc
    source = snapshot_actor_prompt(source)
    _validate_template_source(source)
    return ActorProfile(config, source)


def coordinator_actor_defaults() -> dict[str, Any]:
    """Snapshot installed actor settings and prompt bytes in the native bundle format."""
    templates, inputs, actors = {}, {}, {}
    for session_class, preset in coordinator_actor_presets().items():
        profile = default_actor_profile(session_class, preset.get("template"))
        templates[session_class] = profile.template_source
        if "inputs" in preset:
            inputs[session_class] = preset["inputs"]
        actors[session_class] = {**profile.config, "tool_timeouts": preset["tool_timeouts"]}
    return {"templates": templates, "inputs": inputs, "actors": actors}


def _validate_template_name(template: Any) -> None:
    if not isinstance(template, str) or not re.fullmatch(r"prompts/[a-z][a-z0-9_-]*\.md\.j2", template):
        raise ValueError("invalid persona template name")


def _validate_config(session_class: str, config: Any) -> dict[str, Any]:
    if (
        session_class not in admitted_session_classes("persona")
        or not isinstance(config, dict)
        or set(config) != {"template", "provider", "model", "thinking", "parameters", "budget"}
    ):
        raise ValueError("persona needs a complete actor configuration")
    _validate_template_name(config["template"])
    if not isinstance(config["provider"], str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", config["provider"]):
        raise ValueError("invalid actor model provider")
    if not isinstance(config["model"], str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", config["model"]):
        raise ValueError("invalid actor model ID")
    if config["thinking"] not in ("off", "minimal", "low", "medium", "high", "xhigh", "max"):
        raise ValueError("invalid actor thinking level")
    parameters = config["parameters"]
    if not isinstance(parameters, dict) or any(
        key not in PARAMETER_BOUNDS
        or type(value) not in {int, float}
        or not PARAMETER_BOUNDS[key][0] <= value <= PARAMETER_BOUNDS[key][1]
        for key, value in parameters.items()
    ):
        raise ValueError("invalid actor provider request parameters")
    budget = config["budget"]
    if not isinstance(budget, dict) or any(
        key not in BUDGET_KEYS or type(value) is not int or not 1 <= value <= 10_000_000
        for key, value in budget.items()
    ):
        raise ValueError("invalid actor activation budget")
    return {key: config[key] for key in ("template", "provider", "model", "thinking", "parameters", "budget")}


def _validate_template_source(template_source: Any) -> None:
    if not isinstance(template_source, str) or not template_source.strip() or len(template_source) > 65536:
        raise ValueError("persona template must contain at most 65536 characters")
    jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).parse(template_source)


def validate_actor_profile(session_class: str, config: Any, template_source: Any) -> ActorProfile:
    config = _validate_config(session_class, config)
    _validate_template_source(template_source)
    return ActorProfile(config, template_source)
