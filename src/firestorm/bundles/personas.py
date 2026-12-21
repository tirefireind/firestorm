"""Defaults and validation for immutable workflow and persona bundles."""

from __future__ import annotations

import re
from importlib.resources import files
from typing import Any

import jinja2

from firestorm.chat_models import PARAMETER_BOUNDS
from firestorm.plugins.agent import admitted_session_classes, coordinator_actor_presets, fallback_actor_config

INTERACTIVE_IMPLEMENTER = "implementer"
SEARCH = "search"

BUDGET_KEYS = {"max_input_tokens", "max_output_tokens", "max_elapsed_seconds", "max_prompt_chars"}


def default_persona(role: str, template: str | None = None) -> tuple[dict[str, Any], str]:
    """Load packaged actor settings and prompt. A workflow may name a different
    installed `template` for an agent doing a different job in the same role."""
    config = fallback_actor_config(role)
    if config is None:
        raise ValueError("no packaged persona for this role")
    config = _validate_config(role, config)
    if template is not None:
        _validate_template_name(template)
        config["template"] = template
    try:
        source = files("firestorm").joinpath("templates", config["template"]).read_text()
    except FileNotFoundError as exc:
        raise ValueError(f"no packaged persona template {config['template']}") from exc
    _validate_template_source(source)
    return config, source


def coordinator_actor_defaults() -> dict[str, Any]:
    """Snapshot installed actor settings and prompt bytes in the native bundle format."""
    templates, inputs, actors = {}, {}, {}
    for session_class, preset in coordinator_actor_presets().items():
        config, templates[session_class] = default_persona(session_class, preset.get("template"))
        if "inputs" in preset:
            inputs[session_class] = preset["inputs"]
        actors[session_class] = {**config, "tool_timeouts": preset["tool_timeouts"]}
    return {"templates": templates, "inputs": inputs, "actors": actors}


def _validate_template_name(template: Any) -> None:
    if not isinstance(template, str) or not re.fullmatch(r"prompts/[a-z][a-z0-9_-]*\.md\.j2", template):
        raise ValueError("invalid persona template name")


def _validate_config(role: str, config: Any) -> dict[str, Any]:
    if (
        role not in admitted_session_classes("persona")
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


def validate_persona(role: str, config: Any, template_source: Any) -> dict[str, Any]:
    config = _validate_config(role, config)
    _validate_template_source(template_source)
    return config
