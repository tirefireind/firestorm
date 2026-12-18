"""Defaults and validation for immutable workflow and persona bundles."""

from __future__ import annotations

import re
from importlib.resources import files
from typing import Any

import jinja2

#: The roles a workflow's `source(...)` may hand its items to.
INTERACTIVE_IMPLEMENTER = "implementer"
SOURCE_ROLES = ("critic", "mender", "supervisor", INTERACTIVE_IMPLEMENTER)
ROLES = SOURCE_ROLES
#: Roles that may work a job's tattle ledgers: the head plans in them and its menders report in them.
LEDGER_ROLES = frozenset({"supervisor", "mender", INTERACTIVE_IMPLEMENTER})
#: Roles Firestorm starts for itself, bounded and with no persona of the job's: a prime's auditor.
SEARCH = "search"
DAEMON_ROLES = ("watchdog", SEARCH)
ALL_ROLES = SOURCE_ROLES + DAEMON_ROLES
#: The roles a watch starts: its sources' and its own daemons'. They share the watch's Bazel cache and
#: readable paths; only a source's agent is handed a forge credential.
WATCH_ROLES = SOURCE_ROLES + DAEMON_ROLES
# Persona defaults for saved charts and loose sessions created without an applied target.
# The dispatcher binds actor settings from the applied Stormfile for declared targets.
_LEGACY_PERSONAS: dict[str, dict[str, Any]] = {
    "critic": {
        "template": "prompts/critic.md.j2",
        "provider": "openai",
        "model": "gpt-6.2-sol",
        "thinking": "high",
        "parameters": {},
        "budget": {"max_elapsed_seconds": 7200},
    },
    "mender": {
        "template": "prompts/mender.md.j2",
        "provider": "openai",
        "model": "gpt-6.2-sol",
        "thinking": "high",
        "parameters": {},
        "budget": {"max_elapsed_seconds": 21600},
    },
    # A head lives as long as its goal: no elapsed budget. It is woken, never nudged.
    "supervisor": {
        "template": "prompts/prime.md.j2",
        "provider": "openai",
        "model": "gpt-6.3-astra",
        "thinking": "high",
        "parameters": {},
        "budget": {},
    },
}
_LEGACY_PERSONAS[INTERACTIVE_IMPLEMENTER] = _LEGACY_PERSONAS["mender"]
# The keys match the worker Pi extension's provider request allowlist.
PARAMETER_BOUNDS = {
    "temperature": (0, 2),
    "top_p": (0, 1),
    "top_k": (1, 1000),
    "max_tokens": (1, 131072),
    "max_output_tokens": (1, 131072),
    "presence_penalty": (-2, 2),
    "frequency_penalty": (-2, 2),
    "seed": (0, 2147483647),
}
BUDGET_KEYS = {"max_input_tokens", "max_output_tokens", "max_elapsed_seconds", "max_prompt_chars"}


def default_persona(role: str, template: str | None = None) -> tuple[dict[str, Any], str]:
    """A role's packaged persona. `template` names another packaged prompt for it: a
    workflow whose agent does a different job in the same role declares its own."""
    if role not in _LEGACY_PERSONAS:
        raise ValueError("no packaged persona for this role")
    config = _LEGACY_PERSONAS[role]
    if template is not None:
        if not re.fullmatch(r"prompts/[a-z][a-z0-9_-]*\.md\.j2", template):
            raise ValueError("invalid persona template name")
        config = {**config, "template": template}
    try:
        source = files("firestorm").joinpath("templates", config["template"]).read_text()
    except FileNotFoundError as exc:
        raise ValueError(f"no packaged persona template {config['template']}") from exc
    return config, source


def validate_persona(role: str, config: Any, template_source: Any) -> dict[str, Any]:
    if (
        role not in ALL_ROLES
        or not isinstance(config, dict)
        or set(config) != {"template", "provider", "model", "thinking", "parameters", "budget"}
    ):
        raise ValueError("persona needs a complete actor configuration")
    if not isinstance(config["template"], str) or not re.fullmatch(
        r"prompts/[a-z][a-z0-9_-]*\.md\.j2", config["template"]
    ):
        raise ValueError("invalid persona template name")
    if not isinstance(config["provider"], str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", config["provider"]):
        raise ValueError("invalid actor model provider")
    if not isinstance(config["model"], str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", config["model"]):
        raise ValueError("invalid actor model ID")
    if config["thinking"] not in {"off", "minimal", "low", "medium", "high", "xhigh", "max"}:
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
    if not isinstance(template_source, str) or not template_source.strip() or len(template_source) > 65536:
        raise ValueError("persona template must contain at most 65536 characters")
    jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False).parse(template_source)
    return {key: config[key] for key in ("template", "provider", "model", "thinking", "parameters", "budget")}
