"""Versioned framing shared by actor templates in a Stormfile bundle."""

from __future__ import annotations

from functools import lru_cache
from importlib.resources import files
from typing import TYPE_CHECKING, Any

import jinja2
from jinja2 import meta

if TYPE_CHECKING:
    from firestorm.bundles.manifest import Bundle

_CONTRACTS = {
    "director": ("parts/director.md.j2", {"storm", "goal", "directives", "subgoals"}),
    "implementer": ("parts/implementer.md.j2", {"test_policy"}),
    "repair_follow_up": ("parts/repair_follow_up.md.j2", set()),
    "prime_wake": ("parts/prime_wake.md.j2", {
        "kind", "unaccounted", "merge_count", "commits", "spots", "used", "capacity",
        "buckets", "reserved", "restated", "compacted", "include_objective", "goal", "subgoals",
    }),
    "prime_conversation": ("parts/prime_conversation.md.j2", {
        "kind", "repo", "checkout", "branch", "goal", "trusted_ref", "trusted_sha", "readable", "suggest_title",
        "local_only", "director_access", "can_finish",
    }),
    "review_report": ("review_protocol.md.j2", set()),
    "review_refinement": ("review_refinement.md.j2", {"mode", "files"}),
}
_ENVIRONMENT = jinja2.Environment(undefined=jinja2.StrictUndefined, autoescape=False)
# Stock templates open with this import. For saved profiles, replace it with the
# same macro definitions; the fragment emits no top-level text (including whitespace).
_REPAIR_IMPORT = '{% from "repair_follow_up" import pr_header, evidence -%}\n'


@lru_cache(maxsize=1)
def packaged_fragments() -> dict[str, str]:
    directory = files("firestorm").joinpath("templates", "prompts")
    result = {}
    for name, (path, inputs) in _CONTRACTS.items():
        source = directory.joinpath(path).read_text()
        undeclared = meta.find_undeclared_variables(_ENVIRONMENT.parse(source)) - inputs
        if undeclared:
            raise ValueError(f"{path} uses undeclared inputs {sorted(undeclared)}")
        result[name] = source
    return result


@lru_cache(maxsize=32)
def _compile(source: str) -> jinja2.Template:
    return _ENVIRONMENT.from_string(source)


def _source(name: str, bundle: Bundle | None) -> str:
    pinned = bundle.manifest.get("prompt_fragments", {}) if bundle else {}
    return bundle.layers[pinned[name]] if name in pinned else packaged_fragments()[name]


def snapshot_actor_prompt(source: str) -> str:
    """Make a packaged actor default self-contained before storing its single source string."""
    if source.startswith(_REPAIR_IMPORT):
        source = packaged_fragments()["repair_follow_up"] + source.removeprefix(_REPAIR_IMPORT)
    if list(meta.find_referenced_templates(_ENVIRONMENT.parse(source))):
        raise ValueError("a packaged actor default must snapshot all its template imports")
    return source


def actor_prompt_environment(bundle: Bundle | None) -> jinja2.Environment:
    """Compile standalone snapshots or resolve macro imports exclusively from an applied pin."""
    if bundle is None:
        return _ENVIRONMENT

    def load(name: str) -> str | None:
        # Standalone instruction fragments are not an actor-template import interface.
        pinned = bundle.manifest.get("prompt_fragments", {})
        return bundle.layers[pinned[name]] if name == "repair_follow_up" and name in pinned else None

    return _ENVIRONMENT.overlay(loader=jinja2.FunctionLoader(load))


def fragment(name: str, bundle: Bundle | None, **context: Any) -> str:
    rendered = _compile(_source(name, bundle)).render(**context).strip()
    return rendered + "\n\n" if rendered else ""


def director_context(
    bundle: Bundle | None,
    directives: list[dict[str, str]],
    subgoals: tuple[str, ...],
    *,
    storm: str = "",
    goal: str = "",
) -> str:
    def excerpt(text: str) -> str:
        text = text.strip()
        return f"{text[:3000]}\n[Excerpt omitted]\n{text[-3000:]}" if len(text) > 6000 else text

    return fragment(
        "director",
        bundle,
        directives=[{**directive, "text": excerpt(directive["text"])} for directive in directives],
        subgoals=subgoals,
        storm=storm,
        goal=goal,
    )
