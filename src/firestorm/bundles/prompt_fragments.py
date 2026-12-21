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


def fragment(name: str, bundle: Bundle | None, **context: Any) -> str:
    key = bundle.manifest.get("prompt_fragments", {}).get(name) if bundle else None
    source = bundle.layers[key] if key else packaged_fragments()[name]
    rendered = _compile(source).render(**context).strip()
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
