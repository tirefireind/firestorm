"""Reading and revising the bundles an instance has applied, without breaking their immutability.

An applied bundle is never changed. A revision of an actor bundle (its prompt, model, budget,
timeouts) is a new content-addressed bundle built from the applied one, checked as a
build checks it (every prompt against the inputs its rule passes), with a revision history naming
its parent and why it was made. The Stormfile group's pointer moves to it; the bundle it replaced stays in
the store, so anything started on it keeps reading what it started with.
"""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from firestorm.bundles.binding import adapter, is_template
from firestorm.bundles.manifest import (
    Bundle,
    BundleError,
    Deployment,
    _contract_problems,
    activate,
    digest,
    read,
    write,
)
from firestorm.bundles.stormfile import MODEL_TIERS, model_ref
from firestorm.plugins.saved import attachment_ref
from firestorm.watch.config import supervisor_allocation


def _active(instance: Path) -> dict[str, str]:
    """Stormfile group name -> the manifest id its pointer names."""
    pointers = (instance / "bundles" / "active").glob("*.json")
    return {pointer.stem: json.loads(pointer.read_text())["manifest_id"] for pointer in sorted(pointers)}


def bundle(instance: Path, manifest_id: str) -> Bundle:
    return read(instance / "bundles" / manifest_id.removeprefix("sha256:"))


def _deployment(bundle: Bundle, group_name: str) -> Deployment:
    # Editing requires exactly one matching declaration, unlike pointer inspection.
    [deployment] = bundle.iter_deployments(group_name)
    return deployment


def _revision_draft(parent: Bundle, group_name: str) -> tuple[Bundle, Deployment]:
    draft = Bundle(copy.deepcopy(parent.manifest), dict(parent.layers))
    return draft, _deployment(draft, group_name)


def _attrs_of_kind(target: dict[str, Any], kind: str) -> Iterator[tuple[str, dict[str, Any]]]:
    for field, value in target["attr"].items():
        if isinstance(value, dict) and value.get("kind") == kind:
            yield field, value


def applied(instance: Path) -> dict[str, dict[str, Any]]:
    """The active manifest and actor summaries for each applied Stormfile group."""
    found = {}
    for name, manifest_id in _active(instance).items():
        current = bundle(instance, manifest_id)
        actors = []
        for target_data in _deployment(current, name).targets:
            for field, value in _attrs_of_kind(target_data, "actor_bundle"):
                template = value["template"]
                actors.append(
                    {
                        "target": target_data["name"],
                        "attr": field,
                        "name": value["name"],
                        "role": value["role"],
                        "model": value["model"],
                        "budget": value["budget"],
                        "timeouts": value["timeouts"],
                        "template": {
                            "path": template["path"],
                            "digest": template.get("digest"),
                            "source": current.layers.get(template.get("digest") or ""),
                        },
                    }
                )
        found[name] = {
            "manifest_id": manifest_id,
            "actors": actors,
            "revisions": current.manifest.get("revisions", []),
        }
    return found


def applied_payload(groups: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Encode the public bundle listing with its original HTTP field names."""
    return {"flowsets": [{"flowset": name, **summary} for name, summary in groups.items()]}


def _revise(
    instance: Path,
    group_name: str,
    target: str,
    kind: str,
    change: Callable[[dict[str, Any], dict[str, Any], Callable[[str], str]], None],
    note: str,
    now: datetime | None,
    *,
    attr: str | None = None,
) -> Bundle:
    """A new revision of the group's applied bundle, `change(target_data, value, layer)` applied to the
    target's attr of `kind` (there is one), checked and activated."""
    active = _active(instance)
    if group_name not in active:
        raise BundleError([f"no applied flowset {group_name}"])
    parent = bundle(instance, active[group_name])
    draft, deployment = _revision_draft(parent, group_name)

    def layer(text: str) -> str:
        key = digest(text)
        draft.layers[key] = text
        return key

    target_data = deployment.target_index().get(target)
    if target_data is None:
        raise BundleError([f"flowset {group_name} has no target {target}"])
    fields = dict(_attrs_of_kind(target_data, kind))
    if attr is None:
        if len(fields) != 1:
            raise BundleError([f"{target} has {len(fields)} {kind} attrs; name the one to revise with attr"])
        [attr] = fields
    if attr not in fields:
        raise BundleError([f"{target} has no {kind} attr {attr!r}"])
    value = fields[attr]
    change(target_data, value, layer)
    problems = _contract_problems(target_data, draft.layers)
    if problems:
        raise BundleError(problems)
    return _publish_revision(instance, group_name, parent, draft, target, attr, note, now)


def _publish_revision(
    instance: Path,
    group_name: str,
    parent: Bundle,
    draft: Bundle,
    target: str,
    attr: str,
    note: str,
    now: datetime | None,
) -> Bundle:
    at = (now or datetime.now(timezone.utc)).isoformat()
    manifest = draft.manifest
    manifest["revisions"] = [
        *manifest.get("revisions", []),
        {"at": at, "parent": parent.manifest_id, "target": target, "attr": attr, "note": note.strip()[:500]},
    ]
    manifest["layers"] = sorted(draft.layers.keys() & _referenced(draft)) if draft.layers else []
    draft.layers = {key: draft.layers[key] for key in manifest["layers"]}
    write(draft, instance / "bundles" / draft.manifest_id.removeprefix("sha256:"))
    activate(instance, group_name, draft.manifest_id, at, expected=parent.manifest_id)
    return draft


def _param_fields(target_data: dict[str, Any]) -> set[str]:
    return {binding["path"][0] for binding in target_data.get("param_bindings", ())}


def revise_capacity(
    instance: Path,
    *,
    group_name: str,
    target: str,
    note: str,
    expected_manifest_id: str,
    slots: int | None = None,
    max_open: int | None = None,
    allocation: dict[str, int] | None = None,
    now: datetime | None = None,
) -> Bundle:
    """Revise only supplied capacity fields on a standing minion or prime invocation."""
    active = _active(instance)
    manifest_id = active.get(group_name)
    if manifest_id is None:
        raise BundleError([f"no applied flowset {group_name}"])
    if manifest_id != expected_manifest_id:
        raise BundleError(["the applied bundle changed; read its current manifest before revising"])
    if not isinstance(note, str) or not note.strip():
        raise BundleError(["a revision says why it was made: give a note"])
    if slots is not None and (type(slots) is not int or slots < 1):
        raise BundleError(["slots must be a positive integer"])
    if max_open is not None and (type(max_open) is not int or max_open < 0):
        raise BundleError(["max_open must be a nonnegative integer"])
    capacity = {key: value for key, value in (("slots", slots), ("max_open", max_open)) if value is not None}
    if not capacity and allocation is None:
        raise BundleError(["capacity revision requires slots, max_open, or allocation"])
    parent = bundle(instance, manifest_id)
    draft, deployment = _revision_draft(parent, group_name)
    targets = deployment.target_index()
    target_data = targets.get(target)
    capability = adapter(target_data) if target_data else None
    if capability in ("review", "mend"):
        if allocation is not None or (capability == "review" and max_open is not None):
            raise BundleError([f"{target_data['rule']} {target} does not take those capacity settings"])
        if _param_fields(target_data) & capacity.keys():
            raise BundleError(["use the job's Dynamic parameters to change declared capacity fields"])
        target_data["attr"].update(capacity)
    elif capability == "prime" or (
        target_data is None
        and re.fullmatch(r"sv-[a-z0-9][a-z0-9-]{1,60}", target)
        and any(is_template(item) and adapter(item) == "prime" for item in targets.values())
    ):
        templates = [target_data] if target_data else [item for item in targets.values() if is_template(item)]
        for template in templates:
            task = attachment_ref(template, "mend")
            if _param_fields(targets.get(task, {})) & capacity.keys() or (
                allocation is not None and "allocation" in _param_fields(template)
            ):
                raise BundleError(["use the job's Dynamic parameters to change declared capacity fields"])
        if allocation is not None:
            if not isinstance(allocation, dict) or set(allocation) - {"tokens", "implementer", "finisher", "prime"}:
                raise BundleError(["allocation takes tokens, implementer, finisher and prime"])
            if slots is None and "tokens" not in allocation:
                raise BundleError(["allocation requires explicit tokens when slots is omitted"])
            values = {"supervisor" if key == "prime" else key: value for key, value in allocation.items()}
            checked = supervisor_allocation(values, slots or 0)
            buckets = {"prime" if key == "supervisor" else key: value for key, value in checked.limits.items()}
            capacity["allocation"] = {"kind": "allocation", "tokens": checked.tokens, "buckets": buckets}
        invocations = draft.manifest.setdefault("invocations", {})
        invocations[target] = {**invocations.get(target, {}), **capacity}
    else:
        raise BundleError([f"flowset {group_name} has no capacity for {target}"])
    return _publish_revision(instance, group_name, parent, draft, target, "capacity", note, now)


def _referenced(bundle: Bundle) -> set[str]:
    """Every layer digest the manifest names."""
    manifest = bundle.manifest
    found = set(manifest["modules"].values())
    found.update(manifest[key] for key in ("prelude", "machine_prelude") if key in manifest)
    found.update(manifest.get("prompt_fragments", {}).values())

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            if isinstance(node.get("digest"), str):
                found.add(node["digest"])
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(bundle.deployments)
    return found


def revise_actor(
    instance: Path,
    *,
    group_name: str,
    target: str,
    note: str,
    attr: str | None = None,
    template_source: str | None = None,
    model: str | None = None,
    thinking: str | None = None,
    tier: str | None = None,
    parameters: dict[str, Any] | None = None,
    budget_seconds: int | None = None,
    timeouts: dict[str, int | dict[str, Any]] | None = None,
    now: datetime | None = None,
) -> Bundle:
    """A target's actor bundle, revised: any of its prompt, model, thinking, tier, parameters, budget
    and timeouts. The prompt is checked against the inputs the target's rule passes it."""
    if not note.strip():
        raise BundleError(["a revision says why it was made: give a note"])
    if tier is not None and tier not in MODEL_TIERS:
        raise BundleError([f"tier must be one of {MODEL_TIERS}"])

    def _timeout_duration(value: Any) -> dict[str, Any]:
        seconds = value["seconds"] if isinstance(value, dict) and "seconds" in value else value
        if not isinstance(seconds, (int, float)) or seconds < 0:
            raise BundleError([f"timeout must be a non-negative duration, got {value!r}"])
        return {"kind": "duration", "seconds": int(seconds)}

    def change(target_data: dict[str, Any], actor: dict[str, Any], layer: Callable[[str], str]) -> None:
        if (model is not None or thinking is not None) and any(
            len(binding["path"]) == 2
            and binding["path"][1] == "model"
            and target_data["attr"][binding["path"][0]] is actor
            for binding in target_data.get("param_bindings", ())
        ):
            raise BundleError(["use the job's Dynamic parameters to change a declared model or effort"])
        if template_source is not None:
            actor["template"] = {**actor["template"], "digest": layer(template_source)}
        if model is not None:
            existing = actor["model"]
            actor["model"] = {
                **model_ref(
                    model,
                    thinking=existing.get("thinking"),
                    parameters=existing.get("parameters"),
                    tier=existing.get("tier"),
                ),
            }
        if thinking is not None:
            actor["model"] = {**actor["model"], "thinking": thinking}
        if tier is not None:
            actor["model"] = {**actor["model"], "tier": tier}
        if parameters is not None:
            actor["model"] = {**actor["model"], "parameters": dict(parameters)}
        if budget_seconds is not None:
            actor["budget"] = {"kind": "budget", "elapsed": {"kind": "duration", "seconds": int(budget_seconds)}}
        if timeouts is not None:
            actor["timeouts"] = {tool: _timeout_duration(value) for tool, value in timeouts.items()}

    return _revise(instance, group_name, target, "actor_bundle", change, note, now, attr=attr)
