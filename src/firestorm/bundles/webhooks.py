"""Bind ingress declarations to a single project and a pinned Starlark rule."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from firestorm.bundles.manifest import Bundle, BundleError, read
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.bundles.stormfile import WEBHOOK_SOURCE_KIND, valid_key
from firestorm.plugins.agent import HOST_ONLY_ENV
from firestorm.plugins.protocol import HostAccess

_SECRET = re.compile(r"<SECRET:(env:[A-Za-z_][A-Za-z0-9_]*|1password:op://[^>\r\n]+)>")


@dataclass(frozen=True)
class WebhookBinding:
    project: str
    forge: str
    source: str
    manifest_id: str
    credential: str
    verify: str


def webhook_path(project: str, name: str) -> str:
    return f"/api/webhooks/{project}/{name}"


def bind_webhook(target: dict[str, Any], trigger: dict[str, Any], manifest_id: str) -> WebhookBinding:
    """Use the same narrow completion-only contract at build and delivery time."""
    if trigger.get("on") != []:
        raise ValueError("source.webhook supplies its own trigger; omit on")
    repo = target["attr"].get("repo")
    if not isinstance(repo, dict) or repo.get("kind") != "git_repo" or not repo.get("forge") or not repo.get("repo"):
        raise ValueError("a webhook target needs a concrete repo")
    if not target.get("implementation") or any(
        target.get(field) for field in ("adapter", "template", "roles", "resources", "attachments", "actions")
    ):
        raise ValueError("a webhook requires a completion-only rule implementation, not an adapter or actor")
    if target.get("param_bindings"):
        raise ValueError("webhook targets do not have a runtime parameter store")
    source = trigger["source"]
    project, forge, name = repo["repo"], repo["forge"].rstrip("/"), source.get("name")
    if not valid_key(name) or source.get("path") != webhook_path(project, name):
        raise ValueError("a webhook path must name the target's repository and the declared source")
    verify = source.get("verify")
    if verify not in ("hmac_sha256", "bearer"):
        raise ValueError("a webhook source must verify hmac_sha256 or bearer")
    secret = source.get("secret_ref")
    match = _SECRET.fullmatch(secret) if isinstance(secret, str) else None
    if match is None or match[1].removeprefix("env:") in HOST_ONLY_ENV:
        raise ValueError("a webhook credential needs a dedicated env_secret or onepassword reference")
    return WebhookBinding(project, forge, name, manifest_id, match[1].removeprefix("1password:"), verify)


_HINT_ACTIONS = frozenset({"trigger_watch", "wake_pr_owner"})
_INGRESS_ACCESS = HostAccess(frozenset({"queue_ingress_hint"}), holds=lambda _: False)


def check_webhook_graph(graph: RuleGraph) -> None:
    """Ingress has only local hint authority, even on branches the delivery won't take."""
    if graph.arity != 2:
        raise ValueError(f"{graph.name}: a webhook graph takes the signed event and bound attributes")
    graph.analysis.check(_INGRESS_ACCESS)


def evaluate_webhook_graph(
    graph: RuleGraph,
    event: dict[str, Any],
    attrs: dict[str, Any],
) -> tuple[Any, list[dict[str, Any]]]:
    check_webhook_graph(graph)
    plan, path = graph.evaluate([event, attrs], [])  # Receipt JSON is data, never a Starlark record.
    if not isinstance(plan, dict) or plan.keys() != {"completion", "hints"} or not isinstance(plan["hints"], list):
        raise ValueError("a webhook graph must return one completion and a list of hints")
    for hint in plan["hints"]:
        action = hint.get("action") if isinstance(hint, dict) else None
        if not isinstance(action, str) or action not in _HINT_ACTIONS:
            raise ValueError("a webhook graph can return only watch hints")
        handoff = graph.resolve_handoff(path[-1], action, f"ingress_{action}")
        if hint.keys() - {"action"} != set(handoff.signature.inputs):
            raise ValueError(f"a webhook graph returned invalid fields for {action}")
    return plan["completion"], plan["hints"]


def read_pinned_bundle(instance: Path, manifest_id: str) -> Bundle:
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", manifest_id):
        raise BundleError(["invalid webhook manifest id"])
    bundle = read(instance / "bundles" / manifest_id.removeprefix("sha256:"))
    if bundle.manifest_id != manifest_id:
        raise BundleError(["webhook manifest id does not match the installed bundle"])
    return bundle


def find_webhook(
    bundle: Bundle,
    *,
    project: str,
    forge: str,
    name: str,
) -> tuple[WebhookBinding, dict[str, Any]] | None:
    """Resolve only the declaration for this exact repository, forge and source."""
    expected_path = webhook_path(project, name)
    for flowset in bundle.manifest["flowsets"]:
        targets = {target["name"]: target for target in flowset["flows"]}
        for trigger in flowset["triggers"]:
            source = trigger["source"]
            if source.get("kind") != WEBHOOK_SOURCE_KIND or source.get("path") != expected_path:
                continue
            target = targets[trigger["target"]]
            bound = bind_webhook(target, trigger, bundle.manifest_id)
            if (bound.project, bound.forge, bound.source) == (project, forge, name):
                return bound, target
    return None
