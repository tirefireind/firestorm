"""Resolve applied Stormfile targets and bind the host capabilities they declare."""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from firestorm.bundles.manifest import Bundle, BundleError, read
from firestorm.bundles.stormfile import PRELUDE, function_parts
from firestorm.statechart import StateChart
from firestorm.watch.config import (
    LEDGER,
    MEND,
    REVIEW,
    SUPERVISE,
    RebasePolicy,
    WatchConfig,
    supervisor_allocation,
    validate_source,
)
from firestorm.watch.efficacy import Thresholds
from firestorm.watch.mend_policy import MEND_BRANCH_PREFIX

#: Each rule's roles, and where in its target each role's actor bundle is: an attr, or a Ref'd target's attr.
_LEGACY_ROLES: dict[str, dict[str, tuple[str, ...]]] = {
    "prime": {
        "supervisor": ("head",),
        "mender": ("minion_ref", "mender"),
        "watchdog": ("watchdog_ref", "auditor"),
        "resolver": ("rebase_ref", "resolver"),
    },
    "review_minion": {"critic": ("critic",)},
    "mend_minion": {"mender": ("mender",)},
    "rebase_minion": {"resolver": ("resolver",)},
    "watchdog_minion": {"watchdog": ("auditor",)},
}
#: A prime's Ref attrs, and the minion a storm must have attached for each to stand.
_LEGACY_ATTACHMENTS = {"minion_ref": "mend", "rebase_ref": "rebase"}


def adapter(target: dict[str, Any]) -> str | None:
    """The host capability selected by a rule. Read manifests written before capability declarations."""
    if "adapter" in target or "roles" in target:
        return target.get("adapter")
    return {
        "review_minion": "review",
        "mend_minion": "mend",
        "rebase_minion": "rebase",
        "watchdog_minion": "watchdog",
        "prime": "prime",
    }.get(target["rule"])


def is_template(target: dict[str, Any]) -> bool:
    return target.get("template", adapter(target) == "prime")


def active_bundles(instance: Path) -> list[Bundle]:
    """Every bundle the instance's flowsets point at, oldest pointer first."""
    store = instance / "bundles"
    bundles, seen = [], set()
    for pointer in sorted((store / "active").glob("*.json")):
        manifest_id = json.loads(pointer.read_text())["manifest_id"]
        if manifest_id not in seen:
            seen.add(manifest_id)
            try:
                bundles.append(read(store / manifest_id.removeprefix("sha256:")))
            except (BundleError, OSError, KeyError, ValueError):
                continue  # A bundle that cannot be read shows no one a mirror.
    return bundles


@dataclass(frozen=True)
class Resolved:
    """A job's target in an applied bundle: `bundle` holds it under the job's name."""

    manifest_id: str
    bundle: Bundle
    target: dict[str, Any]
    targets: dict[str, dict[str, Any]]
    triggers: list[dict[str, Any]]


def _targets(bundle: Bundle) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    targets, triggers = {}, []
    for flowset in bundle.manifest["flowsets"]:
        targets.update({flow["name"]: flow for flow in flowset["flows"]})
        triggers.extend(flowset["triggers"])
    return targets, triggers


def _instantiate(
    bundle: Bundle, template: dict[str, Any], job_id: str, title: str | None, minions: tuple[str, ...] | None
) -> Bundle:
    """The bundle with `template` invoked as the storm `job_id`, in place of the template."""
    manifest = copy.deepcopy(bundle.manifest)
    for flowset in manifest["flowsets"]:
        flows = {flow["name"]: flow for flow in flowset["flows"]}
        if template["name"] not in flows:
            continue
        storm = flows[template["name"]]
        storm["name"] = job_id
        storm["invoked_from"] = template["name"]
        if title:
            storm["attr"]["title"] = title
        capacity = manifest.get("invocations", {}).get(job_id, {})
        if "allocation" in capacity:
            storm["attr"]["allocation"] = capacity["allocation"]
        attachments = storm.get("attachments", _LEGACY_ATTACHMENTS if adapter(storm) == "prime" else {})
        for field, minion in attachments.items():
            if minions is not None and minion not in minions:
                storm["attr"][field] = None
        tasks = (storm["attr"].get("minion_ref") or {}).get("ref")
        if tasks in flows:
            attributes = flows[tasks]["attr"]
            if not attributes.get("branch_prefix"):
                prefix = storm["attr"].get("branch_prefix", "arrdem/{job}-")
                attributes["branch_prefix"] = prefix.replace("{job}", job_id)
            attributes.update({key: capacity[key] for key in ("slots", "max_open") if key in capacity})
    return Bundle(manifest=manifest, layers=bundle.layers)


def resolve(
    instance: Path,
    job_id: str,
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    repository: tuple[str, str] | None = None,
    template: str | None = None,
    project_default: bool = False,
    invoke: bool = False,
) -> Resolved | None:
    """The job's target in the instance's applied bundles, or None if none declares it."""
    for bundle in active_bundles(instance):
        targets, triggers = _targets(bundle)

        def matches(target: dict[str, Any]) -> bool:
            repo = target["attr"].get("repo") or {}
            return repository is None or (repo.get("forge"), repo.get("repo")) == repository

        target = targets.get(job_id)
        if target and matches(target) and (template is None or template == job_id):
            capacity = bundle.manifest.get("invocations", {}).get(job_id)
            if is_template(target) and capacity:
                invoked = _instantiate(bundle, target, job_id, title, minions)
                targets, triggers = _targets(invoked)
                return Resolved(bundle.manifest_id, invoked, targets[job_id], targets, triggers)
            return Resolved(bundle.manifest_id, bundle, target, targets, triggers)
        primes = [
            candidate
            for candidate in targets.values()
            if is_template(candidate)
            and matches(candidate)
            and (template is None or candidate["name"] == template)
        ]
        if project_default and primes:
            return Resolved(bundle.manifest_id, bundle, primes[0], targets, triggers)
        if (invoke or template is not None) and primes:
            invoked = _instantiate(bundle, primes[0], job_id, title, minions)
            targets, triggers = _targets(invoked)
            return Resolved(bundle.manifest_id, invoked, targets[job_id], targets, triggers)
    return None


def actor_settings(actor: dict[str, Any], layers: dict[str, str]) -> dict[str, Any]:
    """An actor bundle in the shape a role's persona has: its model, prompt and limits."""
    model, budget = actor["model"], actor.get("budget") or {}
    elapsed = (budget.get("elapsed") or {}).get("seconds")
    template = actor["template"]
    persona = {
        "provider": model["provider"],
        "model": model["model"],
        "thinking": model.get("thinking") or "off",
        "parameters": dict(model.get("parameters") or {}),
        "template": template["path"],
        "budget": {"max_elapsed_seconds": elapsed} if elapsed else {},
        **({"tier": model["tier"]} if model.get("tier") else {}),
        **({"secret_env": actor["env"]} if actor.get("env") else {}),
    }
    return {
        "persona": persona,
        "template_source": layers.get(template.get("digest") or ""),
        "tool_timeouts": {
            tool: (value["seconds"] if isinstance(value, dict) else int(value))
            for tool, value in (actor.get("timeouts") or {}).items()
            if (isinstance(value, dict) and "seconds" in value) or isinstance(value, (int, float))
        },
    }


def _explicit_skills(actor: dict[str, Any], attributes: dict[str, Any]) -> tuple[Path, ...]:
    repo = attributes.get("repo") or {}
    skills = actor.get("skills") or []
    if any(skill["repo"] != repo.get("name") for skill in skills):
        raise BundleError(["explicit skills must be in the actor's checkout repository"])
    return tuple(dict.fromkeys(Path(skill["path"]) for skill in skills))


def job_binding(
    instance: Path,
    job_id: str,
    roles: tuple[str, ...],
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    repository: tuple[str, str] | None = None,
    interactive: bool = False,
    template: str | None = None,
    project_default: bool = False,
    invoke: bool = False,
    resolved: Resolved | None = None,
) -> dict[str, Any] | None:
    """What the job binds from its applied target: each of `roles` it declares an actor for, and the paths
    its mounts make readable. None when no applied bundle declares the job."""
    found = resolved or resolve(
        instance,
        job_id,
        title=title,
        minions=minions,
        repository=repository,
        template=template,
        project_default=project_default,
        invoke=invoke,
    )
    if found is None:
        return None
    bound: dict[str, dict[str, Any]] = {}
    bindings = found.target.get("roles", _LEGACY_ROLES.get(found.target["rule"], {}))
    for role, where in bindings.items():
        if role not in roles:
            continue
        holder: dict[str, Any] | None = found.target
        for step in where[:-1]:
            ref = (holder["attr"].get(step) or {}).get("ref") if holder else None
            holder = found.targets.get(ref) if ref else None
        actor = holder["attr"].get(where[-1]) if holder else None
        if isinstance(actor, dict) and actor.get("kind") == "actor_bundle":
            bound[role] = {
                **actor_settings(actor, found.bundle.layers),
                "inputs": tuple(holder["inputs"][where[-1]]),
                "skills": _explicit_skills(actor, holder["attr"]),
            }
    attributes = found.target["attr"]
    mounts = list(attributes.get("mounts") or [])
    identity = None
    if interactive:
        task_id = (attributes.get("minion_ref") or {}).get("ref")
        tasks = found.targets.get(task_id, {}).get("attr", {})
        identity = tasks.get("identity")
        mounts.extend(tasks.get("mounts") or [])
    rebase_target = (attributes.get("rebase_ref") or {}).get("ref")
    rebase = found.targets.get(rebase_target, {}).get("attr", {})
    return {
        "manifest_id": found.manifest_id,
        "resolved": found,
        "target": found.target,
        "bundle": found.bundle,
        "targets": found.targets,
        "workflow": attributes.get("workflow") or (found.target.get("implementation") if not adapter(found.target) else None),
        "roles": bound,
        "resolver_skills": _explicit_skills(rebase.get("resolver") or {}, rebase),
        "readable": [
            mount["path"] for mount in mounts if isinstance(mount, dict) and mount.get("kind") == "host_mount"
        ],
        "identity": identity,
    }


def credential_reference(token: str) -> str:
    source, reference = token.removeprefix("<SECRET:").removesuffix(">").split(":", 1)
    return f"env:{reference}" if source == "env" else reference


def _rebase_settings(attributes: dict[str, Any]) -> RebasePolicy | None:
    if not attributes:
        return None
    return RebasePolicy(
        automatic=True,
        sinbin_ledgers=tuple(attributes.get("sinbin_ledgers", ())),
        resolve_seconds=attributes["resolve_within"]["seconds"],
    )


def _mend_settings(config: WatchConfig, attributes: dict[str, Any]) -> WatchConfig:
    if not attributes:
        return config
    return replace(
        config,
        slots=attributes["slots"],
        policy=replace(
            config.policy,
            branch_prefix=attributes["branch_prefix"] or config.policy.branch_prefix,
            burnin_seconds=attributes["burnin"]["seconds"],
            max_pull_requests=attributes["max_pull_requests"],
            max_follow_ups=attributes["max_follow_ups"],
            max_open_pull_requests=attributes["max_open"] or None,
            hold_label=attributes["hold_label"],
            hold_seconds=(attributes.get("hold_lease") or {"seconds": config.policy.hold_seconds})["seconds"],
            verdict_wait_seconds=attributes["verdict_wait"]["seconds"],
        ),
        merge_mode=attributes.get("merge") or config.merge_mode,
    )


def applied_config(config: WatchConfig, found: Resolved) -> WatchConfig:
    """Overlay the applied target on settings for this invocation or standing source."""
    capability, attributes = adapter(found.target), found.target["attr"]

    def linked(field: str) -> dict[str, Any]:
        ref = (attributes.get(field) or {}).get("ref")
        return found.targets.get(ref, {}).get("attr", {})

    if config.kind == REVIEW and capability == "review":
        return replace(
            config,
            slots=attributes["slots"],
            dry_run=attributes.get("dry_run", config.dry_run) or config.dry_run,
            sign_reviews=attributes["sign"],
            policy=replace(
                config.policy,
                debounce_seconds=attributes["quiet"]["seconds"],
                hold_labels=tuple(attributes["hold_labels"]),
                hold_expires_seconds=attributes["hold_lease"]["seconds"],
                max_change_requests=attributes["max_change_requests"],
            ),
        )
    if config.kind in (MEND, LEDGER) and capability == "mend":
        return replace(_mend_settings(config, attributes), rebase=_rebase_settings(linked("rebase_ref")))
    if config.kind != SUPERVISE or capability != "prime":
        return config
    tasks, watchdog = linked("minion_ref"), linked("watchdog_ref")
    config = _mend_settings(config, tasks)
    allocation = attributes["allocation"]
    buckets = {"supervisor" if key == "prime" else key: value for key, value in allocation["buckets"].items()}
    return replace(
        config,
        allocation=supervisor_allocation({"tokens": allocation["tokens"], **buckets}, config.slots),
        rebase=_rebase_settings(linked("rebase_ref")),
        watchdog_authority=watchdog.get("authority", ""),
        watchdog_every_seconds=(watchdog.get("every") or {"seconds": config.watchdog_every_seconds})["seconds"],
        watchdog_thresholds=Thresholds(
            **{
                key: watchdog[key]
                for key in ("dry_spin_tasks", "dry_spin_hours", "max_idle_token_hours", "max_item_events")
                if key in watchdog
            }
        ),
    )


def applied_job_settings(instance: Path | None, config: WatchConfig) -> WatchConfig:
    """Return the configuration for the current applied target and existing invocation."""
    if instance is None or config.interactive:
        return config
    found = resolve(
        instance,
        config.id,
        title=config.title,
        minions=config.minions if config.kind == SUPERVISE else None,
        repository=(config.forgejo_url.rstrip("/"), config.repo),
        template=config.template,
        invoke=config.kind == SUPERVISE,
    )
    return applied_config(config, found) if found else config


_TRIGGER_KINDS = {"forgejo_pulls": REVIEW, "midden_flakes": MEND, "sinbin_entries": LEDGER}


def trigger_config(target: dict[str, Any], trigger: dict[str, Any]) -> WatchConfig:
    """Resolve a source declaration into transport settings for a standing target."""
    attributes, source = target["attr"], trigger["source"]
    repo = attributes["repo"]
    identity = attributes["identity"]
    if source["repo"] != repo["name"] or source.get("identity", identity["login"]) != identity["login"]:
        raise BundleError([f"{target['name']}: target and trigger must use the same repository and identity"])
    kind = _TRIGGER_KINDS[source["kind"]]
    every = min((event["every"]["seconds"] for event in trigger["on"] if event["kind"] == "timer"), default=0)
    options = {
        "forge": repo["forge"],
        "repo": repo["repo"],
        "clone": repo["clone"],
        "trusted_ref": repo["trusted_ref"],
        "login": identity["login"],
        "credential": credential_reference(identity["token"]),
        "role": "critic" if kind == REVIEW else "mender",
    }
    if kind == MEND:
        options.update(midden=source["url"], midden_credential=credential_reference(source["token"]))
    elif kind == LEDGER:
        options["ledger"] = source["path"]
    if kind in (MEND, LEDGER):
        options["repair"] = {"branch_prefix": MEND_BRANCH_PREFIX if kind == MEND else "firestorm/ledger-"}
    settings = validate_source(target["name"], kind, options)
    if kind == REVIEW:
        settings = replace(
            settings,
            policy=replace(
                settings.policy,
                active_within_seconds=(source.get("active_within") or {}).get("seconds"),
                exclude_labels=tuple(source["exclude_labels"]),
            ),
        )
    else:
        settings = replace(
            settings, author_name=identity.get("name") or "", author_email=identity.get("email") or ""
        )
    webhook_events = tuple(
        sorted({name for event in trigger["on"] if event["kind"] == "webhook" for name in event["events"]})
    )
    return replace(settings, interval_seconds=every, trigger_bound=True, webhook_events=webhook_events)


def standing_targets(instance: Path) -> dict[str, tuple[WatchConfig, Resolved]]:
    """The standing jobs registered by applied triggers, by their target name."""
    jobs = {}
    for bundle in active_bundles(instance):
        targets, triggers = _targets(bundle)
        for trigger in triggers:
            name = trigger["target"]
            if name in jobs:
                continue
            target = targets[name]
            if "adapter" not in target and "roles" not in target:
                continue
            if trigger["source"]["kind"] not in _TRIGGER_KINDS or not (
                adapter(target) in {"review", "mend"} or target.get("implementation")
            ):
                continue
            config = trigger_config(target, trigger)
            found = Resolved(bundle.manifest_id, bundle, target, targets, triggers)
            jobs[name] = applied_config(config, found), found
    return jobs


def applied_chart(bundle: Bundle, reference: dict[str, str]) -> StateChart:
    """Compile one of the bundle's verified machines from its pinned source and libraries."""
    label, name = function_parts(reference)
    sources = {key: bundle.layers[layer] for key, layer in bundle.manifest["modules"].items()}
    return StateChart.from_source(
        sources[label],
        name,
        filename=label,
        modules=sources,
        prelude=bundle.layers.get(bundle.manifest.get("prelude"), PRELUDE),
        chart_prelude=bundle.layers.get(bundle.manifest.get("machine_prelude")),
    )


def active_manifest(instance: Path) -> str | None:
    """Which bundles the instance points at now: what a bound job compares to notice a new revision."""
    pointers = sorted((instance / "bundles" / "active").glob("*.json"))
    return ",".join(pointer.read_text().strip() for pointer in pointers) or None
