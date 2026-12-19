"""Resolve applied Stormfile targets and bind the host capabilities they declare."""

from __future__ import annotations

import copy
import json
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from firestorm.bundles import params
from firestorm.bundles.manifest import Bundle, BundleError, read
from firestorm.bundles.stormfile import PRELUDE, function_parts
from firestorm.statechart import StateChart
from firestorm.watch.chit import ChitFrontier
from firestorm.watch.config import (
    CHIT,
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
from firestorm.watch.sources import EventSource, ForgejoPulls, MiddenFlakes, SinbinEntries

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

# This reserved machine name opts the catch_up slot into the phased host protocol.
CATCH_UP_V2 = "catch_up_v2"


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
        try:
            manifest_id = json.loads(pointer.read_text())["manifest_id"]
        except FileNotFoundError:
            continue  # Reconciliation can retire a pointer after the glob.
        if manifest_id not in seen:
            seen.add(manifest_id)
            try:
                bundles.append(read(store / manifest_id.removeprefix("sha256:")))
            except (BundleError, OSError, KeyError, ValueError):
                continue  # A bundle that cannot be read shows no one a mirror.
    return bundles


def active_flowsets(instance: Path) -> Iterator[tuple[Bundle, dict[str, Any]]]:
    """Yield only each pointer's own flowset, not siblings pinned incidentally by its bundle."""
    store = instance / "bundles"
    loaded: dict[str, Bundle | None] = {}
    for pointer in sorted((store / "active").glob("*.json")):
        try:
            manifest_id = json.loads(pointer.read_text())["manifest_id"]
        except (OSError, KeyError, TypeError, ValueError):
            continue
        if not isinstance(manifest_id, str):
            continue
        if manifest_id not in loaded:
            try:
                loaded[manifest_id] = read(store / manifest_id.removeprefix("sha256:"))
            except (BundleError, OSError, KeyError, ValueError):
                loaded[manifest_id] = None
        if (bundle := loaded[manifest_id]) is not None and bundle.manifest_id == manifest_id:
            for flowset in bundle.manifest["flowsets"]:
                if flowset["name"] == pointer.stem:
                    yield bundle, flowset
                    break


@dataclass(frozen=True)
class Resolved:
    """A job's target in an applied bundle: `bundle` holds it under the job's name."""

    manifest_id: str
    bundle: Bundle
    target: dict[str, Any]
    targets: dict[str, dict[str, Any]]
    triggers: list[dict[str, Any]]
    #: Effective overrides on this target, suitable for pinning alongside the immutable manifest ID.
    param_values: dict[str, Any] = field(default_factory=dict)

    def param_states(self, overrides: dict[str, Any]) -> dict[str, Any]:
        schemas = self.bundle.manifest.get("params", {})
        if not schemas:
            return params.states({}, overrides)
        return params.states(
            {
                binding["name"]: schemas[binding["name"]]
                for target in self._param_targets()
                for binding in target.get("param_bindings", ())
            },
            overrides,
        )

    def _param_targets(self) -> Iterator[dict[str, Any]]:
        """The job and its dependencies, not unrelated jobs from the same flowset."""
        pending = [self.target]
        visited = set()
        while pending:
            target = pending.pop()
            if target["name"] in visited:
                continue
            visited.add(target["name"])
            yield target
            for value in target["attr"].values():
                if isinstance(value, dict) and value.keys() == {"ref"}:
                    ref = value["ref"]
                    if isinstance(ref, str) and ref in self.targets:
                        pending.append(self.targets[ref])

    def advisory_slots(self, config: WatchConfig) -> tuple[str, int, int] | None:
        """Identify a declared bounded parameter that only changes this job's worker slots."""
        if config.interactive:
            return None
        holder = self.target
        if config.kind == SUPERVISE and adapter(holder) == "prime":
            ref = (holder["attr"].get("minion_ref") or {}).get("ref")
            holder = self.targets.get(ref)
        elif (config.kind, adapter(holder)) not in {(REVIEW, "review"), (MEND, "mend"), (LEDGER, "mend")}:
            return None
        if holder is None or holder["attr"].get("slots") != config.slots:
            return None
        manifest = self.bundle.manifest
        for binding in holder.get("param_bindings", ()):
            name = binding["name"]
            if binding["path"] != ["slots"] or name not in manifest.get("bounded_params", ()):
                continue
            if any(
                other["name"] == name and (target is not holder or other["path"] != ["slots"])
                for target in self._param_targets()
                for other in target.get("param_bindings", ())
            ):
                continue
            schema = manifest["params"][name]
            low, high = schema["min"], schema["max"]
            if schema["kind"] == "int" and type(low) is int and type(high) is int and 1 <= low < high:
                return name, low, high
        return None

    def with_overrides(self, overrides: dict[str, Any] | None) -> Resolved:
        if not overrides or not self.bundle.manifest.get("params"):
            return self
        values = {
            name: state["effective"]
            for name, state in self.param_states(overrides).items()
            if state["override"] and state["schema"]
        }
        if not values:
            return self
        bundle = Bundle(manifest=copy.deepcopy(self.bundle.manifest), layers=self.bundle.layers)
        targets, triggers = _targets(bundle)
        target = targets[self.target["name"]]
        declared = {binding["name"] for binding in target.get("param_bindings", ())}
        pinned = {name: value for name, value in values.items() if name in declared}
        applied = Resolved(self.manifest_id, bundle, target, targets, triggers, param_values=pinned)
        for holder in applied._param_targets():
            apply_param_values(holder, bundle.manifest["params"], values)
        return applied


def apply_param_values(target: dict[str, Any], schemas: dict[str, Any], values: dict[str, Any]) -> None:
    """Materialize effective values into a private target copy, using only its compiled paths."""
    for binding in target.get("param_bindings", ()):
        name = binding["name"]
        if name not in values:
            continue
        schema = schemas[name]
        value = params.validate(schema, values[name])
        *parents, key = binding["path"]
        owner = target["attr"]
        for part in parents:
            owner = owner[part]
        if schema["kind"] == "model":
            provider, model = value["ref"].split("/", 1)
            value = {**owner[key], "provider": provider, "model": model, "thinking": value["thinking"]}
        owner[key] = value


def _targets(bundle: Bundle) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    targets, triggers = {}, []
    for flowset in bundle.manifest["flowsets"]:
        targets.update({flow["name"]: flow for flow in flowset["flows"]})
        triggers.extend(flowset["triggers"])
    return targets, triggers


def _instantiate(
    bundle: Bundle,
    template: dict[str, Any],
    job_id: str,
    title: str | None,
    minions: tuple[str, ...] | None,
    project_repo: dict[str, Any] | None = None,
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
        # Retain declared authority before binding a global template to a project.
        storm["declared_scope"] = target_scope(template)
        if title:
            storm["attr"]["title"] = title
        if project_repo is not None and storm["attr"].get("repo") is None:
            storm["attr"]["repo"] = dict(project_repo)
        capacity = manifest.get("invocations", {}).get(job_id, {})
        if "allocation" in capacity:
            storm["attr"]["allocation"] = capacity["allocation"]
        attachments = storm.get("attachments", _LEGACY_ATTACHMENTS if adapter(storm) == "prime" else {})
        for attachment, minion in attachments.items():
            if minions is not None and minion not in minions:
                storm["attr"][attachment] = None
        if project_repo is not None:
            # Bind the target repository onto any repo-parameterized referenced minions.
            seen_refs: set[str] = set()
            queue = [
                value["ref"]
                for value in storm["attr"].values()
                if isinstance(value, dict) and isinstance(value.get("ref"), str)
            ]
            while queue:
                ref_name = queue.pop(0)
                if ref_name in seen_refs or ref_name not in flows:
                    continue
                seen_refs.add(ref_name)
                ref_flow = flows[ref_name]
                if "repo" in ref_flow["attr"] and ref_flow["attr"].get("repo") is None:
                    ref_flow["attr"]["repo"] = dict(project_repo)
                for value in ref_flow["attr"].values():
                    if isinstance(value, dict) and isinstance(value.get("ref"), str):
                        queue.append(value["ref"])
        tasks = (storm["attr"].get("minion_ref") or {}).get("ref")
        if tasks in flows:
            attributes = flows[tasks]["attr"]
            if not attributes.get("branch_prefix"):
                prefix = storm["attr"].get("branch_prefix", "arrdem/{job}-")
                attributes["branch_prefix"] = prefix.replace("{job}", job_id)
            attributes.update({key: capacity[key] for key in ("slots", "max_open") if key in capacity})
    return Bundle(manifest=manifest, layers=bundle.layers)


def _repo_key(repository: tuple[str, str] | None) -> tuple[str, str] | None:
    if repository is None:
        return None
    forge, repo = repository
    return forge.rstrip("/"), repo


def target_scope(target: dict[str, Any] | None) -> tuple[str, str] | None:
    """Declared (forge, repo), not a global template's instantiated project."""
    if target is None:
        return None
    if "declared_scope" in target:
        scope = target["declared_scope"]
        return tuple(scope) if scope is not None else None
    return _target_repo_key(target)


def _target_repo_key(target: dict[str, Any]) -> tuple[str, str] | None:
    repo = target.get("attr", {}).get("repo")
    if not isinstance(repo, dict) or not repo.get("repo"):
        return None
    return str(repo.get("forge") or "").rstrip("/"), str(repo["repo"])


def resolve(
    instance: Path,
    job_id: str,
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    repository: tuple[str, str] | None = None,
    project_repo: dict[str, Any] | None = None,
    template: str | None = None,
    project_default: bool = False,
    invoke: bool = False,
    overrides: dict[str, Any] | None = None,
) -> Resolved | None:
    """The job's target in the instance's applied bundles, or None if none declares it.

    Repo-scoped targets only match when `repository` matches their declared `(forge, repo)`.
    Global templates (where `attr.repo` is None) match when explicitly requested by `template`
    name and bind `project_repo` onto the instantiated flow and its referenced minions.
    `overrides` is the active SQLite snapshot for this job, never a change to an applied bundle.
    """
    wanted = _repo_key(repository)
    global_match: tuple[Bundle, dict[str, Any], dict[str, dict[str, Any]], list[dict[str, Any]]] | None = None
    for bundle in active_bundles(instance):
        targets, triggers = _targets(bundle)

        def matches_repo(target: dict[str, Any]) -> bool:
            target_repo = _target_repo_key(target)
            if target_repo is None:
                return False
            return wanted is not None and target_repo == wanted

        def is_global_template(target: dict[str, Any]) -> bool:
            return is_template(target) and _target_repo_key(target) is None

        target = targets.get(job_id)
        if target and (template is None or template == job_id):
            target_repo = _target_repo_key(target)
            if (target_repo is None and wanted is None) or (
                target_repo is not None and (wanted is None or target_repo == wanted)
            ):
                capacity = bundle.manifest.get("invocations", {}).get(job_id)
                if is_template(target) and capacity:
                    invoked = _instantiate(bundle, target, job_id, title, minions, project_repo=project_repo)
                    targets, triggers = _targets(invoked)
                    return Resolved(bundle.manifest_id, invoked, targets[job_id], targets, triggers).with_overrides(
                        overrides
                    )
                return Resolved(bundle.manifest_id, bundle, target, targets, triggers).with_overrides(overrides)
        primes = [
            candidate
            for candidate in targets.values()
            if is_template(candidate)
            and matches_repo(candidate)
            and (template is None or candidate["name"] == template)
        ]
        if project_default and primes:
            return Resolved(bundle.manifest_id, bundle, primes[0], targets, triggers).with_overrides(overrides)
        if (invoke or template is not None) and primes:
            invoked = _instantiate(bundle, primes[0], job_id, title, minions, project_repo=project_repo)
            targets, triggers = _targets(invoked)
            return Resolved(bundle.manifest_id, invoked, targets[job_id], targets, triggers).with_overrides(overrides)
        if global_match is None and template is not None and wanted is not None:
            for candidate in targets.values():
                if is_global_template(candidate) and candidate["name"] == template:
                    global_match = (bundle, candidate, targets, triggers)
                    break
    if global_match is not None:
        bundle, candidate, _, _ = global_match
        invoked = _instantiate(bundle, candidate, job_id, title, minions, project_repo=project_repo)
        targets, triggers = _targets(invoked)
        return Resolved(bundle.manifest_id, invoked, targets[job_id], targets, triggers).with_overrides(overrides)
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
        "mailbox": {
            key: actor[key]
            for key in ("name", "accepts", "send_to", "max_queue_depth", "max_outbound_parked")
            if key in actor
        },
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


def available_templates(instance: Path, *, repository: tuple[str, str] | None = None) -> list[dict[str, Any]]:
    """Every prime template invocable for `repository`: repo-scoped templates matching it, plus
    global templates (with `repo = None`) that can be bound to any repository."""
    wanted = _repo_key(repository)
    found: list[dict[str, Any]] = []
    seen: set[str] = set()
    for bundle in active_bundles(instance):
        targets, _ = _targets(bundle)
        for flow in targets.values():
            if not is_template(flow) or adapter(flow) != "prime":
                continue
            target_repo = _target_repo_key(flow)
            if target_repo is not None:
                if wanted is None or target_repo != wanted:
                    continue
                scope = "repo"
            else:
                scope = "global"
            if flow["name"] in seen:
                continue
            seen.add(flow["name"])
            found.append({"name": flow["name"], "scope": scope, "manifest_id": bundle.manifest_id})
    return found


def job_binding(
    instance: Path,
    job_id: str,
    roles: tuple[str, ...],
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    repository: tuple[str, str] | None = None,
    project_repo: dict[str, Any] | None = None,
    interactive: bool = False,
    template: str | None = None,
    project_default: bool = False,
    invoke: bool = False,
    resolved: Resolved | None = None,
    overrides: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    """What the job binds from its applied target: each of `roles` it declares an actor for, and the paths
    its mounts make readable. None when no applied bundle declares the job."""
    found = resolved or resolve(
        instance,
        job_id,
        title=title,
        minions=minions,
        repository=repository,
        project_repo=project_repo,
        template=template,
        project_default=project_default,
        invoke=invoke,
        overrides=overrides,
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
        "workflow": attributes.get("workflow")
        or (found.target.get("implementation") if not adapter(found.target) else None),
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
            visible_follow_up_hold=attributes.get("visible_follow_up_hold", False),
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
            max_repairs=attributes.get("max_repairs"),
            auto_merge_bases=tuple(attributes.get("auto_merge_bases", config.auto_merge_bases)),
            auto_rebase_bases=tuple(attributes.get("auto_rebase_bases", config.auto_rebase_bases)),
            auto_merge_method=attributes.get("auto_merge_method", config.auto_merge_method),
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


def applied_job_settings(
    instance: Path | None, config: WatchConfig, *, overrides: dict[str, Any] | None = None
) -> WatchConfig:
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
        overrides=overrides,
    )
    return applied_config(config, found) if found else config


# Chit remains a read-only source job, not a standing Stormfile trigger.
_TRIGGER_KINDS = {ForgejoPulls.kind: REVIEW, MiddenFlakes.kind: MEND, SinbinEntries.kind: LEDGER}


def bind_event_source(kind: str, work: Any) -> EventSource[Any] | None:
    """Adapt the job's already-bound clients; poll arguments follow the latest settings."""
    if kind == REVIEW:
        return ForgejoPulls(work.forgejo)
    if kind == MEND:
        return MiddenFlakes(work.items, lambda: work.config.trusted_ref)
    if kind == LEDGER:
        return SinbinEntries(work.items, lambda: work.config.trusted_ref)
    if kind == CHIT:
        return ChitFrontier(work.chit, lambda: work.config)
    return None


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
        settings = replace(settings, author_name=identity.get("name") or "", author_email=identity.get("email") or "")
    webhook_events = tuple(
        sorted({name for event in trigger["on"] if event["kind"] == "webhook" for name in event["events"]})
    )
    return replace(settings, interval_seconds=every, trigger_bound=True, webhook_events=webhook_events)


def standing_targets(
    instance: Path, *, job_id: str | None = None, overrides: dict[str, Any] | None = None
) -> dict[str, tuple[WatchConfig, Resolved]]:
    """The standing jobs registered by applied triggers. An override snapshot is for `job_id` only."""
    jobs = {}
    for bundle in active_bundles(instance):
        targets, triggers = _targets(bundle)
        for trigger in triggers:
            name = trigger["target"]
            if name in jobs or (job_id is not None and name != job_id):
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
            if name == job_id:
                found = found.with_overrides(overrides)
            jobs[name] = applied_config(config, found), found
    return jobs


def standing_target_for_job(
    instance: Path | None, job_id: str, job: dict[str, Any], *, overrides: dict[str, Any] | None = None,
) -> tuple[WatchConfig, Resolved] | None:
    """Bind a standing target only to a job for the same repository and forge."""
    direct = standing_targets(instance, job_id=job_id, overrides=overrides).get(job_id) if instance else None
    if direct and direct[0].repo == job.get("tracker", "").partition(":")[2] and (
        not job.get("project_forge") or job["project_forge"] == direct[0].forgejo_url
    ):
        return direct
    return None


def standing_job_settings(
    direct: tuple[WatchConfig, Resolved], saved: dict[str, Any] | None,
) -> WatchConfig:
    """Combine an applied standing target with saved operator execution and scope controls."""
    applied, found = direct
    if not saved or saved["kind"] != applied.kind:
        return applied
    current = validate_source(applied.id, saved["kind"], saved["options"])
    policy = applied.policy
    existing = current.policy
    if applied.kind == REVIEW:
        policy = replace(
            policy,
            min_pr=existing.min_pr,
            only_pulls=existing.only_pulls,
            max_age_seconds=existing.max_age_seconds,
            exclude_labels=tuple(dict.fromkeys([*policy.exclude_labels, *existing.exclude_labels])),
            max_attempts=existing.max_attempts,
            redispatch_after_seconds=existing.redispatch_after_seconds,
            redispatch_backoff_cap_seconds=existing.redispatch_backoff_cap_seconds,
        )
    elif applied.kind in (MEND, LEDGER):
        policy = replace(
            policy,
            branch_prefix=policy.branch_prefix if found.target["attr"].get("branch_prefix") else existing.branch_prefix,
            labels=existing.labels,
            only_spans=existing.only_spans,
            exclude_labels=existing.exclude_labels,
            min_age_seconds=existing.min_age_seconds,
            max_attempts=existing.max_attempts,
            redispatch_after_seconds=existing.redispatch_after_seconds,
            redispatch_backoff_cap_seconds=existing.redispatch_backoff_cap_seconds,
        )
    return replace(
        applied,
        policy=policy,
        enabled=current.enabled,
        dry_run=applied.dry_run or current.dry_run,
        agent_token=current.agent_token,
        max_nudges=current.max_nudges,
        runner_secrets=current.runner_secrets,
        readable_paths=current.readable_paths,
    )


def applied_chart(bundle: Bundle, reference: dict[str, str]) -> StateChart:
    """Compile one of the bundle's verified machines from its pinned source and libraries."""
    label, name = function_parts(reference)
    sources = {key: bundle.layers[layer] for key, layer in bundle.manifest["modules"].items()}
    return StateChart.from_source(
        sources[label],
        name,
        filename=label,
        modules=sources,
        prelude=bundle.layers[bundle.manifest["prelude"]] if "prelude" in bundle.manifest else PRELUDE,
        chart_prelude=bundle.layers[bundle.manifest["machine_prelude"]] if "machine_prelude" in bundle.manifest else None,
    )


def review_turn_slot(phase: str, turn: StateChart | None, baseline: StateChart | None) -> str:
    """Select the same review stage for live intake and recorded decision replay."""
    if phase in {"review_offer", "review_offer_grant"} or turn is None:
        return "turn"
    if turn.entries == ("admit_offer",) or (
        baseline is not None
        and baseline.arity == 3
        and (turn.name, turn.digest) == (baseline.name, baseline.digest)
    ):
        return "turn_baseline"
    return "turn"


def active_manifest(instance: Path) -> str | None:
    """Which bundles the instance points at now: what a bound job compares to notice a new revision."""
    pointers = []
    for pointer in sorted((instance / "bundles" / "active").glob("*.json")):
        try:
            pointers.append(f"{pointer.name}:{pointer.read_text().strip()}")
        except FileNotFoundError:
            continue  # Reconciliation can retire a pointer after the glob.
    return ",".join(pointers) or None
