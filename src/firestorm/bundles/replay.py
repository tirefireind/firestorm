"""$0 shadow evaluation of candidate policy against recorded, immutable observations.

This is a trusted-local-director interface: the source path is a local Stormfile, evaluated
by the same hermetic Starlark builder as `check`. It never installs a bundle, resolves secrets,
constructs a watch service, fetches forge facts, or executes an actor/effect. SQLite is opened
read-only, with no migrations. Old traces without snapshots are reported as unavailable.

Each observation is evaluated independently against candidate code/machines using its recorded
facts and effective policy/prior_state. This is not a simulation of counterfactual candidate
attribute tunings or evolving state: one candidate result never becomes the next input.
"""

from __future__ import annotations

import json
import re
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from firestorm._queries import Queries as ConsoleQueries
from firestorm._watch_queries import Queries

from firestorm.bundles.binding import CATCH_UP_V2, adapter, applied_chart, target_scope
from firestorm.bundles.follow import SupervisorFollow, conflict_phase
from firestorm.bundles.manifest import Bundle, build_stormfile
from firestorm.connections import read_only
from firestorm.projects import describe
from firestorm.statechart import StateChart, validate_turn_result
from firestorm.watch.commands import _project_repo_spec
from firestorm.watch.mend_policy import EXECUTION_ENTRIES, evaluate_execution

CATEGORIES = ("unchanged", "newly_dispatched", "newly_suppressed", "outcome_changed")
SAMPLE_LIMIT = 10
_WINDOW = re.compile(r"([0-9]+(?:\.[0-9]+)?)(s|m|h|d|w)")


def parse_since(since: str, *, now: datetime | None = None) -> datetime:
    """A positive relative window (24h, 7d), or an aware ISO-8601 lower bound."""
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        raise ValueError("replay clock must be timezone-aware")
    match = _WINDOW.fullmatch(since)
    try:
        if match:
            seconds = float(match[1]) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[match[2]]
            if seconds <= 0:
                raise ValueError("window must be positive")
            cutoff = now - timedelta(seconds=seconds)
        else:
            cutoff = datetime.fromisoformat(since.replace("Z", "+00:00"))
            if cutoff.tzinfo is None:
                raise ValueError("timestamp must include a timezone")
    except (ValueError, OverflowError) as exc:
        raise ValueError("--since must be a positive window like 24h/7d or a timezone-aware ISO timestamp") from exc
    return cutoff.astimezone(timezone.utc)


def _decisions(bundle: Bundle) -> tuple[
    dict[tuple[tuple[str, str] | None, str, str], StateChart | SupervisorFollow],
    set[tuple[tuple[str, str] | None, str]],
]:
    """Bind by declared repository scope, target and slot, never a reusable machine symbol.

    As in WatchService.bind, a prime's turn policy belongs to its referenced task
    minion. That minion may also be bound directly under its own target name.
    """
    targets: dict[str, dict[str, Any]] = {}
    for flowset in bundle.manifest["flowsets"]:
        for target in flowset["flows"]:
            if target["name"] in targets and targets[target["name"]] != target:
                raise ValueError(f"ambiguous candidate target {target['name']!r}")
            targets[target["name"]] = target
    by_target: dict[tuple[tuple[str, str] | None, str, str], StateChart | SupervisorFollow] = {}
    menders: set[tuple[tuple[str, str] | None, str]] = set()
    compiled: dict[str, StateChart] = {}
    for name, target in targets.items():
        decisions = dict(target.get("decisions", {}))
        capability = adapter(target)
        scope = target_scope(target)
        if capability in {"mend", "prime"}:
            menders.add((scope, name))
        if capability == "prime":
            tasks = targets.get((target["attr"].get("minion_ref") or {}).get("ref"), {})
            decisions.pop("turn", None)
            if turn := tasks.get("decisions", {}).get("turn"):
                decisions["turn"] = turn
        if capability in {"prime", "mend"}:
            by_target[scope, name, "follow"] = SupervisorFollow(
                bundle, target, conflict_phase(target, targets), bundle.manifest_id
            )
        for slot, reference in decisions.items():
            if reference.get("kind") != "machine_ref":
                continue
            key = json.dumps(reference, sort_keys=True)
            if key not in compiled:
                compiled[key] = applied_chart(bundle, reference)
            by_target[scope, name, slot] = compiled[key]
    return by_target, menders


class _UnavailableObservation(ValueError):
    """Recorded history cannot be evaluated faithfully by the candidate."""


def _inputs(encoded: str) -> tuple[list[Any], str | None, dict[str, Any]]:
    observation = json.loads(encoded)
    if isinstance(observation, dict) and observation.get("version") == 1:
        raise _UnavailableObservation("legacy snapshot did not preserve Starlark mapping order")
    if not isinstance(observation, dict) or observation.get("version") != 2:
        raise ValueError("unsupported decision observation version")
    arity = observation["arity"]
    if type(arity) is not int or arity < 0:
        raise ValueError("invalid decision observation arity")
    args = [observation["facts"], observation["prior_state"], *observation["additional_args"]][:arity]
    if len(args) != arity or not isinstance(observation["outcome"], dict):
        raise ValueError("incomplete decision observation")
    return args, observation["start"], observation["outcome"]


def _outcome(result: dict[str, Any]) -> dict[str, Any]:
    # A changed internal traversal alone is not a behavioral difference.
    return {key: value for key, value in result.items() if key != "path"}


def _project_binding(instance: Path, project: str | None, web_state: Path | None) -> dict[str, Any] | None:
    if project is None:
        return None
    if not isinstance(project, str) or not project.strip():
        raise ValueError("project must name a registered project")
    with closing(read_only((web_state or (instance / "state.sqlite3")).resolve(), database="web")) as db:
        for row in ConsoleQueries(db).project_checkouts().fetchall():
            try:
                selected = describe(row.path, stormfile_path=row.stormfile_path or "")
            except ValueError:
                continue
            if selected["name"] == project:
                return _project_repo_spec(selected)
    raise ValueError(f"there is no readable registered project {project!r}")


def replay_stormfile(
    stormfile: Path, instance: Path, *, since: str = "24h", project: str | None = None,
    web_state: Path | None = None,
) -> dict[str, Any]:
    """Build a candidate Stormfile in memory and compare recorded decisions."""
    bundle = build_stormfile(Path(stormfile), current_repo=_project_binding(Path(instance), project, web_state))
    return replay_bundle(bundle, instance, since=since)


def replay_bundle(bundle: Bundle, instance: Path, *, since: str = "24h") -> dict[str, Any]:
    """Compare recorded decisions against a built bundle; differences are successful data.

    `counts` partitions replayed observations into four exclusive categories. `samples` holds
    at most ten ordered examples per category (entity keys and before/after reasons/outcomes).
    `unavailable` counts pruned/legacy history, incompatible input protocols, and opened gates lacking downstream inputs;
    `unmatched` counts missing target/slot bindings, which are not silently treated as
    unchanged or as dispatch suppression.
    """
    cutoff = parse_since(since).isoformat()
    by_target, menders = _decisions(bundle)
    report: dict[str, Any] = {
        "manifest_id": bundle.manifest_id,
        "scope": (
            "candidate decisions matched by declared scope/target/slot on recorded facts and effective policy/prior_state; "
            "scope gates only where recorded; no counterfactual tuning or state evolution"
        ),
        "since": cutoff,
        "counts": dict.fromkeys(CATEGORIES, 0),
        "samples": {category: [] for category in CATEGORIES},
        "total": 0,
        "replayed": 0,
        "unavailable": 0,
        "unavailable_samples": [],
        "unmatched": 0,
        "unmatched_samples": [],
    }
    with closing(read_only((Path(instance) / "dispatch.sqlite3").resolve(), database="dispatch")) as db:
        # A single read transaction also gives a consistent view while the dispatcher writes.
        with db:
            q = Queries(db)
            q.begin_replay_snapshot()
            coverage = q.replay_observation_coverage(since=cutoff)
            report["total"] = coverage.total
            report["unavailable"] = coverage.total - coverage.replayable
            for row in q.replay_decision_observations(since=cutoff):
                key = {
                    "id": row.id, "watch_id": row.watch_id, "chart": row.chart,
                    "entity_key": row.entity_key, "revision": row.revision, "phase": row.phase,
                    "observed_at": row.observed_at,
                }
                try:
                    args, start, before = _inputs(row.observation_json)
                    # Older v2 snapshots came exclusively from the review/mend turn
                    # recording interface, whose default slot is explicitly 'turn'.
                    observation = json.loads(row.observation_json)
                    slot = observation.get("decision_slot", "turn")
                    if not isinstance(slot, str) or not slot:
                        raise ValueError("invalid recorded decision slot")
                    # An invocation's job ID is runtime identity, not a candidate
                    # target name. Its recorded template is the structural binding.
                    target = observation.get("invoked_from", row.watch_id)
                    if not isinstance(target, str) or not target:
                        raise ValueError("invalid recorded originating template")
                    if "target_scope" not in observation:
                        raise _UnavailableObservation("legacy snapshot did not record declared repository scope")
                    scope = observation["target_scope"]
                    if scope is not None:
                        if (not isinstance(scope, list) or len(scope) != 2
                                or not all(isinstance(part, str) for part in scope) or not scope[1]):
                            raise ValueError("invalid recorded target scope")
                        scope = (scope[0].rstrip("/"), scope[1])
                    key.update(decision_slot=slot, target=target,
                               target_scope=list(scope) if scope is not None else None)
                    policy = by_target.get((scope, target, slot))
                    if slot == "turn" and start in EXECUTION_ENTRIES and (scope, target) in menders:
                        _, after = evaluate_execution(start, *args, chart=policy)
                    elif policy is None:
                        report["unmatched"] += 1
                        if len(report["unmatched_samples"]) < SAMPLE_LIMIT:
                            report["unmatched_samples"].append({
                                **key, "reason": "candidate has no matching declared scope/target/decision slot",
                            })
                        continue
                    elif isinstance(policy, SupervisorFollow):
                        after, calls = policy.decide(*args)
                        key.update(before_policy=observation["policy"], after_policy=[call["policy"] for call in calls])
                    else:
                        # The machine name distinguishes catch_up protocols without translating inputs.
                        if slot == "catch_up" and (row.chart == CATCH_UP_V2) != (policy.name == CATCH_UP_V2):
                            recorded = CATCH_UP_V2 if row.chart == CATCH_UP_V2 else "legacy"
                            candidate = CATCH_UP_V2 if policy.name == CATCH_UP_V2 else "legacy"
                            raise _UnavailableObservation(
                                f"recorded catch_up input protocol {recorded} is incompatible with candidate {candidate}"
                            )
                        after = policy.decide(*args, start=start)
                    if slot == "turn" and (row.phase != "scope" or after.get("action") != "observe"):
                        validate_turn_result(after)
                except _UnavailableObservation as exc:
                    report["unavailable"] += 1
                    if len(report["unavailable_samples"]) < SAMPLE_LIMIT:
                        report["unavailable_samples"].append({**key, "reason": str(exc)})
                    continue
                except Exception as exc:
                    raise ValueError(f"cannot replay observation {row.id} ({row.watch_id}/{row.entity_key}): {exc}") from exc
                if (row.phase == "scope" and before.get("action") != "observe"
                        and after.get("action") == "observe"):
                    # Live evaluation stopped at this gate. Opening it requires
                    # forge facts/turn inputs that were never collected.
                    report["unavailable"] += 1
                    if len(report["unavailable_samples"]) < SAMPLE_LIMIT:
                        report["unavailable_samples"].append({
                            **key, "reason": "candidate opens the scope gate, but downstream inputs were not recorded",
                            "before": _outcome(before), "after": _outcome(after),
                        })
                    continue
                if (row.phase == "scope" and before.get("action") == "observe"
                        and after.get("action") != "observe" and not after.get("dispatch", False)):
                    category = "newly_suppressed"
                elif not before.get("dispatch", False) and after.get("dispatch", False):
                    category = "newly_dispatched"
                elif before.get("dispatch", False) and not after.get("dispatch", False):
                    category = "newly_suppressed"
                elif _outcome(before) != _outcome(after):
                    category = "outcome_changed"
                else:
                    category = "unchanged"
                report["replayed"] += 1
                report["counts"][category] += 1
                if len(report["samples"][category]) < SAMPLE_LIMIT:
                    report["samples"][category].append({
                        **key, "before": _outcome(before), "after": _outcome(after),
                        "before_reason": before.get("reason", ""), "after_reason": after.get("reason", ""),
                    })
    return report
