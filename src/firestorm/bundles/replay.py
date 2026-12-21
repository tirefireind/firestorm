"""$0 shadow evaluation of candidate policy against recorded, immutable observations.

This is a trusted-local-director interface: the source path is a local Stormfile, evaluated
by the same hermetic Starlark builder as `check`. It never installs a bundle, resolves secrets,
constructs a watch service, fetches forge facts, or executes an actor/effect. SQLite is opened
read-only, with no migrations. Old traces without snapshots are reported as unavailable.

Decisions use recorded facts and effective policy/prior_state. Review selection can
resume a candidate sweep through recorded reads and check that the preceding review
turns and continuation still justify admission. No replay simulates counterfactual attribute
tunings, new effects, or evolving durable state.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import starlark
from firestorm._queries import Queries as ConsoleQueries
from firestorm._watch_queries import Queries

from firestorm.bundles.binding import (
    CATCH_UP_V2,
    adapter,
    bundle_targets,
    review_turn_slot,
    target_scope,
)
from firestorm.bundles.continuation_replay import (
    DeliveryReplay,
    MissingDeliveryEvidence,
    recorded_review_refusal,
    replay_review_intent,
)
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.follow import AMBIENT, SupervisorFollow, conflict_phase
from firestorm.bundles.manifest import Bundle, build_stormfile
from firestorm.bundles.repair import RepairPolicy, choose_offer, pinned_bundle
from firestorm.connections import read_only
from firestorm.plugins.forgejo import ForgejoPulls
from firestorm.plugins.saved import attachment_ref
from firestorm.projects import describe
from firestorm.statechart import DecisionTrace, StateChart, validate_turn_result
from firestorm.watch.commands import _project_repo_spec
from firestorm.watch.mend_policy import EXECUTION_ENTRIES, bind_mend_turn, evaluate_execution, evaluate_turn
from firestorm.watch.owner_ci_wake import OWNER_CI_WAKE, OwnerCIWakePolicy
from firestorm.watch.policy import intake_fault, legacy_review_admission
from firestorm.watch.review_continuation import (
    CONTINUATION,
    STATUS,
    VERDICTS,
    ContinuationPolicy,
    StatusPolicy,
    VerdictPolicy,
)
from firestorm.watch.review_publication import PUBLICATION, PublicationPolicy
from firestorm.watch.review_publication import bind as bind_publication
from firestorm.watch.review_reactor import REACTOR, ReviewReactor
from firestorm.watch.review_replay import PICKUP, MissingReplayEvidence, shadow_replay
from firestorm.watch.review_replay import SLOT as INTEGRATION_REPLAY
from firestorm.watch.review_retention import RETENTION, RetentionPolicy
from firestorm.watch.review_sweep import (
    ORDER,
    REVIEW_SWEEP_RECEIPT_VERSION,
    SELECT,
    SWEEP,
    ReviewSweep,
    review_sweep_observation,
)

CATEGORIES = ("unchanged", "newly_dispatched", "newly_suppressed", "outcome_changed")
SAMPLE_LIMIT = 10
_INTAKE_PHASES = {"scope", "review_grant", "review_observe", "review_observe_grant", "review_offer", "review_offer_grant"}
_SWEEP_PHASES = {"review_sweep", "review_sweep_grant", "review_select"}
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


_Decision = (
    StateChart
    | SupervisorFollow
    | ReviewReactor
    | ReviewSweep
    | PublicationPolicy
    | ContinuationPolicy
    | StatusPolicy
    | VerdictPolicy
    | OwnerCIWakePolicy
    | RetentionPolicy
)
_DecisionKey = tuple[tuple[str, str] | None, str, str]


def _decisions(
    bundle: Bundle,
) -> tuple[
    dict[_DecisionKey, _Decision],
    set[tuple[tuple[str, str] | None, str]],
]:
    """Bind by declared repository scope, target and slot, never a reusable export name.

    As in WatchService.bind, a prime's turn policy belongs to its referenced task
    minion. That minion may also be bound directly under its own target name.
    """
    targets, triggers = bundle_targets(bundle, reject_ambiguous=True)
    review_sources = {trigger["target"] for trigger in triggers if trigger["source"]["kind"] == ForgejoPulls.kind}
    by_target: dict[_DecisionKey, _Decision] = {}
    repair_targets: set[tuple[tuple[str, str] | None, str]] = set()
    compiled: dict[str, StateChart] = {}
    rules = PinnedRules(bundle)
    for name, target in targets.items():
        decisions = dict(target.get("decisions", {}))
        capability = adapter(target)
        scope = target_scope(target)
        if capability in {"mend", "prime"}:
            repair_targets.add((scope, name))
        if capability in {"prime", "mend"}:
            by_target[scope, name, "follow"] = SupervisorFollow(
                bundle, target, conflict_phase(target, targets), bundle.manifest_id
            )
        if capability == "prime":
            by_target[scope, name, AMBIENT] = by_target[scope, name, "follow"]
            tasks = targets.get(attachment_ref(target, "mend"), {})
            decisions.pop("turn", None)
            if turn := tasks.get("decisions", {}).get("turn"):
                decisions["turn"] = turn
        if capability == "review" or (name in review_sources and target.get("implementation")):
            by_target[scope, name, OWNER_CI_WAKE] = OwnerCIWakePolicy.bind(bundle, target)
            by_target[scope, name, RETENTION] = RetentionPolicy.bind(bundle, target)
            by_target[scope, name, REACTOR] = ReviewReactor.bind(bundle, target)
            publication = bind_publication(bundle, target)
            by_target[scope, name, PUBLICATION] = publication
            continuation = ContinuationPolicy.bind(bundle, target)
            by_target[scope, name, CONTINUATION] = continuation
            by_target[scope, name, STATUS] = continuation.status
            by_target[scope, name, VERDICTS] = continuation.verdicts
        for slot, reference in decisions.items():
            if slot == SWEEP:
                by_target[scope, name, slot] = ReviewSweep(bundle, reference)
                continue
            kind = reference.get("kind")
            mend_turn = slot == "turn" and (scope, name) in repair_targets
            if not mend_turn and kind != "machine_ref" and not (
                kind == "graph_ref" and rules.native.graph(reference).decision
            ):
                continue
            key = json.dumps(reference, sort_keys=True)
            if key not in compiled:
                compiled[key] = rules.decision(reference)
            by_target[scope, name, slot] = compiled[key]
        turn = by_target.get((scope, name, "turn"))
        if (scope, name) in repair_targets:
            by_target[scope, name, "turn"] = bind_mend_turn(turn if isinstance(turn, StateChart) else None)
        if (scope, name, REACTOR) in by_target and isinstance(turn, StateChart) and turn.arity == 2:
            key = (scope, name, "turn_compat")
            if key not in by_target:
                # Historical v1 bundles predate the explicit compatibility slot.
                by_target[key] = legacy_review_admission()
    return by_target, repair_targets


class _UnavailableObservation(ValueError):
    """Recorded history cannot be evaluated faithfully by the candidate."""


def _inputs(observation: dict) -> tuple[list[Any], str | None, dict[str, Any]]:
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


def _check_selection_turns(number: str, turn: StateChart | None, upstream: list[dict]) -> None:
    if not upstream:
        raise _UnavailableObservation(f"PR #{number} lacks recorded upstream review turns for selection")
    for receipt in upstream:
        phase = receipt["phase"]
        args, start, before = _inputs(receipt["decision"])
        # Arity-two review can run a compatibility probe even when it didn't
        # journal that probe's delegation. Do not bypass that gate in shadow.
        if turn is None or turn.arity != 3 or len(args) != 3 or (start is not None and start not in turn.entries):
            raise _UnavailableObservation(f"PR #{number} has incompatible upstream {phase} inputs for selection")
        try:
            after = turn.decide(*args, start=start)
            if phase == "turn":
                validate_turn_result(after)
            elif fault := intake_fault(after, start, args[-1]):
                raise fault
        except (ValueError, starlark.StarlarkError) as exc:
            raise _UnavailableObservation(f"PR #{number} candidate {phase} failed for selection: {exc}") from exc
        if _outcome(after) != _outcome(before):
            # The live path can read new facts, run a handoff, or replace the
            # turn for acceptance before admit_offer sees it. A changed turn
            # cannot justify reusing the old intake.previous or old proposals.
            step = phase.removeprefix("review_")
            raise _UnavailableObservation(f"PR #{number} candidate {step} differs before offer admission")


def _check_integration_replay(number: str, chart: StateChart | None, path: dict | None, phase: str) -> None:
    if path is None and chart is None:
        return
    if path is None or chart is None:
        raise _UnavailableObservation(f"PR #{number} has no compatible integration replay for {phase}")
    try:
        after = shadow_replay(chart, path, require_complete=True)
    except MissingReplayEvidence as exc:
        raise _UnavailableObservation(f"PR #{number} {phase}: {exc}") from exc
    if after != path["outcome"]:
        raise _UnavailableObservation(f"PR #{number} candidate {phase} differs before offer admission")


def _check_selection_continuation(
    number: str,
    policy: ContinuationPolicy | None,
    auto_rebase: StateChart | None,
    landing: StateChart | None,
    observed: dict,
) -> None:
    steps = observed.get("steps", [])
    if policy is None or not steps or steps[-1]["phase"] != "receipt":
        raise _UnavailableObservation(f"PR #{number} lacks compatible pre-admission continuation evidence")
    for key, chart in (("handoff_policy", auto_rebase), ("landing_policy", landing)):
        if key in observed and observed[key] != (chart.digest if chart else None):
            raise _UnavailableObservation(f"PR #{number} candidate {key} differs before offer admission")
    for key in ("handoff_replay", "rejection_replay"):
        if key in observed:
            _check_integration_replay(number, auto_rebase, observed[key], key)
    if "handoff_policy" in observed and "handoff_replay" not in observed and auto_rebase is not None:
        raise _UnavailableObservation(f"PR #{number} lacks an ordered handoff replay receipt")
    # The live sweep must finish this entire path before admit_offer runs. A
    # changed intent (even a valid one) cannot reuse later facts or effect receipts.
    for receipt in steps:
        phase = receipt["phase"]
        selected = {VERDICTS: policy.verdicts, STATUS: policy.status}.get(phase, policy)
        try:
            after, refused = replay_review_intent(selected, phase, receipt)
        except (ValueError, starlark.StarlarkError) as exc:
            raise _UnavailableObservation(f"PR #{number} candidate {phase} failed for selection: {exc}") from exc
        if refused or receipt.get("host_refused") or after != receipt["outcome"]:
            raise _UnavailableObservation(f"PR #{number} candidate {phase} differs before offer admission")


def _selection_sweep_path(
    policy: ReviewSweep, number: str, path: dict, auto_rebase: StateChart | None,
    observe: Callable[[DecisionTrace], None],
) -> tuple[bool, dict]:
    """Replay the witnessed sweep prefix; only a complete path may justify an offer."""
    initial, probes = path["initial"], path["probes"]
    integration = path.get("integration_replay")
    remaining = list(probes.items())

    def perform(action: str) -> dict | None:
        if (
            action == "before_review" and len(remaining) >= 2
            and remaining[0][0] == "probe_git" and remaining[1][0] == action
            and (routed := remaining[1][1]) and "probe_git" in routed
            and remaining[0][1] == {"probe_git": routed["probe_git"]}
        ):
            # The nested integration asked for the same cached Git read on
            # this exact pair. Its ordered path still has to replay below.
            remaining.pop(0)
        if not remaining or remaining[0][0] != action:
            reason = "no recorded" if action not in probes else "no next recorded"
            raise _UnavailableObservation(f"PR #{number} has {reason} {action} receipt for selection")
        if action == "before_review":
            _check_integration_replay(number, auto_rebase, integration, action)
        return remaining.pop(0)[1]

    result, effects = policy.run(initial, perform, observe)
    if result is None or result.get("action") != "observe_turn":
        return False, effects
    # Even effects that leave no downstream inputs are part of admission provenance.
    if integration is not None and integration["steps"] and "before_review" not in effects:
        raise _UnavailableObservation(
            f"PR #{number} candidate skipped recorded integration replay effects before admission"
        )
    # A candidate can stop early, or omit an inert before_review. It cannot
    # carry an offer forward after skipping a witnessed probe.
    if any(
        action != "before_review" or receipt != {"before_review": {"approval_observed": False}}
        for action, receipt in remaining
    ):
        raise _UnavailableObservation(f"PR #{number} candidate skipped recorded sweep effects before admission")
    return True, effects


def _review_selection(
    policy: ReviewSweep,
    turn: StateChart | None,
    admission: StateChart | None,
    candidates: list[dict],
    observation: dict,
    *,
    continuation: ContinuationPolicy | None,
    auto_rebase: StateChart | None,
    landing: StateChart | None,
) -> dict:
    if observation.get("sweep_receipt_version") != REVIEW_SWEEP_RECEIPT_VERSION:
        raise _UnavailableObservation("legacy selection lacks upstream review continuation provenance")
    paths = observation["sweep_paths"]
    offer_pulls = observation["offer_pulls"]
    admissions = observation["admissions"]
    upstream = observation["selection_turns"]
    for number, turns in upstream.items():
        _check_selection_turns(number, turn, [receipt for receipt in turns if receipt["phase"] == "scope"])
    continued = set()
    for number, path in paths.items():
        traces = []
        try:
            continued_sweep, effects = _selection_sweep_path(policy, number, path, auto_rebase, traces.append)
        except _UnavailableObservation:
            raise
        except (ValueError, starlark.StarlarkError) as exc:
            disposition = json.loads(traces[-1].observation_json).get("host_disposition", "evaluation_error")
            return {"host_disposition": disposition, "reason": f"PR #{number}: {exc}"}
        if not continued_sweep:
            continue
        recorded = path["continuation"]
        # Only a replayed before_review receipt can supply the recorded preloaded
        # checks. The helper drops them if the candidate skipped that read.
        checks = recorded["checks"] if recorded is not None else None
        if review_sweep_observation(path["initial"], effects, observed_checks=checks) != recorded:
            raise _UnavailableObservation(f"PR #{number} needs unrecorded downstream offer inputs for selection")
        _check_selection_turns(number, turn, [item for item in upstream.get(number, []) if item["phase"] != "scope"])
        receipt = admissions.get(number)
        if receipt is None:
            raise _UnavailableObservation(f"PR #{number} has no recorded offer admission for selection")
        _check_selection_continuation(number, continuation, auto_rebase, landing, receipt.get("continuation", {}))
        if admission is None or admission.arity != 3 or "admit_offer" not in admission.entries:
            raise _UnavailableObservation("candidate has no compatible offer admission for selection")
        args, start, before = _inputs(receipt["decision"])
        if len(args) != 3 or start != "admit_offer" or not isinstance(args[-1].get("previous"), dict):
            raise _UnavailableObservation(f"PR #{number} has incomplete offer admission inputs")
        try:
            after = admission.decide(*args, start=start)
        except (ValueError, starlark.StarlarkError):
            return {"host_disposition": "evaluation_error", "reason": f"PR #{number} offer admission failed"}
        if fault := intake_fault(after, start, args[-1]):
            return {"host_disposition": "refused", "reason": f"PR #{number}: {fault}"}
        if after["dispatch"] != before["dispatch"]:
            if after["dispatch"] or not receipt["direct"]:
                # Replay never creates requests or advances review workflows. The
                # recorded proposals only prove which direct offer can be removed.
                raise _UnavailableObservation(f"PR #{number} needs unrecorded candidate offer inputs for selection")
            continue
        continued.add(int(number))

    proposed = [offer for offer in candidates if offer_pulls[offer["key"]] in continued]
    facts = {"candidates": proposed}
    result, _ = _sweep_outcome(policy, SELECT, facts)
    return {**result, **facts}


def _sweep_outcome(policy: ReviewSweep, entry: str, facts: dict) -> tuple[dict, dict]:
    traces = []
    try:
        result = policy.evaluate(entry, facts, traces.append)
    except (ValueError, starlark.StarlarkError):
        observed = json.loads(traces[-1].observation_json)
        return {**observed["outcome"], "host_disposition": observed.get("host_disposition", "evaluation_error")}, observed
    return result, json.loads(traces[-1].observation_json)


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


def replay_repair_arbitration(instance: Path, effect_key: str, *, web_state: Path | None = None) -> dict[str, Any]:
    """Re-evaluate exact arbitration facts under the recorded pin, without consuming the offer."""
    with closing(read_only((web_state or (instance / "state.sqlite3")).resolve(), database="web")) as db:
        receipt = ConsoleQueries(db).pr_repair_arbitration(effect_key=effect_key)
    if receipt is None:
        raise ValueError(f"No repair arbitration recorded for {effect_key}")
    decision = json.loads(receipt.decision)
    arbitrate = RepairPolicy(pinned_bundle(instance, decision["revision"]), decision["function"], "arbitration")
    choice = choose_offer(arbitrate, decision["facts"])
    return {
        **asdict(receipt), "decision": decision, "replayed_choice": choice,
        "matches": type(choice) is int and choice == decision["choice"],
    }


def replay_stormfile(
    stormfile: Path, instance: Path, *, since: str = "24h", project: str | None = None,
    web_state: Path | None = None,
) -> dict[str, Any]:
    """Build a candidate Stormfile in memory and compare recorded decisions."""
    bundle = build_stormfile(Path(stormfile), current_repo=_project_binding(Path(instance), project, web_state))
    return replay_bundle(bundle, instance, since=since)


def replay_bundle(bundle: Bundle, instance: Path, *, since: str = "24h") -> dict[str, Any]:
    """Compare recorded decisions against a built bundle; differences are successful data.

    Coverage counts retained runs with an observation at or after the inclusive cutoff,
    not sweeps. Timestamped delivery receipts still count individually.
    `counts` partitions replayed observations into four exclusive categories. `samples` holds
    at most ten ordered examples per category (entity keys and before/after reasons/outcomes).
    `unavailable` counts pruned/legacy history, incompatible input protocols, and opened gates lacking downstream inputs;
    `unmatched` counts missing target/slot bindings, which are not silently treated as
    unchanged or as dispatch suppression.
    """
    cutoff = parse_since(since).isoformat()
    by_target, repair_targets = _decisions(bundle)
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
            runs = q.has_decision_trace_runs().present
            observations = q.replay_decision_observations if runs else q.replay_legacy_decision_observations
            count = q.replay_observation_coverage if runs else q.replay_legacy_observation_coverage
            coverage = count(since=cutoff)
            report["total"] = coverage.total
            report["unavailable"] = coverage.total - coverage.replayable
            delivery: dict[tuple[str, str], DeliveryReplay] = {}
            observed_at = None
            for row in observations(since=cutoff):
                if row.observed_at != observed_at:
                    observed_at = row.observed_at
                    delivery.clear()
                key = {
                    "id": row.id, "watch_id": row.watch_id, "chart": row.chart,
                    "entity_key": row.entity_key, "revision": row.revision, "phase": row.phase,
                    "observed_at": row.observed_at,
                }
                if row.last_seen_at is not None:
                    key["last_seen_at"] = row.last_seen_at
                try:
                    # Older v2 snapshots came exclusively from the review/mend turn
                    # recording interface, whose default slot is explicitly 'turn'.
                    observation = json.loads(row.observation_json)
                    slot = observation.get("decision_slot", "turn")
                    if not isinstance(slot, str) or not slot:
                        raise ValueError("invalid recorded decision slot")
                    function = slot in (CONTINUATION, PUBLICATION, OWNER_CI_WAKE, RETENTION)
                    if function:
                        args, start, before = [], None, observation["outcome"]
                    else:
                        args, start, before = _inputs(observation)
                    if not function and before.get("host_disposition") == "unavailable":
                        raise _UnavailableObservation(f"missing recorded {observation.get('missing', 'live evidence')}")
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
                    key.update(
                        decision_slot=slot, target=target, target_scope=list(scope) if scope is not None else None
                    )
                    continuation = None
                    if slot in (CONTINUATION, PUBLICATION, "landing"):
                        # Publication revisions are applied bundles; continuation
                        # revisions are PR heads. A shared entity identifies the turn.
                        stream = (row.watch_id, row.entity_key)
                        continuation = delivery.setdefault(stream, DeliveryReplay())
                    binding_slot = (
                        row.phase if function and slot == CONTINUATION and row.phase in (STATUS, VERDICTS) else slot
                    )
                    policy = by_target.get((scope, target, binding_slot))
                    review_turn = (scope, target, REACTOR) in by_target and slot in {
                        "turn", "turn_baseline", "turn_compat",
                    }
                    if review_turn:
                        turn = by_target.get((scope, target, "turn"))
                        baseline = by_target.get((scope, target, "turn_baseline"))
                        selected = review_turn_slot(row.phase, turn, baseline)
                        candidate = by_target.get((scope, target, selected))
                        # A v1 candidate has no applied policy for the host compatibility slot.
                        if slot != "turn_compat" or (candidate is not None and candidate.arity == 3):
                            policy = candidate
                            key["candidate_slot"] = selected
                            if policy is None and turn is not None:
                                raise _UnavailableObservation("candidate review turn has no pinned chart for this phase")
                    intake = (review_turn and row.phase in _INTAKE_PHASES) or row.phase in _SWEEP_PHASES
                    if intake and "policy" in observation:
                        key["before_policy"] = observation["policy"]
                    if slot == "turn" and (scope, target) in repair_targets and isinstance(policy, StateChart):
                        if start in EXECUTION_ENTRIES:
                            _, after = evaluate_execution(start, *args, chart=policy)
                        else:
                            after = evaluate_turn(policy, *args, start=start)
                    elif policy is None:
                        if continuation is not None:
                            continuation.missing(row.phase)
                        report["unmatched"] += 1
                        if len(report["unmatched_samples"]) < SAMPLE_LIMIT:
                            report["unmatched_samples"].append({
                                **key, "reason": "candidate has no matching declared scope/target/decision slot",
                            })
                        continue
                    elif isinstance(policy, OwnerCIWakePolicy):
                        if observation.get("version") != 2 or "receipt" not in observation:
                            raise _UnavailableObservation("missing owner CI wake facts or host receipt")
                        after = policy.evaluate(observation["facts"])
                        key.update(before_policy=observation["policy"], after_policy=policy.definition,
                                   recorded_receipt=observation["receipt"])
                    elif isinstance(policy, RetentionPolicy):
                        if observation.get("version") != 1:
                            raise _UnavailableObservation("missing review retention facts")
                        after = policy.evaluate(observation["facts"])
                        key.update(before_policy=observation["policy"], after_policy=policy.definition)
                    elif isinstance(policy, (PublicationPolicy, ContinuationPolicy, StatusPolicy, VerdictPolicy)):
                        if not function:
                            raise _UnavailableObservation("candidate requires a review function receipt")
                        assert continuation is not None
                        try:
                            _, after, refused = continuation.run(policy, row.phase, observation)
                        except MissingDeliveryEvidence as exc:
                            raise _UnavailableObservation(str(exc)) from exc
                        before = {
                            "intent": before,
                            "host_refused": recorded_review_refusal(row.chart, row.phase, observation),
                        }
                        after = {"intent": after, "host_refused": refused}
                        key.update(before_policy=observation.get("policy"), after_policy=policy.definition)
                        if row.phase == "write":
                            key["write_refusal"] = observation.get("write_refusal")
                    elif slot == "landing" and isinstance(policy, StateChart):
                        assert continuation is not None
                        try:
                            _, after, _ = continuation.run(policy, row.phase, observation)
                        except MissingDeliveryEvidence as exc:
                            raise _UnavailableObservation(str(exc)) from exc
                    elif slot == INTEGRATION_REPLAY:
                        if not isinstance(policy, StateChart) or policy.arity != 1 or "integration_replay" not in observation:
                            raise _UnavailableObservation("missing compatible ordered integration replay evidence")
                        if observation["integration_replay"].get("pickup"):
                            key.update(
                                before_policy=observation["policy"], delivery_id=observation["delivery_id"],
                                required_approval=observation["required_approval"],
                                recorded_host_disposition=observation["host_disposition"],
                            )
                        try:
                            after = shadow_replay(policy, observation["integration_replay"])
                        except MissingReplayEvidence as exc:
                            raise _UnavailableObservation(str(exc)) from exc
                    elif isinstance(policy, SupervisorFollow):
                        decision, calls = policy.decide(*args)
                        after = decision.outcome()
                        key.update(before_policy=observation["policy"], after_policy=[call["policy"] for call in calls])
                        for side, evaluated in (("before", observation["calls"]), ("after", calls)):
                            if handoffs := [call["handoffs"] for call in evaluated if "handoffs" in call]:
                                key[f"{side}_handoffs"] = [effect for selected in handoffs for effect in selected]
                    elif isinstance(policy, ReviewReactor):
                        decision = policy.evaluate(row.phase, *args, allowed=observation["allowed"])
                        after = decision.outcome
                        key.update(
                            before_policy=observation["policy"],
                            after_policy=policy.policy,
                            after_handoffs=list(decision.handoffs),
                        )
                        if "handoffs" in observation:
                            key["before_handoffs"] = observation["handoffs"]
                    elif isinstance(policy, ReviewSweep):
                        entry = SELECT if row.phase == "review_select" else ORDER
                        if len(args) != 1 or row.phase not in _SWEEP_PHASES or start != entry:
                            raise _UnavailableObservation("missing compatible review sweep inputs")
                        if "handoffs" in observation:
                            key["before_handoffs"] = observation["handoffs"]
                        if row.phase == "review_select":
                            candidates = args[0]["candidates"]
                            before = {**before, "candidates": candidates}
                            bound_turn = by_target.get((scope, target, "turn"))
                            baseline = by_target.get((scope, target, "turn_baseline"))
                            turn = by_target.get((scope, target, review_turn_slot("turn", bound_turn, baseline)))
                            offer_continuation = by_target.get((scope, target, CONTINUATION))
                            auto_rebase = by_target.get((scope, target, "auto_rebase"))
                            landing = by_target.get((scope, target, "landing"))
                            after = _review_selection(
                                policy,
                                turn if isinstance(turn, StateChart) else None,
                                bound_turn if isinstance(bound_turn, StateChart) else None,
                                candidates,
                                observation,
                                continuation=offer_continuation
                                if isinstance(offer_continuation, ContinuationPolicy)
                                else None,
                                auto_rebase=auto_rebase if isinstance(auto_rebase, StateChart) else None,
                                landing=landing if isinstance(landing, StateChart) else None,
                            )
                        else:
                            after, evaluated = _sweep_outcome(policy, start, args[0])
                            if "handoffs" in evaluated:
                                key["after_handoffs"] = evaluated["handoffs"]
                    else:
                        # The export, not the implementation kind, distinguishes catch_up input protocols.
                        if slot == "catch_up" and (row.chart == CATCH_UP_V2) != (policy.name == CATCH_UP_V2):
                            recorded = CATCH_UP_V2 if row.chart == CATCH_UP_V2 else "legacy"
                            candidate = CATCH_UP_V2 if policy.name == CATCH_UP_V2 else "legacy"
                            raise _UnavailableObservation(
                                f"recorded catch_up input protocol {recorded} is incompatible with candidate {candidate}"
                            )
                        if review_turn:
                            if len(args) != policy.arity:
                                raise _UnavailableObservation(
                                    f"recorded review turn has {len(args)} inputs; candidate needs {policy.arity}"
                                )
                            if start is not None and start not in policy.entries:
                                raise _UnavailableObservation(f"candidate review turn does not support entry {start!r}")
                            if start == "admit_offer" and (
                                not isinstance(args[-1], dict) or not isinstance(args[-1].get("previous"), dict)
                            ):
                                raise _UnavailableObservation("recorded review offer lacks the preceding turn")
                        try:
                            after = policy.decide(*args, start=start)
                        except (ValueError, starlark.StarlarkError):
                            if not intake:
                                raise
                            after = {"host_disposition": "evaluation_error"}
                        else:
                            if intake and intake_fault(after, start, args[-1]):
                                after = {**after, "host_disposition": "refused"}
                    if intake and observation.get("host_disposition") == "refused":
                        before = {**before, "host_disposition": "refused"}
                    if (slot == "turn" or review_turn) and not intake and not (
                        row.phase == "scope" and after.get("action") == "observe"
                    ):
                        validate_turn_result(after)
                    gates = (
                        {"observe", "probe_git"} if row.phase in {"review_observe", "review_observe_grant"}
                        else {"observe"} if row.phase in {"scope", "review_grant"}
                        else {"before_review", "probe_restack", "probe_git", "observe_turn"}
                        if row.phase in {"review_sweep", "review_sweep_grant"}
                        else set()
                    )
                    before_gate = not before.get("host_disposition") and before.get("action") in gates
                    after_gate = not after.get("host_disposition") and after.get("action") in gates
                    if after_gate and (not before_gate or after.get("action") != before.get("action")):
                        # Each turn is replayed independently. A different probe/gate needs
                        # evidence from a continuation the recorded turn did not take.
                        key.update(before=_outcome(before), after=_outcome(after))
                        raise _UnavailableObservation(
                            f"candidate opens the {row.phase} gate, but downstream inputs were not recorded"
                        )
                except _UnavailableObservation as exc:
                    report["unavailable"] += 1
                    if len(report["unavailable_samples"]) < SAMPLE_LIMIT:
                        report["unavailable_samples"].append({**key, "reason": str(exc)})
                    continue
                except Exception as exc:
                    raise ValueError(f"cannot replay observation {row.id} ({row.watch_id}/{row.entity_key}): {exc}") from exc
                classify_dispatch = not gates and row.phase != PICKUP
                before_dispatch = classify_dispatch and before.get("dispatch", False) and not before.get("host_disposition")
                after_dispatch = classify_dispatch and after.get("dispatch", False) and not after.get("host_disposition")
                if row.phase == "review_select":
                    before_dispatch = bool(before.get("offers")) and not before.get("host_disposition")
                    after_dispatch = bool(after.get("offers")) and not after.get("host_disposition")
                if (before_dispatch or before_gate) and not (after_dispatch or after_gate):
                    category = "newly_suppressed"
                elif not before_dispatch and after_dispatch:
                    category = "newly_dispatched"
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
