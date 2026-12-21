"""Replay review delivery and landing on the observations actually captured, without effects."""

from __future__ import annotations

import json
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from firestorm._watch_queries import Queries

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import Bundle, digest, read_pin
from firestorm.bundles.runtime import RuleError
from firestorm.connections import read_only
from firestorm.plugins.forgejo import ci_verdict
from firestorm.statechart import StateChart
from firestorm.watch.review_continuation import (
    CONTINUATION,
    STATUS,
    VERDICTS,
    ContinuationPolicy,
    StatusPolicy,
    VerdictPolicy,
    checked_ci,
    compatibility_policy,
    continuation_allowed_v1,
    continuation_fault,
)
from firestorm.watch.review_publication import PUBLICATION, PublicationPolicy, settlement_fault
from firestorm.watch.review_publication import bind as bind_publication
from firestorm.watch.review_publication import compatibility_policy as publication_fallback


def recorded_review_refusal(chart: str, phase: str, observed: dict[str, Any]) -> bool | None:
    return observed.get("host_refused", None if chart == PUBLICATION and phase != "settle" else False)


def replay_review_intent(
    policy: StatusPolicy | VerdictPolicy | ContinuationPolicy | PublicationPolicy,
    phase: str,
    observed: dict[str, Any],
    *,
    candidate: bool = False,
) -> tuple[Any, bool | None]:
    facts = observed["facts"]
    if isinstance(policy, (StatusPolicy, VerdictPolicy)):
        try:
            return policy.decide(facts), False
        except ValueError:
            return None, True
    if isinstance(policy, PublicationPolicy):
        # A write row journals the plan that preceded the write; the transport
        # receipt is history, not a new call (or a simulated candidate write).
        intent, trace = policy.decide("plan" if phase == "write" else phase, facts)
        if candidate and phase in ("plan", "write") and isinstance(intent, dict) and intent.get("action") == "post":
            # A matching intent is not enough to reuse a receipt: the candidate must bind the write.
            policy.post_effect(trace)
        # Replay does not run the live preflight or check grants and leases.
        return intent, bool(settlement_fault(facts, intent)) if phase == "settle" else None
    intent = policy.decide(phase, facts)
    allowed = observed.get("allowed")
    if allowed is None:
        allowed = continuation_allowed_v1(phase, facts["origin"])
    return intent, bool(continuation_fault(phase, facts, intent, allowed=allowed))


class MissingDeliveryEvidence(ValueError):
    """This candidate path cannot consume the recorded effect's evidence."""


@dataclass(frozen=True)
class _Step:
    observed: dict[str, Any]
    facts: dict[str, Any]
    intent: Any
    refused: bool | None

    @property
    def unchanged(self) -> bool:
        return self.intent == self.observed["outcome"]


class DeliveryReplay:
    """Resume one ordered delivery turn without fabricating status or merge receipts."""

    def __init__(self) -> None:
        self.steps: dict[str, _Step | None] = {}

    def missing(self, phase: str) -> None:
        self.steps[phase] = None

    def _need(self, phase: str) -> _Step:
        step = self.steps.get(phase)
        if step is None or step.refused:
            raise MissingDeliveryEvidence(f"no reachable {phase} decision")
        return step

    def _same(self, phase: str) -> _Step:
        step = self._need(phase)
        if not step.unchanged or step.observed.get("host_refused"):
            raise MissingDeliveryEvidence(f"no receipt for changed {phase} intent")
        return step

    def _projected(self, observed_state: str | None, *, attempted: str | None = None) -> None:
        ready = self.steps.get("ready")
        if ready is None:
            if observed_state is None and attempted is None and "ready" not in self.steps and STATUS not in self.steps:
                # A skipped or unobserved projection has no acknowledgment.
                return
            raise MissingDeliveryEvidence("no reachable readiness projection")
        self._same("ready")
        if any(state is not None and ready.intent[0] != state for state in (observed_state, attempted)):
            raise MissingDeliveryEvidence("no matching readiness acknowledgment")

    @staticmethod
    def _review_write(status: _Step, *, recorded: bool = False) -> tuple:
        projection = status.observed["outcome"] if recorded else status.intent
        return projection["review"], projection["description"], projection.get("index")

    def _ci(self) -> str:
        checks = self._need("checks")
        contexts = checks.facts["contexts"] or []
        return checked_ci(contexts, ci_verdict(contexts), tuple(checks.intent))

    def _facts(self, phase: str, observed: dict[str, Any]) -> dict[str, Any]:
        facts = dict(observed["facts"])
        if phase == "plan":
            previous = self.steps.get(phase)
            self.steps = {phase: None}
            if facts.get("findings_observed") and (
                previous is None
                or previous.facts.get("findings_observed")
                or not previous.facts.get("embeddings_available")
                or previous.observed["outcome"].get("action") != "observe_findings"
                or not isinstance(previous.intent, dict)
                or previous.intent.get("action") != "observe_findings"
            ):
                raise MissingDeliveryEvidence("candidate did not request the recorded findings observation")
        elif phase in ("write", "recipient", "settle"):
            if "plan" in self.steps:
                self._same("plan")
            if phase != "write" and "write" in self.steps:
                self._same("write")
        elif phase == VERDICTS:
            if facts["stage"] == "integration" and self._same("route").intent != "integration":
                raise MissingDeliveryEvidence("integration verdict selection is not reachable")
            if facts["stage"] == "verdict" and self._same("entry").intent != "project":
                raise MissingDeliveryEvidence("publication verdict selection is not reachable")
        elif phase == "acceptance_turn" and VERDICTS in self.steps:
            self._same(VERDICTS)
        elif phase == "entry":
            prior_steps = self.steps
            try:
                if facts["origin"] == "sweep" and VERDICTS in prior_steps:
                    self._same(VERDICTS)
            finally:
                self.steps = {phase: None}
            if facts["origin"] == "verdict":
                if "settle" in prior_steps:
                    settlement = self.steps["settle"] = prior_steps["settle"]
                    if not settlement or settlement.refused or "status" not in settlement.intent:
                        raise MissingDeliveryEvidence("candidate settlement did not request status")
                if "plan" in prior_steps and (not (plan := prior_steps["plan"]) or not plan.unchanged):
                    raise MissingDeliveryEvidence("no live review receipt for changed publication plan")
        elif phase == "answer" and "settle" in self.steps:
            if "answer" not in self._need("settle").intent:
                raise MissingDeliveryEvidence("candidate settlement did not request an answer")
        elif phase == "checks":
            for key in ("checks", "acceptance", STATUS, "ready"):
                self.steps.pop(key, None)
            self.missing("checks")
            if facts["origin"] != "dispatch":
                self._same("route" if "route" in self.steps else "entry")
            if VERDICTS in self.steps:
                self._same(VERDICTS)
        elif phase == "acceptance":
            self._need("checks")
        elif phase == STATUS:
            acceptance = self._need("acceptance")
            *review_inputs, _, projected_acceptance, reviewable = facts["inputs"]
            if acceptance.facts["required"]:
                projected_acceptance = acceptance.intent[0]
            facts["inputs"] = [*review_inputs, self._ci(), projected_acceptance, reviewable]
        elif phase == "ready":
            if observed["version"] < 3:
                raise MissingDeliveryEvidence("legacy ready receipt lacks the preceding status inputs")
            status = self._need(STATUS)
            self._same("acceptance")
            if status.observed["outcome"] != facts["projection"]:
                raise MissingDeliveryEvidence("no matching review status decision")
            if self._review_write(status) != self._review_write(status, recorded=True):
                raise MissingDeliveryEvidence("no acknowledgment for changed review status write")
            facts.update(projection=status.intent, ci=status.facts["inputs"][5])
        elif phase == "route":
            self._same("entry")
            self._projected(facts["ready"], attempted=facts["status_attempted"])
        elif phase == "integration":
            if self._same("route").intent != "integration":
                raise MissingDeliveryEvidence("integration preflight is not reachable")
            if facts["exact"] and facts["admitted"]:
                self._projected(facts["ready"])
                facts["ci"] = self._ci()
        elif phase == "receipt":
            route = self._same("route").intent
            if route != facts["route"]:
                raise MissingDeliveryEvidence("no receipt for selected landing route")
            if route == "integration" and ("integration" in self.steps or facts["outcome"] == "merged"):
                self._same("integration")
            if route == "protected":
                for stage in ("scope", "settled"):
                    if stage in self.steps or (stage == "settled" and facts["outcome"] == "merged"):
                        self._same(stage)
                if "checks" in self.steps:
                    self._same("checks")  # Protected write preflight also consumes these checks.
        return facts

    def run(
        self,
        policy: StatusPolicy | VerdictPolicy | ContinuationPolicy | PublicationPolicy | StateChart,
        phase: str,
        observed: dict[str, Any],
    ) -> tuple[dict[str, Any], Any, bool | None]:
        # Unavailable or refused steps must never leave an earlier result usable.
        if phase != "plan":  # A findings replan needs the preceding plan before replacing it.
            self.missing(phase)
        if isinstance(policy, StateChart):
            facts = observed["facts"]
            if self._same("route").intent != "protected":
                raise MissingDeliveryEvidence("protected preflight is not reachable")
            if phase == "settled" and self._same("scope").intent.get("action") != "observe":
                raise MissingDeliveryEvidence("candidate did not request a detailed protected observation")
            intent, refused = policy.decide(facts), None
        else:
            facts = self._facts(phase, observed)
            try:
                intent, refused = replay_review_intent(policy, phase, {**observed, "facts": facts}, candidate=True)
            except RuleError as exc:
                raise MissingDeliveryEvidence(f"candidate {phase} evaluation failed: {exc}") from exc
        self.steps[phase] = _Step(observed, facts, intent, refused)
        return facts, intent, refused


def replay_review_continuation(
    instance: Path,
    watch_id: str,
    entity_key: str,
    *,
    candidate: Bundle | None = None,
    target_name: str | None = None,
) -> list[dict[str, Any]]:
    """Compare intent only. Recorded acknowledgments and refusals never turn into simulated writes."""
    if candidate is not None:
        name = target_name or watch_id
        targets = list(candidate.named_targets(name))
        if len(targets) != 1:
            raise ValueError(f"Expected exactly one candidate review target {name}")
        target = targets[0]
    policies = {}
    result = []
    turn: DeliveryReplay | None = None
    instant = None
    with closing(read_only((instance / "dispatch.sqlite3").resolve(), database="dispatch")) as db, db:
        q = Queries(db)
        q.begin_replay_snapshot()
        receipts = q.review_continuation_receipts if q.has_decision_trace_runs().present else q.review_continuation_legacy_receipts
        for row in receipts(watch_id=watch_id, entity_key=entity_key):
            observed = json.loads(row.observation_json)
            facts, before = observed["facts"], observed["outcome"]
            if candidate is not None and (turn is None or instant != row.observed_at):
                turn, instant = DeliveryReplay(), row.observed_at
            selection = row.phase if row.chart == CONTINUATION and row.phase in (STATUS, VERDICTS) else None
            key = (row.chart, selection, (row.digest, row.definition_json) if candidate is None else None)
            if candidate is None:
                if row.definition_json is None:
                    raise ValueError(f"missing recorded definition for {row.chart}@{row.digest}")
                # Embedded charts verify their own digest format at the decoder boundary.
                if row.chart in (CONTINUATION, PUBLICATION):
                    if digest(row.definition_json) != row.digest:
                        raise ValueError(f"policy definition digest does not match trace for {row.chart}")
                    pin = json.loads(row.definition_json)
                    if not isinstance(pin, dict):
                        raise ValueError(f"invalid recorded policy definition for {row.chart}")
                    # Check every receipt, even on a cache hit. Status receipts omit the copy.
                    if (selection != STATUS or "policy" in observed) and observed.get("policy") != pin:
                        raise ValueError(f"observation policy does not match recorded definition for {row.chart}/{row.phase}")
            if key not in policies:
                if candidate is not None:
                    if row.chart == CONTINUATION:
                        continuation = ContinuationPolicy.bind(candidate, target)
                        policy = {STATUS: continuation.status, VERDICTS: continuation.verdicts}.get(
                            selection, continuation
                        )
                    elif row.chart == PUBLICATION:
                        policy = bind_publication(candidate, target)
                    else:
                        ref = target.get("decisions", {}).get("landing")
                        policy = applied_chart(candidate, ref) if ref else None
                elif selection:
                    override = pin["override"]
                    bundle = None
                    if override:
                        bundle = read_pin(instance, override["manifest_id"])
                    ref = override["ref"] if override else None
                    if selection == STATUS:
                        baseline = pin["baseline"]
                        chart = (
                            StateChart.from_definition(baseline, "review_turn") if isinstance(baseline, str) else None
                        )
                        policy = StatusPolicy(bundle, ref, chart=chart)
                    else:
                        policy = VerdictPolicy(bundle, ref)
                    if policy.definition != pin:
                        raise ValueError(f"Review {selection} replay policy does not match recorded pin")
                elif row.chart in (CONTINUATION, PUBLICATION):
                    fallback = compatibility_policy() if row.chart == CONTINUATION else publication_fallback()
                    if pin == fallback.definition:
                        policy = fallback
                    else:
                        bundle = read_pin(instance, pin["manifest_id"])
                        cls = ContinuationPolicy if row.chart == CONTINUATION else PublicationPolicy
                        policy = cls(bundle, pin["ref"])
                        if policy.definition != pin:
                            raise ValueError("Review continuation replay policy does not match recorded pin")
                else:
                    policy = StateChart.from_definition(row.definition_json, row.chart, expected_digest=row.digest)
                policies[key] = policy
            policy = policies[key]
            replayed_refused = None
            refused = recorded_review_refusal(row.chart, row.phase, observed)
            replayed_facts = facts
            unavailable = None
            if policy is None:
                after = None
                unavailable = "candidate has no matching decision slot"
                if turn is not None:
                    turn.missing(row.phase)
            elif turn is not None:
                try:
                    replayed_facts, after, replayed_refused = turn.run(policy, row.phase, observed)
                except MissingDeliveryEvidence as exc:
                    after, unavailable = None, str(exc)
            elif isinstance(policy, StateChart):
                after = policy.decide(facts)
            else:
                after, replayed_refused = replay_review_intent(policy, row.phase, observed)
            matches = before == after if unavailable is None else None
            if replayed_refused is not None:
                matches = matches and replayed_refused == refused
            elif row.chart == CONTINUATION and row.phase == "ready" and observed["version"] < 3:
                # An output-only receipt cannot tell us what a candidate status function would have decided.
                matches = None
            result.append(
                {
                    "chart": row.chart,
                    "phase": row.phase,
                    "facts": facts,
                    "recorded_intent": before,
                    "recorded_host_refused": refused,
                    "replayed_facts": replayed_facts if unavailable is None else None,
                    "replayed_intent": after,
                    "replayed_host_refused": replayed_refused,
                    **({"unavailable": unavailable} if unavailable else {}),
                    "matches": matches,
                }
            )
    if not result:
        raise ValueError(f"No review continuation receipts for {watch_id}/{entity_key}")
    return result
