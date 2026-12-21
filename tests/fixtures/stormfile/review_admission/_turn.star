"""Offer a new critic only after the campaign's exact-head checks finish."""

load("@firestorm//defs:review_turn.star", "PullObservation", "ReviewIntake", "ReviewPolicy")
load(":campaign.bzl", "REQUIRED_CHECKS")

def admit_offer(pr, policy, intake):
    prior = intake.previous
    # Recover an already-reported verdict without spending a fresh review slot.
    if intake.recovering:
        return step.dispatch(turn = prior.turn, reason = prior.reason, sha = prior.sha)
    if not prior.dispatch:
        return step.wait(turn = prior.turn, reason = prior.reason, sha = prior.sha)
    checks = {check.context: check.status for check in intake.checks or []}
    for context in REQUIRED_CHECKS:
        if checks.get(context) not in ["success", "failure", "error", "warning"]:
            return step.wait(turn = "settling", reason = "Waiting for terminal CI: " + context)
    return step.dispatch(turn = prior.turn, reason = prior.reason, sha = prior.sha)

ktf_turn = storm.rule(
    name = "ktf_turn",
    entry = "admit_offer",
    arguments = [storm.provider(record = schema) for schema in [PullObservation, ReviewPolicy, ReviewIntake]],
    graph = {"admit_offer": storm.node(admit_offer, storm.provider("dict"))},
    decision = True,
)
