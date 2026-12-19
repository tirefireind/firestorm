"""KTF delivery on Contact Light's protected trunk."""

load("@firestorm//defs:landing.star", "Landing", "landing_blocker", "squash_request")

load(":campaign.bzl", "REQUIRED_CHECKS", "ktf_delegated")

def campaign(pr):
    if not ktf_delegated(pr):
        return step.done(turn = "director", action = "director", reason = "Outside the KTF delivery delegation")
    if not pr.detailed:
        return step.classical(turn = "landing", action = "observe", reason = "Check live evidence for KTF delivery")
    return readiness

def readiness(pr):
    reason = landing_blocker(pr, REQUIRED_CHECKS)
    if reason != None:
        return step.wait(turn = "landing", action = "wait", reason = reason)
    return step.classical(turn = "landing", action = "squash", landing = squash_request(pr), reason = "KTF delivery is ready")

ktf_landing = storm.machine(name = "ktf_landing", entry = campaign, args = [Landing], decision = True)
