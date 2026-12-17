"""Example trusted .firestorm/_landing.star; not installed by Firestorm."""

load("@firestorm//defs:landing.star", "Landing", "landing_blocker", "squash_request")

# Forgejo context names are case-sensitive.
REQUIRED_CHECKS = ["Bazel Test / Test (pull_request)"]

def campaign(pr):
    if (pr.repo != "https://git.tirefireind.us/contact-light/source" or pr.job != "cl-review" or
        pr.owner != "sv-ktf" or pr.base_ref != "trunk" or pr.trusted_ref != "trunk" or
        pr.head_repo != "contact-light/source" or pr.base_repo != "contact-light/source" or
        not pr.head_ref.startswith("arrdem/sv-ktf-") or pr.author != "claude" or pr.reviewer != "claude-reviewer"):
        return step.done(turn = "director", action = "director", reason = "Outside the KTF delivery campaign")
    if pr.delivery != "review-watch":
        return step.done(turn = "director", action = "director", reason = "Owner has not delegated delivery to this review watch")
    if not pr.detailed:
        return step.classical(turn = "landing", action = "observe", reason = "Check live evidence for KTF delivery")
    return readiness

def readiness(pr):
    reason = landing_blocker(pr, REQUIRED_CHECKS)
    if reason != None:
        return step.wait(turn = "landing", action = "wait", reason = reason)
    return step.classical(turn = "landing", action = "squash", landing = squash_request(pr), reason = "KTF delivery is ready")

ktf_landing = storm.machine(name = "ktf_landing", entry = campaign, args = [Landing], decision = True)
