"""Refresh a reviewed topic when newer trusted code may fix its failing checks."""

Topic = storm.record(
    job = "", pr = 0, head_sha = "", base_sha = "", merge_base = "",
    head_ref = "", base_ref = "", approved = False, ci = "",
)

def assess(topic):
    if not topic.approved:
        return step.wait(turn = "reviewer", reason = "Waiting for approval at the topic head")
    if topic.ci not in ["failure", "error"]:
        return step.done(turn = "director", reason = "Keep green or pending heads unchanged")
    return step.classical(turn = "author", action = "rebase", reason = "Retry failing checks on the newer base")

catch_up = storm.machine(name = "catch_up", entry = assess, args = [Topic], decision = True)
