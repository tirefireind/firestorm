"""Alternate integration policy from the #1196 host trace."""

load("@firestorm//defs:auto_rebase.star", "Replay", "assess")

def no_repair(pull):
    if hasattr(pull.effects, "replay") and pull.effects.replay.outcome == "conflict":
        return step.done(action = "continue", reason = "Leave conflict resolution to the reviewer")
    return assess(pull)

replay_without_repair = storm.rule(name = "replay_without_repair", entry = "no_repair",
    arguments = [storm.provider(record = Replay)], decision = True,
    graph = {"no_repair": storm.node(no_repair, storm.provider("dict"))})
