"""Without an explicit landing decision, leave protected merges to the director."""

load("@firestorm//defs:landing.star", "Landing")

def director(pr):
    return step.done(turn = "director", action = "director", reason = "No automatic landing policy is bound")

director_landing = storm.machine(name = "director_landing", entry = director, args = [Landing], decision = True)
