"""Choose a working-ref refresh step from facts the coordinator has verified."""

_Text = storm.provider("string")
_Record = storm.provider(record = lambda facts: struct(**facts))


def _admit(_phase, f):
    return "pending" if f.pending else "inspect"


def _request(_phase, f):
    if f.ancestry == "diverged":
        return "queue"
    return f.ancestry


def _observe(_phase, f):
    if not f.refs_present:
        return "missing"
    if f.candidate_is_head:
        return "landed"
    return "pinned" if f.pins_match else "repin"


def _repinned(_phase, f):
    if f.candidate_in_head:
        return "landed"
    if f.ancestry == "diverged":
        return "queue"
    return f.ancestry


def _advance(_phase, f):
    return "prepare" if f.queued else "publish"


def _rule():
    phases = {
        "admit": storm.node(_admit, _Text),
        "request": storm.node(_request, _Text, handoffs = {"queue": "refresh_queue"}),
        "observe": storm.node(_observe, _Text, handoffs = {"missing": "refresh_settle", "landed": "refresh_landed"}),
        "repinned": storm.node(_repinned, _Text, handoffs = {
            "landed": "refresh_landed",
            "current": "refresh_settle",
            "unrelated": "refresh_settle",
            "queue": "refresh_queue",
        }),
        "advance": storm.node(_advance, _Text, handoffs = {"prepare": "refresh_prepare", "publish": "refresh_publish"}),
    }
    nodes = dict(phases, run = storm.select(0, {name: name for name in phases}))
    for node in phases.values():
        for effect in node.handoffs.values():
            nodes[effect] = storm.effect(effect)
    return storm.rule(name = "trusted_ref_refresh", arguments = [_Text, _Record], graph = nodes, decision = True)


trusted_ref_refresh = _rule()
