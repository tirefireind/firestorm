"""Head and task offer decisions over observed facts, with no admission or write authority."""

_Text = storm.provider("string")
_Flag = storm.provider("bool")
_Counts = storm.provider("dict")
_Rank = storm.provider("dict", nullable = True)


def _head(state, conversation, wake, work):
    if conversation and state == "hibernated" and not wake:
        return "wait"
    if conversation or state != "finished" or wake:
        return "offer"
    if work in ["played", "goal_changed", "event", "queued_item", "ledger_growth"]:
        return "reopen"
    return "settle"


head_offer = storm.rule(
    name = "head_offer",
    arguments = [_Text, _Flag, _Flag, _Text],
    graph = {"run": storm.node(_head, _Text)},
    decision = True,
)


def _task(counts, focus):
    best = None
    for name, count in counts.items():
        if count > 0:
            key = (count, 0 if name == focus else 1, name)
            if best == None or key < best:
                best = key
    return None if best == None else dict(ledger = best[2], priority = -10)


task_offer = storm.rule(
    name = "task_offer",
    arguments = [_Counts, _Text],
    graph = {"run": storm.node(_task, _Rank)},
    decision = True,
)
