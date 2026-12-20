"""Typed review decisions. Leaf functions shared with saved pins are not host effects."""

load("@firestorm//defs:owner_ci_wake.star", _owner_ci_wake = "owner_ci_wake")
load("@firestorm//defs:repair_arbitration.star", _arbitrate_offers = "arbitrate_offers")
load("@firestorm//defs:review.star", _key = "review_key", _supersedes = "review_supersedes")
load("@firestorm//defs:review_continuation.star", _continuation = "review_continuation")
load("@firestorm//defs:review_publication.star", _publication = "review_publication")
load("@firestorm//defs:review_reactor.star", _reactor = "review_reactor")
load("@firestorm//defs:review_repair.star", _on_verdict = "on_verdict", _repair_step = "repair_step")
load("@firestorm//defs:review_retention.star", _retention = "review_retention")
load("@firestorm//defs:review_status.star", _status = "review_status")
load("@firestorm//defs:review_verdicts.star", _verdicts = "verdicts_at_head")

_Dict = storm.provider("dict")
_Record = storm.provider("struct")
_Text = storm.provider("string")
_List = storm.provider("list")
_Int = storm.provider("int")
_MaybeInt = storm.provider("int", nullable = True)
_MaybeText = storm.provider("string", nullable = True)
_MaybeList = storm.provider("list", nullable = True)
_MaybeDict = storm.provider("dict", nullable = True)


def _leaf(name, run, arguments, returns):
    return storm.rule(name = name, arguments = arguments, graph = {"run": storm.node(run, returns)})


def _phases(name, run, facts, phases, handoffs = {}):
    nodes = {phase: storm.node(run, result, handoffs = handoffs.get(phase, {})) for phase, result in phases.items()}
    for routes in handoffs.values():
        for effect in routes.values():
            nodes[effect] = storm.effect(effect)
    nodes["run"] = storm.select(0, {phase: phase for phase in phases})
    return storm.rule(name = name, arguments = [_Text, facts], graph = nodes)


review_key = _leaf("review_key", _key, [_Record], _Text)
review_supersedes = _leaf("review_supersedes", _supersedes, [_Record], _Text)
review_retention = _leaf("review_retention", _retention, [_Dict], _Dict)
owner_ci_wake = _leaf("owner_ci_wake", _owner_ci_wake, [_Dict], _Dict)
on_verdict = _leaf("on_verdict", _on_verdict, [_Record], _Dict)
arbitrate_offers = _leaf("arbitrate_offers", _arbitrate_offers, [_Record], _MaybeInt)
verdicts_at_head = _leaf("verdicts_at_head", _verdicts, [_List, _Text, _List], _Dict)
review_status = _leaf(
    "review_status",
    _status,
    [_List, _Text, _Text, _Text, _Text, _Text, _MaybeText, storm.provider("bool")],
    _Dict,
)
review_reactor = _phases("review_reactor", _reactor, _Dict, {
    "before_collect": _Dict,
    "after_collect": _Dict,
    "held": _Text,
    "collect": _Text,
    "runner": _Text,
})
review_continuation = _phases("review_continuation", _continuation, _Dict, {
    "entry": _Text,
    "acceptance_turn": _Text,
    "checks": _List,
    "acceptance": _MaybeList,
    "ready": _List,
    "route": _Text,
    "integration": _Text,
    "receipt": _Text,
})
review_publication = _phases("review_publication", _publication, _Dict, {
    "recipient": _Int,
    "answer": _Dict,
    "settle": _List,
    "plan": _Dict,
}, handoffs = {"plan": {"post": "post_review"}})
repair_step = _phases("repair_step", _repair_step, _Record, {
    "review_circuit": _Text,
    "budget": storm.provider(["string", "dict"]),
    "conflict": _Text,
    "resume": _Text,
    "validation_result": _Text,
    "publisher": _Text,
    "pickup": _Text,
    "delivery_result": _Text,
    "offer": _MaybeDict,
})
