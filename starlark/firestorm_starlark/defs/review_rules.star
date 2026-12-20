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
verdicts_at_head = _leaf("verdicts_at_head", _verdicts, [_List, _Text, _List], _Dict)
review_status = _leaf(
    "review_status",
    _status,
    [_List, _Text, _Text, _Text, _Text, _Text, _MaybeText, storm.provider("bool")],
    _Dict,
)
# The leaf chooses intent; the graph declares what each phase may hand to the
# watch. A wait is a value only, not a host effect.
_reactor_actions = {
    "before_collect": ["take_triggers", "sweep", "collect", "fire_wakes"],
    "after_collect": ["take_triggers", "sweep"],
    "held": ["release"],
    "collect": ["retire", "deliver", "expire", "inspect_runner"],
    "runner": ["abandon_missing", "abandon_budget", "restart", "abandon_settled", "continue"],
}
review_reactor = _phases("review_reactor", _reactor, _Dict, {
    "before_collect": _Dict,
    "after_collect": _Dict,
    "held": _Text,
    "collect": _Text,
    "runner": _Text,
}, handoffs = {
    phase: {action: "review_" + action for action in actions}
    for phase, actions in _reactor_actions.items()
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

# The digest-frozen modules above still supply pure computations for older pins.
# Only these graphs authorize a host handoff from a new repair decision.
on_verdict = storm.rule(name = "on_verdict", arguments = [_Record], graph = {
    "run": storm.node(_on_verdict, _Dict, handoffs = {
        "enqueue_repair": "enqueue",
        "escalate_consultation": "consult",
    }),
    "enqueue": storm.effect("repair_enqueue"),
    "consult": storm.effect("repair_consult_owner"),
})
arbitrate_offers = storm.rule(name = "arbitrate_offers", arguments = [_Record], graph = {
    "run": storm.node(_arbitrate_offers, _MaybeInt, handoffs = {"select": "select"}),
    "select": storm.effect("repair_select_offer"),
})
repair_step = _phases("repair_step", _repair_step, _Record, {
    "review_circuit": _Text,
    "budget": storm.provider(["string", "dict"]),
    "conflict": _Text,
    "resume": _Text,
    "validation_result": _Text,
    "publisher": _Text,
    "pickup": _Text,
    "delivery_result": storm.provider(["string", "dict"]),
    "offer": _MaybeDict,
}, handoffs = {
    "budget": {"escalate": "repair_open_circuit"},
    "conflict": {"route": "repair_route_conflict"},
    "resume": {"route": "repair_resume", "discard": "repair_discard_resumption"},
    "validation_result": {"finish": "repair_finish_validation"},
    "publisher": {"inspect": "repair_inspect", "defer": "repair_defer"},
    "pickup": {"defer": "repair_defer", "send": "repair_send"},
    "delivery_result": {
        "settle": "repair_settle",
        "retry": "repair_retry",
        "escalate": "repair_open_circuit",
    },
    "offer": {
        "reopen": "repair_reopen_owner",
        "wake": "repair_wake_owner",
        "start": "repair_start",
        "escalate": "repair_escalate_offer",
    },
})
