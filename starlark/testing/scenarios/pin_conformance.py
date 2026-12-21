"""Exact graph identity and review-sweep authority for checked-in Stormfiles."""

from firestorm.bundles.manifest import digest
from firestorm.bundles.stormfile import DEFS

SWEEP_SLOT = ("decisions", "review_sweep")


def assert_pinned_graph(bundle, target, path, label, symbol, layer_digest):
    where = f"{target.name}:{'.'.join(path)}"
    slots = [slot for slot in target.slots if slot.path == path]
    assert len(slots) == 1, f"{where}: expected one pin, found {len(slots)}"
    [slot] = slots
    assert slot.graph is not None and slot.unknown is None, f"{where}: {slot.unknown}"
    assert (slot.kind, slot.label, slot.symbol) == ("graph_ref", label, symbol), where
    assert slot.digest == layer_digest == bundle.manifest["modules"][label], where
    assert slot.digest == digest(bundle.layers[slot.digest]), where
    return slot.graph


# Actions map to (effect node, effect name, grant). Stock sweep delegates Git
# observation to the turn; neither entry may hand off a direct Git probe.
SWEEP_HANDOFFS = {
    "review_sweep_turn": {
        "before_review": ("before_review", "review_before_review", "authorize_review_integration"),
        "probe_restack": ("probe_restack", "review_probe_restack", "observe_restack"),
        "observe_turn": ("observe_turn", "review_observe_turn", "observe_review_turn"),
    },
    "select_review": {
        "select_review": ("offers", "review_select_offers", "offer_review_requests"),
    },
}


def assert_review_sweep(bundle, target):
    graph = assert_pinned_graph(
        bundle,
        target,
        SWEEP_SLOT,
        "@firestorm//defs:review_sweep.star",
        "review_sweep",
        digest(DEFS.joinpath("review_sweep.star").read_text()),
    )
    assert graph.entry == "review_sweep_turn"
    assert set(graph.entries) == SWEEP_HANDOFFS.keys()
    for entry, actions in SWEEP_HANDOFFS.items():
        where = (target.name, graph.name, entry)
        reachable = graph.reachable(entry)
        assert {(h.source, h.action, h.target, h.effect) for h in reachable.handoffs} == {
            (entry, action, node, effect) for action, (node, effect, _) in actions.items()
        }, where
        assert {
            effect: (req.plugin, req.signature.grant, req.signature.lease, req.signature.filesystems)
            for effect, req in reachable.effects.items()
        } == {effect: ("watch", grant, None, frozenset()) for _, effect, grant in actions.values()}, where
