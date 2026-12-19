"""Stock review reactor for new bundles. Pre-reactor bundles stay on v1."""

load("//projects/firestorm/defs:review_reactor_v1.star", _v1 = "review_reactor")

def review_reactor(phase, facts):
    return _v1(phase, facts)
