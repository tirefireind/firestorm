# Instance-wide backpressure for storm minions and standing watch workers.
# Each job controls its own worker slots and allocations. This policy neither
# charges nor holds detached conversations or storm heads. This file is the
# first revision; after that, revisions saved in the console are what runs.

# Budget for actively working minions. Use capacity() for no compute ceiling.
# Older revisions may still declare slots; it is only a value for custom hooks.
capacity(compute = 8)

# What one activation of a role holds: how much of this machine, and of the CI
# cluster's remote executors, its builds and tests take. A role not named costs 1.
cost("critic", compute = 1)
cost("mender", compute = 2)

# Requests are admitted in this order, nearest to trunk first:
#   unblock    answer a reviewer waiting on a pull request
#   review     review a pull request that is ready
#   follow_up  repair a conflict or red CI on an open pull request
#   new        start new work: a repair, a burndown
priority(["unblock", "review", "follow_up", "new"])

# Optional: hold a worker request against the instance's active worker load.
# `request` has job, key, class, role, compute, priority and waited_seconds.
# `usage` has slots (legacy setting), compute (budget), slots_used (active
# workers), compute_used and running (active workers per class). Return None
# to admit, or why the request waits.
def admit(request, usage):
    return None

# Per-job credit spend and provider retries are measured over the preceding five
# minutes. Leave a dead band between healthy and pressured. Unknown pricing or
# worker activity cannot justify adding capacity.
def _slot_direction(signals):
    if signals["unknown_workers"]:
        return 0
    depth = signals["depth"]
    pressured = signals["credits"] >= 80 or signals["retries"] >= 2 or signals["backoff_ms"] >= 10000
    if pressured:
        # Don't recommend taking slots away from work that unblocks an open PR.
        return 0 if depth["unblock"] or depth["review"] else -1
    if signals["credits"] > 40 or signals["unpriced_calls"] or signals["retries"]:
        return 0
    if signals["active_cycle_ratio"] >= 0.8 and max(signals["slot_wait"].values()) > 0:
        return 1
    return 0

# Optional, read-only advisor. The dispatcher supplies an eligible Stormfile
# slot binding and two successive samples. It independently checks the step,
# cooldown, and any rollback. A returned dict is evidence, not a write.
def tune(sample):
    current = sample["current"]
    direction = _slot_direction(current["signals"])
    if direction == 0 or direction != _slot_direction(sample["previous"]["signals"]):
        return None
    value = current["current"] + direction
    if value < current["minimum"] or value > current["maximum"]:
        return None
    rollback = value == sample["rollback_value"]
    if rollback:
        reason = "Return to the prior slot value: sustained signals now favor reversing the observed change."
    elif direction > 0:
        reason = "Worker slots are busy and work is waiting only for a slot, without sustained provider or credit pressure."
    else:
        reason = "Sustained provider or credit pressure, with no unblock or review work in the admission queue."
    return {"value": value, "reason": reason, "rollback": rollback}
