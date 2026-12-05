# What this Firestorm instance runs at once, across every job, and in what order.
#
# Every job's source offers the work it found as requests. The dispatcher admits
# them against this policy: the highest-priority class first, oldest first within
# a class, while the instance has slots and compute to spare and each job has a
# free slot of its own. This file is the instance's first policy revision; after
# that the revisions saved in the console are what runs.

# Agents running at once across all jobs, and the compute units they may hold.
capacity(slots = 6, compute = 8)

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

# Optional: hold one request against the instance's load. `request` has job, key,
# class, role, compute and waited_seconds; `usage` has slots, compute, slots_used,
# compute_used and running (per class). Return None to admit, or why it waits.
def admit(request, usage):
    return None
