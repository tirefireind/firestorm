# Deliver Contact Light's chit tickets, as a workflow. A job made from it is named for it.
#
# What it reads: chit's dispatch frontier, asked of chit itself (`chit ready`) about
# the shared chit tree, with what an operator holds and what an unlocked charter
# withholds. The job reads the frontier and starts no agent. This file is the job's
# first graph revision; after that the job's own revisions, edited in the console,
# are what runs.
workflow("cl-deliver", "Deliver every ready Contact Light chit ticket to trunk")

source(
    "frontier",
    "chit_frontier",
    "chit's ready frontier\nthe shared contact-light chit tree",
    repo = "contact-light/source",
    # The shared chit tree, where chit keeps the tickets and its record. Read only, in place.
    root = "~/Documents/hobby/contact-light/chit",
    every_seconds = 300,
    # Which milestones are read. None named: chit's own focus, its active milestones.
    scope = {"milestones": []},
)

node("ready", "Ready\nunclaimed, unblocked, in chit's order", "gate")
node("withheld", "Withheld\nheld by an operator, or its charter unlocked", "review")

edge("frontier", "ready", "every 5 min, or on trigger", "flow")
edge("frontier", "withheld", "", "review")
