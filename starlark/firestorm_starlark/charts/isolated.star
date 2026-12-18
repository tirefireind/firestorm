# Free Contact Light's tests from isolated CI workers, one at a time, as a workflow.
# A job made from it is named for it.
#
# Where the work comes from: the repository's remove-only sinbin ledger of the
# tests still allowed an isolated worker. Each entry is one test to repair so it
# runs reliably on shared workers; it is done when the entry is gone from the
# ledger at trunk, which the repository's CI fixer does when the repair lands.
# This file is the job's first graph revision; after that the job's own
# revisions, edited in the console, are what runs.
workflow("cl-isolated", "Free every Contact Light test that reserves an isolated CI worker")

source(
    "isolated",
    "sinbin_ledger",
    "Tests on the isolated-worker ledger\ncontact-light/source at trunk",
    # Read at the trusted branch's head from this source's own clone. Read only.
    ledger = "tools/ci/isolated/isolated-tests.sinbin",
    forge = "https://git.tirefireind.us",
    repo = "contact-light/source",
    clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    # The account repairs are committed, pushed and opened as.
    login = "claude",
    credential = "env:FIRESTORM_AUTHOR_TOKEN",
    role = "mender",
    every_seconds = 900,
    slots = 2,
    # Which entries are worked. `labels` and `exclude_labels` are globs over the
    # test label; `only_spans` confines the source to Firestorm's numbers for entries.
    scope = {"labels": [], "exclude_labels": []},
    repair = {
        "branch_prefix": "arrdem/isolated-",
        "author_name": "claude",
        "author_email": "claude@claude.ai",
        "max_pull_requests": 2,
        # A merged repair lowers the ledger in its own pull request, so the entry
        # should be gone from trunk at once; a day is generous.
        "burnin_days": 1,
        "max_open": 4,
    },
    follow_up = {"max_rounds": 3, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
    retry = {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2},
    trusted_ref = "trunk",
    skill = ".claude/skills/test-repair/SKILL.md",
    readable = ["~/Documents/hobby/contact-light/docs"],
)

# The mender here frees a test from its worker rather than repairing a flake.
persona_template("mender", "prompts/isolated.md.j2")

def input_manifest():
    return {
        "mender": ["repo", "span", "label", "branch", "trusted_ref", "trusted_sha", "ledger_path", "item_url", "attempts", "skill", "login", "author_name", "author_email", "push_url", "hold_label", "branch_sha", "follow_up", "resumed"],
    }

def mender_enter(inputs):
    return {"kind": "repair_checkout", "slot": inputs["slot"], "commit": inputs["head_sha"], "branch": inputs["branch"]}

def mender_exit(lease):
    return {"kind": "repair_checkout", "slot": lease["slot"]}

resource_providers = {
    "mender": {"workspace": struct(kind = "repair_checkout", enter = mender_enter, exit = mender_exit)},
}

def resource_manifest():
    return {role: {name: provider.kind for name, provider in bindings.items()} for role, bindings in resource_providers.items()}

def resource_enter(role, name, inputs):
    return resource_providers[role][name].enter(inputs)

def resource_exit(role, name, lease):
    return resource_providers[role][name].exit(lease)

# Repeating a test under contention is the longest thing a repair runs.
def tool_timeout_policy():
    return {
        "mender": {"default": 1800, "bash": 3600},
    }

node("policy", "Whose turn\nscope, open repair, attempts", "dispatcher")
node("mender", "Mender\n{occupied}/{slots} slots, checkout at trunk head", "pool")
node("outcome", "Outcome\na pull request, or the reservation is needed", "gate")
node("follow_up", "Follow-up\nthe same session, on the same branch,\nheld with the wip label", "pool")
node("pull_request", "Repair pull request\nlowers the ledger itself", "work")
node("review", "Review and merge\nthe review job's critic, then the merge queue", "review")
node("director", "Director\nkeep the reservation, repeated failure", "review")

edge("isolated", "policy", "every 15 min, or on trigger", "flow")
edge("policy", "mender", "mender's turn", "flow")
edge("mender", "outcome", "", "flow")
edge("outcome", "pull_request", "pull request", "flow")
edge("outcome", "director", "no fix", "review")
edge("pull_request", "review", "", "flow")
edge("review", "follow_up", "changes requested, conflict, CI failing", "return")
edge("follow_up", "review", "pushed", "flow")
edge("follow_up", "director", "pushed nothing, or 3 rounds", "review")
edge("review", "director", "approved: queue it", "review")
edge("review", "isolated", "merged: the entry leaves the ledger", "review_feedback")
