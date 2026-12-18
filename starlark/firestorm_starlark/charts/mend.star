# Flake repair, as a workflow. A job made from it is named for it.
#
# This file is the whole definition: which failing tests are looked at, when one
# is the mender's turn, what the mender is told and may do, and how its work
# reaches trunk. It becomes the job's first graph revision; after that the job's
# own revisions, edited in the console, are what runs.
workflow("cl-mend", "Repair every Contact Light test that midden holds a flake span for on trunk")

# Where the work comes from: midden's worklist of `ci/flake` spans still in effect
# at the trusted branch's head. A span is a test known to fail from one commit on,
# opened by a hunter or absorbed by the suite's judge when the test first failed on
# trunk. The dispatcher reads the worklist on its schedule (or when asked: the
# console, MCP), sorts each span into whose turn it is, and starts one activation
# of `role` per free slot at the head of the trusted branch.
#
# Read only: nothing here opens or closes a span. A span closes when burn-in on
# trunk sees the repaired test hold up.
#
# Credentials are named, never held: env:NAME reads the dispatcher's
# environment, and an op:// reference is read from the password manager.
source(
    "flakes",
    "midden_flake_spans",
    "Flake spans in effect\ncontact-light/source at trunk",
    midden = "https://midden.tirefireind.us",
    midden_credential = "env:FIRESTORM_MIDDEN_TOKEN",
    forge = "https://git.tirefireind.us",
    repo = "contact-light/source",
    clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    # The account repairs are committed, pushed and opened as. The mender holds
    # this credential: it opens its own pull request.
    login = "claude",
    credential = "env:FIRESTORM_AUTHOR_TOKEN",
    role = "mender",
    every_seconds = 900,
    # Repairs in flight at once. Each is a long session on one test.
    slots = 1,
    # Which spans are looked at at all. `labels` and `exclude_labels` are globs over
    # the Bazel label; `only_spans` confines the source to the span ids named.
    scope = {"labels": [], "exclude_labels": [], "min_age_hours": 0},
    # How a repair is recognised and when it is given up on. A span's branch is
    # this prefix, its id and the test's name: an open pull request on it is the
    # repair, whoever started it.
    repair = {
        "branch_prefix": "arrdem/flake-",
        "author_name": "claude",
        "author_email": "claude@claude.ai",
        "max_pull_requests": 2,
        "burnin_days": 3,
        # Work in progress: no new repair starts while this many repair pull
        # requests are open. Following them up is not limited.
        "max_open": 6,
    },
    # An open repair pull request with a change request at its head, a conflict
    # with its base, or CI failing at its head once it has been reviewed (or has
    # waited `verdict_wait_hours` for a review) gets a follow-up: the same mender's
    # session, continued on its branch. The source labels the pull request
    # `hold_label` while the follow-up works, so the reviewers wait for the push,
    # and removes it when the follow-up ends. After `max_rounds` follow-ups at
    # different heads the pull request is the director's.
    follow_up = {"max_rounds": 3, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
    # What happens when a repair does not finish.
    retry = {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2},
    # The mender starts from this branch's head and reads its rules there.
    trusted_ref = "trunk",
    skill = ".claude/skills/test-repair/SKILL.md",
    # Mounted read-only beside the checkout.
    readable = ["~/Documents/hobby/contact-light/docs"],
)

# Persona bindings live in this graph bundle's versioned pointer map.

# Inputs are the only values passed to each role's external Jinja template.
def input_manifest():
    return {
        "mender": ["repo", "span", "label", "branch", "trusted_ref", "trusted_sha", "judged_sha", "open_sha", "opened_at", "opened_by", "reason", "absorbed", "signal", "midden_url", "attempts", "skill", "login", "author_name", "author_email", "push_url", "hold_label", "branch_sha", "follow_up", "resumed"],
    }

# One of the source's fixed checkouts, put at the head of the trusted branch for
# the repair's branch to be cut from. A slot's path never changes, so its build
# outputs are warm for the next repair.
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

# Seconds per tool call. Repeating a test on shared workers is the longest thing a repair runs.
def tool_timeout_policy():
    return {
        "mender": {"default": 1800, "bash": 3600},
    }

node("policy", "Whose turn\nscope, open repair, burn-in, attempts", "dispatcher")
node("mender", "Mender\n{occupied}/{slots} slots, checkout at trunk head", "pool")
node("outcome", "Outcome\na pull request, or nothing to repair", "gate")
node("follow_up", "Follow-up\nthe same session, on the same branch,\nheld with the wip label", "pool")
node("pull_request", "Repair pull request\nopened by the mender, confirmed on the forge", "work")
node("review", "Review and merge\nthe review job's critic, then the merge queue", "review")
node("burnin", "Burn-in on trunk\ncloses the span when the test holds up", "gate")
node("director", "Director\nnothing to repair, repeated failure,\na repair that did not hold", "review")

edge("flakes", "policy", "every 15 min, or on trigger", "flow")
edge("policy", "mender", "mender's turn", "flow")
edge("mender", "outcome", "", "flow")
edge("outcome", "pull_request", "pull request", "flow")
edge("outcome", "director", "no fix", "review")
edge("pull_request", "review", "", "flow")
edge("review", "follow_up", "changes requested, conflict, CI failing", "return")
edge("follow_up", "review", "pushed", "flow")
edge("follow_up", "director", "pushed nothing, or 3 rounds", "review")
edge("review", "director", "approved: queue it", "review")
edge("review", "burnin", "merged", "flow")
edge("burnin", "flakes", "span closes", "review_feedback")
edge("burnin", "director", "still open after 3 days", "review")
