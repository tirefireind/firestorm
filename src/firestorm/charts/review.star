# Pull request review, as a workflow. A job made from it is named for it.
#
# This file is the whole definition: where the work comes from, when a pull
# request is the reviewer's turn, what the reviewer is told, what it may wait on,
# and where its verdict goes. It becomes the job's first graph revision; after
# that the job's own revisions, edited in the console, are what runs.
workflow("cl-review", "Review every Contact Light pull request that is the reviewer's turn")

# Where the work comes from. The dispatcher polls a source on its schedule (or
# when asked: the console, a forge webhook, or MCP), sorts each item into whose
# turn it is, and starts one activation of `role` per free slot for the items
# that are the reviewer's.
#
# The credential is named, never held: env:NAME reads the dispatcher's
# environment, and an op:// reference is read from the password manager.
source(
    "pulls",
    "forgejo_pull_requests",
    "Open pull requests\ncontact-light/source",
    forge = "https://git.tirefireind.us",
    repo = "contact-light/source",
    clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    login = "claude-reviewer",
    credential = "env:FIRESTORM_REVIEWER_TOKEN",
    role = "critic",
    every_seconds = 300,
    slots = 3,
    # Which pull requests are looked at at all.
    scope = {
        "active_within_hours": 72,
        "exclude_labels": ["stale: needs rework", "do not merge"],
    },
    # A label an author sets while a branch is moving. A lease: it lapses when
    # the pull request has had no activity for this long.
    hold = {"labels": ["wip"], "expires_hours": 12},
    # When a head is ready to be read: once it has stopped moving. CI is not waited for:
    # whether the tests pass is CI's and the merge queue's to say, not the reviewer's.
    ready = {"quiet_seconds": 300},
    # What becomes of a verdict.
    verdict = {"max_change_requests": 3, "sign": True, "dry_run": False},
    # What happens when a review does not finish.
    retry = {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 4, "nudges": 2},
    # The reviewer reads its rules from this branch, never from the pull request.
    trusted_ref = "trunk",
    skill = ".claude/skills/pr-review/SKILL.md",
    # Mounted read-only beside the checkout.
    readable = ["~/Documents/hobby/contact-light/docs"],
    # The reviewer gets the same forge token, to read threads and CI logs.
    agent_credential = True,
)

# Persona bindings live in this graph bundle's versioned pointer map.

# Inputs are the only values passed to each role's external Jinja template.
def input_manifest():
    return {
        "critic": ["repo", "pr", "title", "author", "head_ref", "head_sha", "base_ref", "base_sha", "merge_base", "trusted_ref", "trusted_sha", "labels", "ci_state", "ci_contexts", "last_reviewed_sha", "skill", "instruction_files", "diff_stat", "diff_patch", "diff_patch_omitted", "diff_check", "trusted_docs", "trusted_docs_in_system", "ci_failure_tails", "forge_access", "body", "reviews", "requested_by", "request_note"],
    }

# One of the source's fixed checkouts, put at the commit under review. A slot's
# path never changes, so its build outputs are warm for the next review.
def critic_enter(inputs):
    return {"kind": "review_checkout", "slot": inputs["slot"], "commit": inputs["head_sha"]}

def critic_exit(lease):
    return {"kind": "review_checkout", "slot": lease["slot"]}

resource_providers = {
    "critic": {"workspace": struct(kind = "review_checkout", enter = critic_enter, exit = critic_exit)},
}

def resource_manifest():
    return {role: {name: provider.kind for name, provider in bindings.items()} for role, bindings in resource_providers.items()}

def resource_enter(role, name, inputs):
    return resource_providers[role][name].enter(inputs)

def resource_exit(role, name, lease):
    return resource_providers[role][name].exit(lease)

# Seconds per tool call. A focused Bazel test is the longest thing a review runs.
def tool_timeout_policy():
    return {
        "critic": {"default": 1800, "bash": 900},
    }

node("policy", "Whose turn\nscope, hold, verdict at head, CI, quiet", "dispatcher")
node("critic", "Critic\n{occupied}/{slots} slots, sandboxed checkout", "pool")
node("verdict", "Verdict\napprove, request changes, no verdict", "gate")
node("ci_gate", "CI at the reviewed head\nsuccess or warning", "gate")
node("forge_review", "Review posted\nbound to the commit", "work")
node("author", "Author\npush, or remove the hold", "review")
node("director", "Director\ndiverged, no verdict, approved", "review")

edge("pulls", "policy", "every 5 min, or on trigger", "flow")
edge("policy", "critic", "reviewer's turn", "flow")
edge("critic", "verdict", "", "flow")
edge("verdict", "forge_review", "request changes", "flow")
edge("verdict", "ci_gate", "approve", "flow")
edge("ci_gate", "forge_review", "passing", "flow")
edge("ci_gate", "policy", "held until CI passes", "return")
edge("verdict", "director", "no verdict", "review")
edge("forge_review", "author", "changes requested", "review")
edge("forge_review", "director", "approved", "review")
edge("author", "pulls", "new head", "review_feedback")
