# A supervisor: a head agent the director talks to, working toward one goal by asking
# Firestorm for implementers and for supervisors under it. It writes no code and runs
# no tests itself.
#
# This file is the template every supervisor job starts from. Starting a supervisor,
# from the console or from another supervisor, fills in its name, goal, parent,
# readable paths and branch namespace and saves that as the job's revision; after
# that the job's own revisions, edited in the console, are what runs.
workflow("sv-template", "Work toward one goal the director gave, through other agents")

source(
    "goal",
    "supervisor",
    "A goal\nfrom the director or a supervisor above",
    title = "Template",
    goal = "Wait for the director's goal.",
    # The supervisor this one answers to, if any: it hears when this one finishes.
    parent = "",
    forge = "https://git.tirefireind.us",
    repo = "contact-light/source",
    clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    # The account branches and pull requests are made, pushed and merged as.
    login = "claude",
    credential = "env:FIRESTORM_AUTHOR_TOKEN",
    role = "supervisor",
    trusted_ref = "trunk",
    every_seconds = 60,
    # Implementers of this supervisor's tasks running at once. The instance policy
    # bounds every supervisor together.
    slots = 4,
    # One token stays with each open assignment, including while it waits for review or CI.
    # The director can change the shared total and the implementer, finisher and supervisor ceilings.
    allocation = {"tokens": 4},
    # Paths outside the repository its agents may read: the book, a goal's documents.
    readable = [],
    repair = {
        # Task branches, and the namespace of the branches the head makes.
        "branch_prefix": "arrdem/sv-template-",
        "author_name": "claude",
        "author_email": "claude@claude.ai",
        "max_pull_requests": 3,
        "burnin_days": 1,
        "max_open": 12,
    },
    follow_up = {"max_rounds": 5, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
    retry = {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2},
)

# An implementer is a mender on a task the head wrote.
persona_template("mender", "prompts/implementer.md.j2")

def input_manifest():
    return {
        "supervisor": ["job", "title", "goal", "parent", "repo", "forge_url", "trusted_ref", "trusted_sha", "checkout", "readable", "branch_prefix", "login", "slots", "resumed", "state"],
        "mender": ["repo", "goal", "span", "label", "brief", "branch", "trusted_ref", "trusted_sha", "attempts", "login", "author_name", "author_email", "push_url", "hold_label", "branch_sha", "follow_up", "resumed", "wip"],
    }

def head_enter(inputs):
    return {"kind": "review_checkout", "slot": inputs["slot"], "commit": inputs["head_sha"]}

def head_exit(lease):
    return {"kind": "review_checkout", "slot": lease["slot"]}

def implementer_enter(inputs):
    return {"kind": "repair_checkout", "slot": inputs["slot"], "commit": inputs["head_sha"], "branch": inputs["branch"]}

def implementer_exit(lease):
    return {"kind": "repair_checkout", "slot": lease["slot"]}

resource_providers = {
    "supervisor": {"workspace": struct(kind = "review_checkout", enter = head_enter, exit = head_exit)},
    "mender": {"workspace": struct(kind = "repair_checkout", enter = implementer_enter, exit = implementer_exit)},
}

def resource_manifest():
    return {role: {name: provider.kind for name, provider in bindings.items()} for role, bindings in resource_providers.items()}

def resource_enter(role, name, inputs):
    return resource_providers[role][name].enter(inputs)

def resource_exit(role, name, lease):
    return resource_providers[role][name].exit(lease)

def tool_timeout_policy():
    return {
        "supervisor": {"default": 120},
        "mender": {"default": 1800, "bash": 3600},
    }

node("head", "Head\nthe director talks to it", "dispatcher")
node("tasks", "Implementers\n{occupied}/{slots} slots, one task each", "pool")
node("pulls", "Pull requests\nagainst the head's branches", "work")
node("review", "Review\nthe review job's critic", "review")
node("merge", "Merge\napproved at head and CI green", "gate")
node("children", "Supervisors under it", "pool")
node("director", "Director\nthe integration pull request is yours", "review")

edge("goal", "head", "", "flow")
edge("head", "tasks", "spawn a task", "flow")
edge("head", "children", "spawn a supervisor", "flow")
edge("tasks", "pulls", "opens", "flow")
edge("pulls", "review", "", "flow")
edge("review", "tasks", "changes requested, conflict, CI failing", "return")
edge("review", "merge", "approved", "flow")
edge("merge", "head", "merged: the head hears", "review_feedback")
edge("children", "head", "finished: the head hears", "review_feedback")
edge("head", "director", "asks, or finishes", "review")
