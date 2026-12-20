"""Jobs for tests, written as the rows a store holds rather than made by a source.

`add_job` writes a bare job row: a job a test needs to exist, with nothing driving it.

`seed_graph_job` writes a job as a graph revision and a default persona for each of its roles,
the shape jobs had before Stormfiles. No live path writes a first graph revision any more; the
watch service still binds and runs them, and imports one into storm settings once an applied
Stormfile covers its job, and these rows are how tests reach that code. The `*_graph` builders
are the smallest graph workflows it will bind for each kind of source, around the `source(...)`
call a test writes.
"""

from __future__ import annotations

import json

from firestorm.bundles.personas import default_persona
from firestorm.store import Store
from firestorm.watch.commands import _default_supervisor_defaults
from firestorm.workflow import OrchestrationWorkflow

#: The inputs each packaged persona template reads, by the kind of work it is given.
REVIEW_INPUTS = (
    "repo", "pr", "title", "author", "head_ref", "head_sha", "base_ref", "base_sha", "merge_base", "trusted_ref",
    "trusted_sha", "labels", "ci_state", "ci_contexts", "last_reviewed_sha", "authoritative_assignment",
    "incremental_diff", "skill", "instruction_files",
    "diff_stat", "diff_patch", "diff_patch_omitted", "diff_check", "trusted_docs", "trusted_docs_in_system",
    "ci_failure_tails", "forge_access", "body", "reviews", "requested_by", "request_note",
)  # fmt: skip
_REPAIR_COMMON = (
    "attempts", "skill", "login", "author_name", "author_email", "push_url", "hold_label", "branch_sha",
    "follow_up", "resumed",
)  # fmt: skip
MEND_INPUTS = (
    "repo", "span", "label", "branch", "trusted_ref", "trusted_sha", "judged_sha", "open_sha", "opened_at",
    "opened_by", "reason", "absorbed", "signal", "midden_url", *_REPAIR_COMMON,
)  # fmt: skip
LEDGER_INPUTS = (
    "repo",
    "span",
    "label",
    "branch",
    "trusted_ref",
    "trusted_sha",
    "ledger_path",
    "item_url",
    *_REPAIR_COMMON,
)

#: A checkout lease at the commit to work on; a repair checkout also carries its branch.
_RESOURCE_HOOKS = """
def resource_manifest():
    return {role: {"workspace": kind} for role, kind in _KINDS.items()}

def resource_enter(role, name, inputs):
    lease = {"kind": _KINDS[role], "slot": inputs["slot"], "commit": inputs["head_sha"]}
    if _KINDS[role] == "repair_checkout":
        lease["branch"] = inputs["branch"]
    return lease

def resource_exit(role, name, lease):
    return {"kind": lease["kind"], "slot": lease["slot"]}
"""


def graph(
    name: str,
    objective: str,
    source: str,
    *,
    roles: dict[str, tuple[tuple[str, ...], str, dict[str, int]]] | None = None,
    persona_templates: dict[str, str] | None = None,
) -> str:
    """A graph workflow around one `source(...)` call. `roles` gives each role the source starts
    its inputs, its workspace kind and its tool timeouts; a source that starts none has no roles."""
    lines = [f"workflow({json.dumps(name)}, {json.dumps(objective)})", source.rstrip("\n")]
    lines += [
        f"persona_template({json.dumps(role)}, {json.dumps(path)})" for role, path in (persona_templates or {}).items()
    ]
    if roles:
        inputs = {role: list(names) for role, (names, _kind, _timeouts) in roles.items()}
        kinds = {role: kind for role, (_names, kind, _timeouts) in roles.items()}
        timeouts = {role: values for role, (_names, _kind, values) in roles.items()}
        lines += [
            f"def input_manifest():\n    return {json.dumps(inputs)}",
            f"def tool_timeout_policy():\n    return {json.dumps(timeouts)}",
            f"_KINDS = {json.dumps(kinds)}",
            _RESOURCE_HOOKS.strip("\n"),
        ]
    first = source.split('"', 2)[1]
    lines += ['node("work", "Work", "pool")', f'edge({json.dumps(first)}, "work", "", "flow")']
    return "\n".join(lines) + "\n"


#: A review source's settings, as a whole graph workflow would have declared them.
REVIEW_OPTIONS = {
    "forge": "https://forge.example",
    "repo": "o/r",
    "clone": "ssh://forge.example/o/r.git",
    "login": "claude-reviewer",
    "credential": "env:FIRESTORM_REVIEWER_TOKEN",
    "role": "critic",
    "every_seconds": 300,
    "slots": 3,
    "scope": {"active_within_hours": 72, "exclude_labels": ["stale: needs rework", "do not merge"]},
    "hold": {"labels": ["wip"], "expires_hours": 12},
    "ready": {"quiet_seconds": 300},
    "verdict": {"max_change_requests": 3, "sign": True, "dry_run": False},
    "retry": {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 4, "nudges": 2},
    "trusted_ref": "trunk",
    "skill": ".claude/skills/pr-review/SKILL.md",
    "agent_credential": True,
}


def source_call(name: str, kind: str, label: str, options: dict) -> str:
    """A `source(...)` call declaring these settings."""
    return f"source({json.dumps(name)}, {json.dumps(kind)}, {json.dumps(label)}, %s)\n" % ", ".join(
        f"{key} = {value!r}" for key, value in options.items()
    )


def review_source(**options) -> str:
    """A review source with `REVIEW_OPTIONS`, as changed by `options`."""
    return source_call("pulls", "forgejo_pull_requests", "Open pull requests", {**REVIEW_OPTIONS, **options})


def review_graph(source: str, name: str = "cl-review") -> str:
    return graph(
        name,
        "Review every pull request that is the reviewer's turn",
        source,
        roles={"critic": (REVIEW_INPUTS, "review_checkout", {"default": 1800, "bash": 900})},
    )


def mend_graph(source: str, name: str = "cl-mend") -> str:
    return graph(
        name,
        "Repair every test that midden holds a flake span for on trunk",
        source,
        roles={"mender": (MEND_INPUTS, "repair_checkout", {"default": 1800, "bash": 3600})},
    )


def ledger_graph(source: str, name: str = "cl-isolated") -> str:
    return graph(
        name,
        "Free every test that reserves an isolated CI worker",
        source,
        roles={"mender": (LEDGER_INPUTS, "repair_checkout", {"default": 1800, "bash": 3600})},
        persona_templates={"mender": "prompts/isolated.md.j2"},
    )


def frontier_graph(source: str, name: str = "cl-deliver") -> str:
    return graph(name, "Deliver every ready chit ticket to trunk", source)


def supervisor_graph(name: str, options: dict) -> str:
    """A supervisor saved as a graph workflow, its source declaring `options`; its inputs are those
    a supervisor storm's actor defaults give."""
    inputs = _default_supervisor_defaults()["inputs"]
    return graph(
        name,
        "Work toward one goal the director gave, through other agents",
        source_call("goal", "supervisor", "A goal", options),
        roles={
            "supervisor": (tuple(inputs["supervisor"]), "review_checkout", {"default": 120}),
            "mender": (tuple(inputs["mender"]), "repair_checkout", {"default": 1800, "bash": 3600}),
        },
        persona_templates={"mender": "prompts/implementer.md.j2"},
    )


EMPTY_GRAPH = 'workflow("empty", "Empty")\nnode("n", "n", "work")\n'


def add_job(
    store: Store,
    job_id: str,
    title: str,
    tracker: str,
    *,
    dispatch_managed: bool = False,
    project: str | None = None,
    forge: str = "",
) -> None:
    """A bare job row. Its project is the repository its tracker names, unless given."""
    target = tracker.partition(":")[2]
    if project is None and "/" in target:
        project = target
    with store.q.transaction(mode="IMMEDIATE") as tx:
        tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=int(dispatch_managed))
        if project:
            tx.set_job_project(job_id=job_id, project=project, forge=forge.rstrip("/"))


def seed_graph_job(
    store: Store,
    job_id: str,
    title: str,
    tracker: str,
    source: str,
    *,
    dispatch_managed: bool = False,
    configured_source: str | None = None,
    note: str = "",
) -> int:
    """Write `source` as the job's first graph revision, with a default persona for each of its
    roles, and `configured_source`, when given, as its second. Returns its current graph revision."""
    workflow = OrchestrationWorkflow()
    workflow.load(source=source)
    with store.q.transaction(mode="IMMEDIATE") as tx:
        if store.job(job_id):
            raise ValueError(f"there is already a job {job_id}")
        tx.upsert_job(id=job_id, title=title, tracker=tracker, dispatch_managed=int(dispatch_managed))
        for role in workflow.roles:
            config, template = default_persona(role, workflow.persona_templates.get(role))
            tx.insert_actor_bundle(
                job_id=job_id,
                role=role,
                revision=1,
                config=json.dumps(config, sort_keys=True),
                template_source=template,
                note="Baseline",
            )
        tx.insert_graph_revision(
            job_id=job_id,
            revision=1,
            source=source,
            actor_refs=json.dumps(dict.fromkeys(workflow.roles, 1), sort_keys=True),
            note="Baseline",
        )
        if len(workflow.sources) == 1:
            [entry] = workflow.sources.values()
            settings = entry["settings"]
            tx.set_job_project(job_id=job_id, project=settings.repo, forge=settings.forgejo_url.rstrip("/"))
    if configured_source is None:
        return 1
    return store.add_graph_bundle(
        job_id,
        expected_revision=1,
        source=configured_source,
        persona_refs=dict.fromkeys(workflow.roles, 1),
        note=note or "configured",
    )["graph_revision"]


def seed_storm(store: Store, job_id: str, title: str, tracker: str, source: str) -> dict:
    """A graph job whose settings and actor defaults are already imported into storm settings, as the
    service imports them once an applied Stormfile covers it. Returns its storm settings."""
    seed_graph_job(store, job_id, title, tracker, source)
    return store.import_storm_configuration(job_id, store.current_graph_bundle(job_id))
