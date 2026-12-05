"""Source workflow charts declare where work comes from and validate every setting on load."""

from __future__ import annotations

import json
from pathlib import Path

import jinja2
import pytest
from jinja2 import meta

from firestorm.bundles.personas import default_persona
from firestorm.driver.main import _config, _source_jobs
from firestorm.store import Store
from firestorm.watch.config import resolve_credential, validate_source
from firestorm.workflow import OrchestrationWorkflow, packaged_chart, source_charts

REVIEW = packaged_chart("review")
OPTIONS = {
    "forge": "https://forge",
    "repo": "o/r",
    "clone": "ssh://forge/o/r.git",
    "login": "claude-reviewer",
    "credential": "env:REVIEWER",
    "role": "critic",
}
MENDING = {
    "midden": "https://midden",
    "midden_credential": "env:MIDDEN",
    "forge": "https://forge",
    "repo": "o/r",
    "clone": "ssh://forge/o/r.git",
    "login": "claude",
    "credential": "env:AUTHOR",
    "role": "mender",
}


def load(source: str) -> OrchestrationWorkflow:
    workflow = OrchestrationWorkflow()
    workflow.load(source=source)
    return workflow


def redeclared(call: str) -> str:
    start, end = REVIEW.index("source(\n"), REVIEW.index("\n)\n", REVIEW.index("source(\n")) + 3
    return REVIEW[:start] + call + "\n" + REVIEW[end:]


@pytest.mark.parametrize(
    ("chart_name", "expected_name", "expected_roles", "source_name", "source_kind"),
    [
        ("review", "cl-review", ("critic",), "pulls", "forgejo_pull_requests"),
        ("mend", "cl-mend", ("mender",), "flakes", "midden_flake_spans"),
        ("isolated", "cl-isolated", ("mender",), "isolated", "sinbin_ledger"),
        ("deliver", "cl-deliver", (), "frontier", "chit_frontier"),
        ("supervise", "sv-template", ("supervisor", "mender"), "goal", "supervisor"),
    ],
)
def test_packaged_source_charts_load_and_satisfy_persona_manifests(
    chart_name: str, expected_name: str, expected_roles: tuple[str, ...], source_name: str, source_kind: str
) -> None:
    workflow = load(packaged_chart(chart_name))
    assert workflow.name == expected_name
    assert set(workflow.roles) == set(expected_roles)
    [(name, entry)] = workflow.sources.items()
    assert (name, entry["kind"]) == (source_name, source_kind)
    for role in expected_roles:
        if role in workflow.inputs:
            _cfg, template = default_persona(role, workflow.persona_templates.get(role))
            used = meta.find_undeclared_variables(jinja2.Environment().parse(template))
            assert used <= set(workflow.inputs[role])
    if chart_name == "review":
        assert "pulls [" in workflow.dot({"slots": 3, "occupied": 1})


@pytest.mark.parametrize(
    ("chart", "role", "kind", "timeouts"),
    [
        ("review", "critic", "review_checkout", {"default": 1800, "bash": 900}),
        ("mend", "mender", "repair_checkout", {"default": 1800, "bash": 3600}),
        ("isolated", "mender", "repair_checkout", {"default": 1800, "bash": 3600}),
        ("supervise", "supervisor", "review_checkout", {"default": 120}),
        ("supervise", "mender", "repair_checkout", {"default": 1800, "bash": 3600}),
    ],
)
def test_saved_chart_resource_hooks_round_trip_the_checkout_lease(
    chart: str, role: str, kind: str, timeouts: dict[str, int]
) -> None:
    workflow = load(packaged_chart(chart))
    assert workflow.resources[role]["workspace"] == kind
    assert workflow.tool_timeouts[role] == timeouts

    commit = "a4" * 20
    branch = "example/work"
    lease = workflow.resource_enter(role, "workspace", {"slot": 2, "head_sha": commit, "branch": branch})
    expected = {"kind": kind, "slot": 2, "commit": commit}
    if kind == "repair_checkout":
        expected["branch"] = branch
    assert lease == expected
    assert workflow.resource_exit(role, "workspace", lease) == {"kind": kind, "slot": 2}


def test_packaged_chart_rejects_path_traversal_and_invalid_source_declarations() -> None:
    with pytest.raises(ValueError, match="invalid chart name"):
        packaged_chart("../secrets")
    minimal = ", ".join(f'{key} = "{value}"' for key, value in OPTIONS.items())
    for source_text, complaint in (
        (redeclared('source("pulls", "rss_feed", "Feed", url = "https://example")'), "unknown kind 'rss_feed'"),
        (redeclared('source("pulls", "forgejo_pull_requests", "Pulls", repo = "o/r")'), "forge is required"),
        (
            redeclared(f'source("pulls", "forgejo_pull_requests", "Pulls", {minimal})'.replace("critic", "mender")),
            "feeds the critic role",
        ),
        (redeclared(f'source("pulls", "forgejo_pull_requests", "Pulls", {minimal})\n' * 2), "duplicate workflow node"),
        (
            REVIEW.replace("def tool_timeout_policy():", "def unused():"),
            "declares input_manifest and tool_timeout_policy",
        ),
    ):
        with pytest.raises(ValueError, match=complaint):
            load(source_text)


def test_source_settings_and_credentials_are_validated_and_never_leaked() -> None:
    review = validate_source(
        "pulls",
        "forgejo_pull_requests",
        {
            **OPTIONS,
            "scope": {"max_age_hours": 48, "active_within_hours": 72, "exclude_labels": ["stale"]},
            "hold": {"labels": ["wip"], "expires_hours": 6},
            "readable": ["~/book"],
            "verdict": {"dry_run": True, "sign": False},
        },
    )
    assert (review.policy.max_age_seconds, review.policy.hold_expires_seconds, review.dry_run) == (172800, 21600, True)
    assert review.readable_paths == (Path.home() / "book",)
    assert resolve_credential(review.credential, {"REVIEWER": "s3cret"}) == "s3cret"
    assert "s3cret" not in repr(review)
    with pytest.raises(ValueError, match="environment variable REVIEWER is empty"):
        resolve_credential(review.credential, {})

    mend = validate_source("flakes", "midden_flake_spans", {**MENDING, "midden_forge": "elsewhere"})
    assert mend.binding != validate_source("flakes", "midden_flake_spans", MENDING).binding

    for kind, base, change, complaint in (
        ("forgejo_pull_requests", OPTIONS, {"debounce": 5}, "unknown settings"),
        ("forgejo_pull_requests", OPTIONS, {"every_seconds": 1}, "at least 30"),
        ("forgejo_pull_requests", OPTIONS, {"credential": "hunter2"}, "credential names where the token is"),
        (
            "forgejo_pull_requests",
            OPTIONS,
            {"scope": {"exclude_labels": ["wip"]}, "hold": {"labels": ["wip"]}},
            "both exclude and hold",
        ),
        ("midden_flake_spans", MENDING, {"role": "critic"}, "feeds the mender role"),
        ("midden_flake_spans", MENDING, {"midden_credential": "hunter2"}, "midden_credential names where the token is"),
        ("midden_flake_spans", MENDING, {"repair": {"branch_prefix": "flake"}}, "ending in / or -"),
        ("midden_flake_spans", MENDING, {"agent_credential": False}, "holds the forge credential"),
    ):
        with pytest.raises(ValueError, match=complaint):
            validate_source("src", kind, {**base, **change})


def test_store_validates_graph_revisions_and_preserves_source_job_edits(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    assert _source_jobs(store) == []
    assert list(source_charts()) == ["deliver", "isolated", "mend", "review"]
    assert store.create_source_job("review") == {
        "job_id": "cl-review",
        "graph_revision": 1,
        "created": True,
        "replaced_baseline": False,
    }
    assert _source_jobs(store) == ["cl-review"]

    with pytest.raises(ValueError, match="every_seconds must be an integer of at least 30"):
        store.add_graph_bundle(
            "cl-review",
            expected_revision=1,
            persona_refs={"critic": 1},
            note="too fast",
            source=REVIEW.replace("every_seconds = 300", "every_seconds = 5"),
        )
    with pytest.raises(ValueError, match="graph needs one versioned pointer per persona"):
        store.add_graph_bundle(
            "cl-review", expected_revision=1, persona_refs={"critic": 1, "mender": 1}, note="mixed", source=REVIEW
        )

    edited = REVIEW.replace("every_seconds = 300", "every_seconds = 600")
    assert store.add_graph_bundle(
        "cl-review", expected_revision=1, persona_refs={"critic": 1}, note="ten minutes", source=edited
    ) == {"graph_revision": 2}
    store.db.close()

    reopened = Store(tmp_path / "web.sqlite3")
    try:
        assert _source_jobs(reopened) == ["cl-review"]
        assert reopened.create_source_job("review") == {
            "job_id": "cl-review",
            "graph_revision": 2,
            "created": False,
            "replaced_baseline": False,
        }
        assert reopened.graph_bundle("cl-review")["source"] == edited
    finally:
        reopened.db.close()


def test_dispatch_config_rejects_inline_watches(tmp_path: Path) -> None:
    path = tmp_path / "config.json"
    base = {"instance_root": str(tmp_path), "web_state": str(tmp_path / "web.sqlite3")}
    path.write_text(json.dumps(base))
    assert _config(path)[0] == tmp_path.absolute()
    path.write_text(json.dumps({**base, "watches": [{"id": "cl-review", "repo": "o/r"}]}))
    with pytest.raises(ValueError, match="configured by its workflow's source"):
        _config(path)
