"""Source workflows declare where work comes from and validate every setting on load."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from job_fixtures import (
    frontier_graph,
    ledger_graph,
    mend_graph,
    review_graph,
    review_source,
    seed_graph_job,
    source_call,
    supervisor_graph,
)

from firestorm.bundles.personas import ActorProfile
from firestorm.driver.main import _config, _source_jobs
from firestorm.plugins.saved import source_kinds
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch import config as watch_config
from firestorm.watch.config import resolve_credential, validate_source
from firestorm.workflow import SavedGraph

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
    "repair": {"branch_prefix": "bot/flake-"},
}
REVIEW = review_graph(review_source(**OPTIONS))
LEDGER = {**{key: value for key, value in MENDING.items() if not key.startswith("midden")}, "ledger": "l.sinbin"}
FRONTIER = {"repo": "o/r", "root": "/shared/chit"}
COORDINATOR = {**OPTIONS, "role": "supervisor", "goal": "Go", "repair": MENDING["repair"]}
GRAPHS = {
    "review": REVIEW,
    "mend": mend_graph(source_call("flakes", "midden_flake_spans", "Flake spans", MENDING)),
    "isolated": ledger_graph(source_call("isolated", "sinbin_ledger", "Isolated ledger", LEDGER)),
}


def load(source: str) -> SavedGraph:
    workflow = SavedGraph()
    workflow.load(source=source)
    return workflow


def redeclared(call: str) -> str:
    return review_graph(call)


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
def test_saved_graph_resource_hooks_round_trip_the_checkout_lease(
    chart: str, role: str, kind: str, timeouts: dict[str, int]
) -> None:
    if chart == "supervise":
        options = commands._supervisor_options(
            job_id="sv-x", title="X", goal="Go", project={"name": "o/r", "forge": "https://forge"}
        )
        workflow = load(supervisor_graph("sv-x", options))
    else:
        workflow = load(GRAPHS[chart])
    actor = workflow.actors[role]
    assert actor.resources["workspace"] == kind
    assert actor.tool_timeouts == timeouts

    commit = "a4" * 20
    branch = "example/work"
    lease = workflow.resource_enter(role, "workspace", {"slot": 2, "head_sha": commit, "branch": branch})
    expected = {"kind": kind, "slot": 2, "commit": commit}
    if kind == "repair_checkout":
        expected["branch"] = branch
    assert lease == expected
    assert workflow.resource_exit(role, "workspace", lease) == {"kind": kind, "slot": 2}


@pytest.mark.parametrize(
    ("kind", "options", "graph"),
    [
        ("forgejo_pull_requests", OPTIONS, review_graph),
        ("midden_flake_spans", MENDING, mend_graph),
        ("sinbin_ledger", LEDGER, ledger_graph),
        ("chit_frontier", FRONTIER, frontier_graph),
        ("supervisor", COORDINATOR, None),
    ],
)
def test_saved_source_decoder_parity(kind: str, options: dict, graph) -> None:
    source_id = "goal" if graph is None else "src"
    text = supervisor_graph("job", options) if graph is None else graph(source_call(source_id, kind, "Source", options))
    saved = load(text).sources[source_id]
    direct = validate_source(source_id, kind, options)
    assert set(watch_config._SOURCE_SHAPES) == set(source_kinds())
    assert saved["options"] == options  # No defaults materialized into the saved declaration.
    assert saved["settings"] == direct
    assert saved["settings"].binding == direct.binding
    assert saved["settings"].roles == direct.roles


@pytest.mark.parametrize(
    ("kind", "base", "graph", "extra"),
    [
        ("forgejo_pull_requests", OPTIONS, review_graph, {"ledger": "x.sinbin"}),
        ("midden_flake_spans", MENDING, mend_graph, {"ledger": "x.sinbin"}),
        ("sinbin_ledger", LEDGER, ledger_graph, {"midden_forge": "other"}),
        ("chit_frontier", FRONTIER, frontier_graph, {"midden": "https://midden"}),
        ("supervisor", COORDINATOR, None, {"ledger": "x.sinbin"}),
    ],
)
def test_cross_kind_settings_are_refused_in_direct_and_saved_sources(kind, base, graph, extra) -> None:
    options = {**base, **extra}
    source_id = "goal" if graph is None else "src"
    with pytest.raises(ValueError, match="unknown settings") as direct:
        validate_source(source_id, kind, options)
    text = supervisor_graph("job", options) if graph is None else graph(source_call(source_id, kind, "Source", options))
    with pytest.raises(ValueError, match="unknown settings") as saved:
        load(text)
    assert str(direct.value) in str(saved.value)


def test_a_workflow_rejects_invalid_source_declarations() -> None:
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


@pytest.mark.parametrize(
    ("kind", "options", "roles"),
    [
        ("forgejo_pull_requests", OPTIONS, ("critic",)),
        ("midden_flake_spans", MENDING, ("mender",)),
        ("sinbin_ledger", LEDGER, ("mender",)),
        ("chit_frontier", FRONTIER, ()),
        ("supervisor", COORDINATOR, ("supervisor", "mender")),
    ],
)
def test_source_session_rosters(kind: str, options: dict, roles: tuple[str, ...]) -> None:
    config = validate_source("src", kind, options)
    assert config.role == (roles[0] if roles else None)
    assert config.other_roles == roles[1:]
    assert config.roles == roles
    assert config.runner_secrets == {}
    if roles:
        secrets = {role: {"RUNNER_KEY": f"runner-{role}"} for role in roles}
        assert validate_source("src", kind, {**options, "runner_secrets": secrets}).runner_secrets == secrets
    else:
        assert not config.agent_token
        with pytest.raises(ValueError, match=r"^source src: unknown settings \['runner_secrets'\]$"):
            validate_source("src", kind, {**options, "runner_secrets": {}})


@pytest.mark.parametrize(
    ("kind", "base", "change", "error"),
    [
        (
            "chit_frontier",
            FRONTIER,
            {"role": None, "runner_secrets": {}},
            "a chit_frontier source starts no agent, so it names no role",
        ),
        ("supervisor", COORDINATOR, {"role": None, "runner_secrets": None}, "role is required"),
        (
            "supervisor",
            COORDINATOR,
            {"role": "mender", "repo": "bad", "runner_secrets": None},
            "a supervisor source feeds the supervisor role",
        ),
        (
            "supervisor",
            COORDINATOR,
            {"credential": "bad", "runner_secrets": None},
            "credential names where the token is: env:NAME or an op:// reference",
        ),
        ("supervisor", COORDINATOR, {"slots": 0, "runner_secrets": None}, "slots must be an integer of at least 1"),
        (
            "supervisor",
            COORDINATOR,
            {"runner_secrets": {"mender": None, "critic": {}}},
            "runner_secrets takes only these roles: supervisor, mender",
        ),
        (
            "midden_flake_spans",
            MENDING,
            {"agent_credential": False, "runner_secrets": {"mender": {"not-env": "name"}}},
            "runner_secrets maps environment variable names to provisioned secret names",
        ),
    ],
)
def test_source_session_errors_keep_their_order(kind: str, base: dict, change: dict, error: str) -> None:
    with pytest.raises(ValueError) as exc:
        validate_source("mixed", kind, {**base, **change})
    assert str(exc.value) == f"source mixed: {error}"


def test_source_session_policy_supplies_declared_roster_and_direct_default(monkeypatch: pytest.MonkeyPatch) -> None:
    roles = ("review-primary", "z-extra", "a-extra")
    monkeypatch.setattr(watch_config, "source_sessions", lambda kind: {"forgejo_pull_requests": roles}[kind])
    secrets = {"a-extra": {"RUNNER_KEY": "extra-key"}}
    config = validate_source("src", "forgejo_pull_requests", {**OPTIONS, "role": roles[0], "runner_secrets": secrets})
    assert config.role == roles[0]
    assert config.other_roles == ("z-extra", "a-extra")
    assert config.roles == roles
    assert config.runner_secrets == secrets

    args = ("src", OPTIONS["forge"], OPTIONS["repo"], OPTIONS["clone"], OPTIONS["credential"])
    assert watch_config.WatchConfig(*args).roles == (roles[0],)
    assert watch_config.WatchConfig(*args, role="critic").role == "critic"
    assert watch_config.WatchConfig(*args, role=None).role is None


def test_a_source_that_opens_branches_names_their_prefix() -> None:
    """A repair's pull request is found again by its branch prefix, so every source that opens
    branches names one; none is assumed for it."""
    supervisor = commands._supervisor_options(
        job_id="sv-x", title="X", goal="Go", project={"name": "o/r", "forge": "https://forge"}
    )
    for kind, options in (
        ("midden_flake_spans", MENDING),
        ("sinbin_ledger", LEDGER),
        ("supervisor", supervisor),
    ):
        named = {**options, "repair": {**options.get("repair", {}), "branch_prefix": "bot/fix-"}}
        assert validate_source("src", kind, named).policy.branch_prefix == "bot/fix-"
        unnamed = {**options, "repair": {k: v for k, v in options.get("repair", {}).items() if k != "branch_prefix"}}
        with pytest.raises(ValueError, match=r"^source src: repair.branch_prefix is required"):
            validate_source("src", kind, unnamed)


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


@pytest.mark.parametrize(("kind", "base"), [("midden_flake_spans", MENDING), ("sinbin_ledger", LEDGER)])
@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"z": False, "role": None, "a": False}, "unknown settings ['a', 'z']"),
        ({"repo": None, "forge": None, "repair": None}, "forge is required"),
        (
            {"rebase": None, "retry": None, "follow_up": None},
            "follow_up takes only ['hold_hours', 'hold_label', 'max_rounds', 'verdict_wait_hours']",
        ),
        ({"slots": None, "retry": {"nudges": None}}, "slots must be an integer of at least 1"),
        ({"repair": {}, "follow_up": {"hold_label": None}}, "follow_up.hold_label must be a label name"),
        (
            {"repair": {"branch_prefix": "bot/fix-", "author_name": None}, "retry": {"attempts": None}},
            "repair.author_name and repair.author_email must name a commit author",
        ),
        ({"retry": {"attempts": None}}, "retry.attempts must be an integer of at least 1"),
    ],
)
def test_shared_repair_option_errors_keep_their_order(kind: str, base: dict, change: dict, error: str) -> None:
    with pytest.raises(ValueError) as exc:
        validate_source("mixed", kind, {**base, **change})
    assert str(exc.value) == f"source mixed: {error}"


@pytest.mark.parametrize(
    ("kind", "base", "change", "error"),
    [
        (
            "midden_flake_spans",
            MENDING,
            {"midden_forge": None, "scope": {"only_spans": None}},
            "midden_forge is the midden's name for the forge",
        ),
        (
            "sinbin_ledger",
            LEDGER,
            {"ledger": "../l.sinbin", "scope": {"only_spans": None}},
            "scope.only_spans must be a list of span ids",
        ),
        ("sinbin_ledger", LEDGER, {"ledger": "../l.sinbin"}, "ledger must be a repository path to a .sinbin ledger"),
        ("sinbin_ledger", LEDGER, {"midden_forge": "tirefire"}, "unknown settings ['midden_forge']"),
        (
            "sinbin_ledger",
            LEDGER,
            {"scope": {"min_age_hours": 0}},
            "scope takes only ['exclude_labels', 'labels', 'only_spans']",
        ),
    ],
)
def test_repair_host_options_keep_their_own_gates(kind: str, base: dict, change: dict, error: str) -> None:
    with pytest.raises(ValueError) as exc:
        validate_source("mixed", kind, {**base, **change})
    assert str(exc.value) == f"source mixed: {error}"


def test_shared_repair_options_keep_defaults_and_saved_spelling() -> None:
    defaults = validate_source("flakes", "midden_flake_spans", MENDING)
    assert (defaults.slots, defaults.interval_seconds, defaults.midden_forge, defaults.rebase) == (
        1,
        300,
        "tirefire",
        None,
    )
    assert defaults.policy.max_attempts == 3
    assert (defaults.author_name, defaults.author_email) == (MENDING["login"], f"{MENDING['login']}@claude.ai")
    assert validate_source("ledger", "sinbin_ledger", LEDGER).policy == defaults.policy

    shared = {
        "enabled": False,
        "slots": 3,
        "scope": {"labels": ["ci*"], "exclude_labels": ["slow"], "only_spans": [3, 7]},
        "repair": {"branch_prefix": "bot/fix-", "max_open": 4},
        "follow_up": {"verdict_wait_hours": 0},
        "retry": {"attempts": 5, "nudges": 0},
        "rebase": {},
    }
    policies = []
    for kind, base, graph in (("midden_flake_spans", MENDING, mend_graph), ("sinbin_ledger", LEDGER, ledger_graph)):
        options = {**base, **shared}
        source = load(graph(source_call("mixed", kind, "Mixed", options))).sources["mixed"]
        assert source["options"] == options
        config = source["settings"]
        assert (config.enabled, config.slots, config.max_nudges, config.rebase.automatic) == (False, 3, 0, True)
        assert (config.policy.only_spans, config.policy.max_open_pull_requests) == ((3, 7), 4)
        assert (config.policy.verdict_wait_seconds, config.policy.max_attempts) == (0, 5)
        policies.append(config.policy)
    assert policies[0] == policies[1]


def test_saved_source_slot_defaults_and_explicit_null() -> None:
    review = validate_source("pulls", "forgejo_pull_requests", OPTIONS)
    assert (review.slots, review.policy.hold_expires_seconds, review.policy.max_attempts) == (2, 12 * 3600, 4)
    assert (
        validate_source(
            "pulls", "forgejo_pull_requests", {**OPTIONS, "hold": {"expires_hours": None}}
        ).policy.hold_expires_seconds
        is None
    )

    default = validate_source("head", "supervisor", COORDINATOR)
    scaled = validate_source("head", "supervisor", {**COORDINATOR, "slots": 3})
    assert (default.slots, default.allocation.tokens) == (1, 1)
    assert (scaled.slots, scaled.allocation.tokens) == (3, 3)


def test_store_validates_graph_revisions_and_preserves_source_job_edits(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    assert _source_jobs(store) == []
    seed_graph_job(store, "cl-review", "Review", "forgejo:o/r", REVIEW)
    assert _source_jobs(store) == ["cl-review"]

    with pytest.raises(ValueError, match="every_seconds must be an integer of at least 30"):
        store.add_graph_bundle(
            "cl-review",
            expected_revision=1,
            actor_refs={"critic": 1},
            note="too fast",
            source=REVIEW.replace("every_seconds = 300", "every_seconds = 5"),
        )
    with pytest.raises(ValueError, match="graph needs one versioned pointer per persona"):
        store.add_graph_bundle(
            "cl-review", expected_revision=1, actor_refs={"critic": 1, "mender": 1}, note="mixed", source=REVIEW
        )

    edited = REVIEW.replace("every_seconds = 300", "every_seconds = 600")
    assert store.add_graph_bundle(
        "cl-review", expected_revision=1, actor_refs={"critic": 1}, note="ten minutes", source=edited
    ) == {"graph_revision": 2}
    store.db.close()

    reopened = Store(tmp_path / "web.sqlite3")
    try:
        assert _source_jobs(reopened) == ["cl-review"]
        assert reopened.graph_bundle("cl-review").source == edited
    finally:
        reopened.db.close()


def test_saved_actor_bundle_replays_the_exact_revision(tmp_path: Path) -> None:
    db = tmp_path / "web.sqlite3"
    saved_config = {
        "template": "prompts/critic.md.j2",
        "provider": "openai",
        "model": "gpt-6.2-sol",
        "thinking": "medium",
        "parameters": {},
        "budget": {"max_elapsed_seconds": 1800},
    }
    saved_prompt = "Saved review prompt; do not replace with the installed default.\n"
    source = REVIEW + '\npersona_template(role = "critic", template = "prompts/critic.md.j2")\n'
    store = Store(db)
    with store.q.transaction(mode="IMMEDIATE") as tx:
        tx.upsert_job(id="cl-review", title="Review", tracker="forgejo:o/r", dispatch_managed=0)
        tx.insert_actor_bundle(
            job_id="cl-review",
            role="critic",
            revision=3,
            config=json.dumps(saved_config, sort_keys=True),
            template_source=saved_prompt,
            note="Historical review actor",
        )
        tx.insert_graph_revision(
            job_id="cl-review", revision=2, source=source, actor_refs='{"critic": 3}', note="Historical graph"
        )
    store.add_actor_revision(
        "cl-review",
        "critic",
        expected_revision=3,
        config={**saved_config, "model": "newer-model"},
        template_source="Newer prompt.\n",
        note="Newer actor",
    )
    store.db.close()

    reopened = Store.open_read_only(db)
    try:
        assert reopened.current_graph_bundle("cl-review").actor_refs == {"critic": 4}
        bundle = reopened.resolved_graph_bundle("cl-review", 2)
        assert bundle.source == source
        assert bundle.actor_refs == {"critic": 3}
        actor = bundle.actor_revisions["critic"]
        assert (actor.session_class, actor.revision) == ("critic", 3)
        workflow = SavedGraph.from_bundle(bundle)
        assert list(workflow.actors) == ["critic"]
        assert workflow.actors["critic"].profile == ActorProfile(saved_config, saved_prompt)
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
