"""The normal reviewer remains distinct from the operator's squash identity."""

import json
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from saved_fixture import build_saved_fixture, replay_saved_fixture
from test_bundle_binding import PROJECT, SECRETS, _merge_pull, _merge_watch
from watch_rig import NOW, FakeForgejo, sha

from firestorm.bundles import stormfile
from firestorm.bundles.cli import main as bundle_main
from firestorm.bundles.continuation_replay import replay_review_continuation
from firestorm.bundles.manifest import install
from firestorm.bundles.replay import replay_bundle, replay_stormfile
from firestorm.bundles.stormfile import DEFS
from firestorm.plugins.forgejo import (
    Forgejo,
    ForgejoError,
    ForgejoMergeNeedsUpdate,
    ForgejoMergeRebaseConflict,
    parse_pull,
    parse_review,
)
from firestorm.plugins.git import ReviewCheckout
from firestorm.statechart import StateChart
from firestorm.watch import commands
from firestorm.watch import landing as landing_mod
from firestorm.watch.config import LANDING_TOKEN_ENV, resolve_credential
from firestorm.watch.landing import GRANT_ENV, LandingGrant, ProtectedLanding, _retire_targets, _stack_parents
from firestorm.watch.review_continuation import CONTINUATION, VERDICTS, MergeOutcome
from firestorm.watch.supervise import Records

RULE = {
    "repo": f"https://git.tirefireind.us/{PROJECT}",
    "job": "cl-review",
    "owner": "sv-ktf",
    "reviewer": "claude-reviewer",
    "author": "claude",
    "landing_login": "firestorm-lander",
    "head_prefixes": ["arrdem/sv-ktf-", "arrdem/ktf-"],
    "base": "trunk",
}


EXAMPLE = Path(__file__).parents[1] / "docs/examples/contact_light_landing.star"
CHECK = "Bazel Test / Test (pull_request)"
# Exact first line of contact-light/source#1960 and its trunk PR template.
KTF_PARENT = "Stack parent: [trunk](https://git.tirefireind.us/contact-light/source/src/branch/trunk)."
AFFIRMATIVE = """
load("@firestorm//defs:landing.star", "Landing", "squash_request")

def decide(pr):
    if not pr.detailed:
        return step.classical(turn = "landing", action = "observe", reason = "Read live facts")
    return step.classical(turn = "landing", action = "squash", landing = squash_request(pr), reason = "Chart asks anyway")

ktf_landing = storm.machine(name = "ktf_landing", entry = decide, args = [Landing], decision = True)
"""


def setup(tmp_path, *, rule=RULE, dry_run=False, owned=True, policy="example", mode="review-watch", pr=None):
    sources = {"example": EXAMPLE.read_text(), "affirmative": AFFIRMATIVE, "default": None}
    rig, watch = _merge_watch(
        tmp_path,
        dry_run=dry_run,
        auto_rebase=True,
        task_merge=mode,
        landing_source=sources[policy],
    )
    commands.create_supervisor(
        rig.web,
        name="ktf",
        title="KTF",
        goal="Clear the remaining rows",
        project=rig.web.projects()[0],
        instance_root=tmp_path,
    )
    reviewer = rig.forgejo
    read_ci = reviewer.ci

    def ci(head):
        state, rows = read_ci(head)
        return state, [dict(row, context=CHECK) if row["context"] == "test" else row for row in rows]

    reviewer.ci = ci
    merger = FakeForgejo([])
    merger.login = RULE["landing_login"]
    merger.pulls = reviewer.pulls
    if rule is not None:
        watch.environ[GRANT_ENV] = json.dumps(rule)
    watch.environ[LANDING_TOKEN_ENV] = "landing-only"
    clients = {watch.environ["FIRESTORM_REVIEWER_TOKEN"]: reviewer, watch.environ[LANDING_TOKEN_ENV]: merger}
    watch.forge = lambda _config, token: clients[token]
    pr = pr or _merge_pull(37, base_ref="trunk", head_ref="arrdem/sv-ktf-fix")
    reviewer.branches[pr.head_ref] = pr.head_sha
    reviewer.branches[pr.base_ref] = pr.base_sha
    if owned:
        rig.web.register_pr_ownership(RULE["repo"], pr, RULE["owner"])
    return rig, watch, pr, merger


def sweep(rig, watch, *, after=0):
    tick = rig.tick(after, service=watch)
    assert not tick.get("fault"), tick


def traces(watch, pr, *, phase="scope"):
    row = watch.store.q.latest_decision_trace(
        watch_id="cl-review",
        chart=watch.bound.review.landing.name,
        entity_key=f"pr:{pr.number}",
        phase=phase,
    )
    return json.loads(row.observation_json)


def approve(forge, pr):
    forge.post_review(pr.number, event="APPROVED", commit_id=pr.head_sha, body="Independent review passed")


@pytest.mark.parametrize("listed_mergeable", [True, False])
def test_actual_ktf_snapshot_waits_on_real_check_then_squashes_with_warning_annotation(
    tmp_path,
    monkeypatch,
    listed_mergeable,
):
    # Relevant wire fields from #1960. The second sweep changes only the mock CI result.
    pr = parse_pull(
        {
            "number": 1960,
            "state": "open",
            "draft": False,
            "mergeable": True,
            "title": "test(player): retire two duplicate millimetre support fixtures",
            "created_at": "2026-12-17T16:29:34Z",
            "updated_at": "2026-12-17T16:40:29Z",
            "html_url": "https://git.tirefireind.us/contact-light/source/pulls/1960",
            "body": f"{KTF_PARENT}\n\n## Changes\nPublish the row.",
            "user": {"login": "claude"},
            "labels": [],
            "base": {"ref": "trunk", "sha": "ac70896bb165e2028d8e835a06d188db17415e5e", "repo": {"full_name": PROJECT}},
            "head": {
                "ref": "arrdem/sv-ktf-22-publish-task-11-s-exact-millimetre-suppo",
                "sha": "04d30856c1448d0c07f3c2deee2b281c6b009cff",
                "repo": {"full_name": PROJECT},
            },
        }
    )
    review = parse_review(
        {
            "id": 5295,
            "user": {"login": "claude-reviewer"},
            "state": "APPROVED",
            "commit_id": pr.head_sha,
            "stale": False,
            "dismissed": False,
            "official": True,
            "submitted_at": "2026-12-17T16:32:47Z",
        }
    )
    rig, watch, _, merger = setup(tmp_path, pr=pr)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.others[pr.number] = [review]
    forge.set_commit_status(
        pr.head_sha, context="firestorm/review", state="success", description="Technical review approved"
    )
    forge.set_commit_status(pr.head_sha, context="firestorm/ready", state="failure", description="Repository CI failed")
    # The list provides graph pins; only the live detail may attest mergeability.
    list_pulls = forge.open_pulls
    polls = []

    def open_pulls():
        rows = list_pulls()
        polls.append([row.number for row in rows])
        return [replace(row, mergeable=listed_mergeable) for row in rows]

    monkeypatch.setattr(forge, "open_pulls", open_pulls)
    statuses = {"status": "failure"}
    wire = Forgejo("https://git.tirefireind.us", PROJECT, "fake-reviewer-token")

    def status_page(path, *, key):
        assert path.endswith(f"/commits/{pr.head_sha}/status") and key == "statuses"
        return [
            {"context": "ci/forgiven", "status": "warning"},
            {"context": CHECK, **statuses},
            *forge.statuses.values(),
        ]

    # Decode real status shapes, retaining the warning even when the required check turns green.
    monkeypatch.setattr(wire, "_pages", status_page)
    monkeypatch.setattr(forge, "ci", wire.ci)
    observed_at = (datetime.fromisoformat("2026-12-17T17:04:00+00:00") - NOW).total_seconds()
    sweep(rig, watch, after=observed_at)
    assert polls == [[pr.number]]  # No second listing to settle the landing decision.
    polls.clear()
    waiting = traces(watch, pr, phase="settled")
    assert waiting["facts"]["stack_parents"] == ["trunk"]
    assert waiting["facts"]["direct_approval"] is True
    assert waiting["facts"]["mergeable"] is True
    assert waiting["outcome"]["reason"] == "Waiting for green repository CI and all campaign checks"
    assert not merger.merged

    statuses["status"] = "success"
    sweep(rig, watch, after=observed_at + 1)
    # One sweep listing, then fresh observation and a final graph check before squash.
    assert [poll for poll in polls if pr.number in poll] == [[pr.number]] * 3
    requested = traces(watch, pr, phase="settled")
    assert requested["facts"]["ci"] == "success"
    assert {row["context"]: row["status"] for row in requested["facts"]["contexts"]}["ci/forgiven"] == "warning"
    assert requested["outcome"]["action"] == "squash", (requested["outcome"], requested["facts"]["contexts"])
    assert merger.merged == [(pr.number, pr.head_sha)]
    assert merger.merge_styles == ["squash"]
    assert not forge.merged and not merger.deleted_merge_branches


@pytest.mark.parametrize("credential", ["author", "dedicated"])
def test_independent_approval_allows_author_credential_to_squash(tmp_path, credential):
    rig, watch, pr, merger = setup(tmp_path)
    if credential == "author":
        watch.environ[GRANT_ENV] = json.dumps(RULE | {"landing_login": pr.author})
        del watch.environ[LANDING_TOKEN_ENV]
        merger.login = pr.author
        original = watch.forge
        watch.forge = lambda config, token: (
            merger if token == watch.environ["FIRESTORM_AUTHOR_TOKEN"] else original(config, token)
        )
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.branches[pr.head_ref] = pr.head_sha
    forge.review(pr.number, pr.author, "APPROVED", pr.head_sha)
    sweep(rig, watch)
    assert not merger.merge_styles  # The fork's self-approval capability does not count.

    approve(forge, pr)
    sweep(rig, watch, after=1)
    assert [entry.user for entry in forge.reviews(pr.number)] == [pr.author, forge.login]
    assert not forge.merge_styles
    assert not merger.posted
    assert merger.merged == [(pr.number, pr.head_sha)]
    assert merger.merge_styles == ["squash"]
    assert not merger.deleted_merge_branches
    assert forge.branches[pr.head_ref] == pr.head_sha


@pytest.mark.parametrize(
    "rule",
    [
        None,
        RULE | {"repo": "https://other.example/contact-light/source"},
        RULE | {"repo": "https://git.tirefireind.us/other/source"},
        RULE | {"job": "other-review"},
        RULE | {"owner": "other-supervisor"},
        RULE | {"reviewer": "other-reviewer"},
        RULE | {"author": "someone-else"},
        RULE | {"base": "other-trusted"},
        RULE | {"head_prefixes": ["arrdem/another-"]},
    ],
)
def test_default_deny_and_exact_operator_scope(tmp_path, rule):
    rig, watch, pr, merger = setup(tmp_path, rule=rule, policy="affirmative")
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["outcome"]["action"] == "squash"
    assert not merger.merge_styles
    assert not rig.forgejo.merge_styles


@pytest.mark.parametrize(
    "policy,mode", [("default", "review-watch"), ("example", "director"), ("affirmative", "director")]
)
def test_grant_does_not_override_director_delivery(tmp_path, policy, mode):
    rig, watch, pr, merger = setup(tmp_path, policy=policy, mode=mode)
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    action = traces(watch, pr)["outcome"]["action"]
    assert action == ("observe" if policy == "affirmative" else "director")
    assert not merger.merged


def test_no_change_task_keeps_durable_delivery_ownership_but_cannot_land_red_ci(tmp_path):
    rig, watch, pr, merger = setup(tmp_path)
    owner = RULE["owner"]
    records = Records(watch.store)
    task = records.add_task(
        owner, title="Fix a remaining row", brief="Carry the row", base=pr.base_ref, now=NOW, pr=pr.number
    )
    records.close_task(owner, task, "no_change", "Finisher released its token", NOW)
    pr = replace(pr, head_ref=f"arrdem/sv-ktf-{task}-row")
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.branches[pr.head_ref] = pr.head_sha
    approve(forge, pr)
    forge.ci_states[pr.head_sha] = "failure"
    sweep(rig, watch)
    assert traces(watch, pr, phase="settled")["facts"]["owner"] == owner
    assert traces(watch, pr, phase="settled")["outcome"]["action"] == "wait"
    assert not merger.merged
    forge.ci_states[pr.head_sha] = "success"
    sweep(rig, watch, after=1)
    assert merger.merged == [(pr.number, pr.head_sha)]
    assert records.task(owner, task).state == "no_change"


def test_topic_can_publish_without_native_trunk_merge_permission(tmp_path, monkeypatch):
    rig, watch, pr, merger = setup(tmp_path, rule=None)
    reviewer = rig.forgejo
    topic = FakeForgejo([])
    topic.login = RULE["author"]
    topic.pulls, topic.branches = reviewer.pulls, reviewer.branches
    opened = topic.open_pull(head=pr.head_ref, base=pr.base_ref, title=pr.title, body=KTF_PARENT)
    # FakeForgejo's generic open_pull uses its default repository fields.
    pr = replace(opened, head_repo=PROJECT, base_repo=PROJECT)
    topic.pulls[pr.number] = pr
    rig.web.register_pr_ownership(RULE["repo"], pr, RULE["owner"])
    approve(reviewer, pr)
    sweep(rig, watch)
    assert traces(watch, pr, phase="settled")["outcome"]["action"] == "squash"
    assert reviewer.statuses[pr.head_sha, "firestorm/ready"]["status"] == "success"

    allowed = {RULE["landing_login"]}
    attempts = []

    def native_merge(client, merge):
        def attempt(number, **options):
            attempts.append(client.login)
            if client.pulls[number].base_ref == "trunk" and client.login not in allowed:
                raise ForgejoError("Protected branch refuses merge by this user", status=403)
            return merge(number, **options)

        return attempt

    for client in (topic, reviewer, merger):
        monkeypatch.setattr(client, "merge", native_merge(client, client.merge))
    with pytest.raises(ForgejoError, match="Protected branch"):
        topic.merge(pr.number, head_sha=pr.head_sha, message="", style="squash")
    assert reviewer.pull(pr.number).state == "open"

    watch.environ[GRANT_ENV] = json.dumps(RULE)
    sweep(rig, watch, after=1)
    assert attempts == [RULE["author"], RULE["landing_login"]]
    assert merger.merged == [(pr.number, pr.head_sha)]
    assert not reviewer.merge_styles and not topic.merge_styles


@pytest.mark.parametrize("withhold", [False, True])
def test_verdict_origin_landing_requires_the_pinned_selector(tmp_path, withhold):
    rig, watch, pr, merger = setup(tmp_path, policy="affirmative")
    project = tmp_path / "stormfile"
    path = project / "Stormfile"
    override = project / "_continuation.star"
    stock = """
load("//projects/firestorm/defs:review_continuation.star", "review_continuation")
load("//projects/firestorm/defs:review_verdicts.star", "verdicts_at_head")

def continue_review(phase, facts):
    if phase == "route" and facts["origin"] == "verdict" and facts["protected"]:
        return "protected"
    return review_continuation(phase, facts)

def select_verdict(reviews, head, equivalents):
    return verdicts_at_head(reviews, head, equivalents)
"""
    withheld = stock.replace("return verdicts_at_head(reviews, head, equivalents)", "return {}")
    override.write_text(withheld if withhold else stock)
    path.write_text(path.read_text().replace(
        '    decisions = {"landing":',
        '    decisions = {"review_continuation": storm.function(":_continuation.star", "continue_review"),\n'
        '                 "verdicts_at_head": storm.function(":_continuation.star", "select_verdict"),\n'
        '                 "landing":',
    ))
    bundle = build_saved_fixture(path)
    install(bundle, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    [activation] = [row["activation_id"] for row in rig.runners.launched if row["role"] == "critic"]
    rig.web.record_pr_review(
        command_id="review",
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict="approve",
        body="Technical review passed.",
        summary="Review finished.",
        checks=[],
    )
    rig.tick(302, service=watch, sweep=False)

    [native] = rig.forgejo.reviews(pr.number)
    assert (native.state, native.commit_id, native.dismissed) == ("APPROVED", pr.head_sha, False)
    expected = "pending" if withhold else "success"
    for context in ("firestorm/review", "firestorm/ready"):
        assert rig.forgejo.statuses[pr.head_sha, context]["status"] == expected
    assert merger.merged == ([] if withhold else [(pr.number, pr.head_sha)])
    assert not rig.forgejo.merged  # The reviewer credential never lands on protected trunk.
    entity = f"publication:{activation}"
    replay = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=bundle)
    [selection] = [row for row in replay if row["phase"] == VERDICTS]
    assert selection["facts"]["stage"] == "verdict"
    assert selection["matches"] and selection["recorded_intent"] == (None if withhold else 0)
    if not withhold:
        override.write_text(withheld)
        shadow = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=build_saved_fixture(path))
        [ready] = [row for row in shadow if row["phase"] == "ready"]
        assert ready["unavailable"] and ready["replayed_intent"] is None



def test_unchanged_review_sweeps_share_payloads_and_replay_both_clocks_and_receipts(tmp_path, monkeypatch):
    monkeypatch.setattr("firestorm.bundles.replay.SAMPLE_LIMIT", 100)
    rig, watch, pr, merger = setup(tmp_path, rule=None)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    watch.own_scheduler = False  # Poll normally; the shared scheduler has not granted a slot.
    sweep(rig, watch)
    sweep(rig, watch, after=301)
    assert not rig.runners.launched and not merger.merged

    entity = f"pr:{pr.number}"
    receipts = watch.store.db.execute("""
        SELECT phase, observed_at, payload_id, observation_json FROM decision_chart_trace
        WHERE watch_id = ? AND entity_key = ? AND chart = 'review_continuation'
        ORDER BY id
    """, (watch.job_id, entity)).fetchall()
    first, second = sorted({row[1] for row in receipts})
    phases = [[(row[0], row[2]) for row in receipts if row[1] == time] for time in (first, second)]
    assert {"acceptance_turn", "entry", "route", "receipt"} <= {phase for phase, _ in phases[0]}
    assert phases[0] == phases[1]
    assert all(row[2] is not None and row[3] is None for row in receipts)

    turn_rows = [row for row in watch.store.q.replay_decision_observations(since=first)
                 if row.phase == "settled" and row.chart == "review_turn" and row.entity_key == entity]
    assert [row.observed_at for row in turn_rows] == [first, second]
    assert all(row.last_seen_at is None for row in turn_rows)
    first_turn, second_turn = [json.loads(row.observation_json) for row in turn_rows]
    assert first_turn["outcome"] == second_turn["outcome"]
    clock_fields = ("age_seconds", "activity_seconds", "head_age_seconds")
    for field in clock_fields:
        assert second_turn["facts"][field] - first_turn["facts"][field] == 301
    with watch.store.db as db:
        storage = db.execute("""
            SELECT t.payload_id, t.observation_json, p.observation_json
            FROM decision_chart_trace AS t JOIN decision_trace_payload AS p ON p.id = t.payload_id
            WHERE t.id IN (?, ?) ORDER BY t.id
        """, tuple(row.id for row in turn_rows)).fetchall()
    assert len(storage) == 2 and storage[0][0] == storage[1][0]
    for (_, delta, template), observed in zip(storage, (first_turn, second_turn), strict=True):
        assert sorted(map(float, json.loads(delta))) == sorted(observed["facts"][field] for field in clock_fields)
        assert len(delta) < len(template) / 10

    path = tmp_path / "stormfile/Stormfile"
    candidate = build_saved_fixture(path)
    for bundle in (None, candidate):
        replay = [row for row in replay_review_continuation(tmp_path, watch.job_id, entity, candidate=bundle)
                  if row["chart"] == CONTINUATION]
        assert [row["phase"] for row in replay] == [phase for turn in phases for phase, _ in turn]
        assert all(row["matches"] for row in replay)
    latest = watch.store.q.replay_decision_observations(since=second).fetchall()
    assert [row.phase for row in latest if row.chart == CONTINUATION] == [phase for phase, _ in phases[1]]

    assert [row.id for row in latest if row.id in {turn.id for turn in turn_rows}] == [turn_rows[1].id]

    stock_turn = DEFS.joinpath("review_turn.star").read_text()
    activity_threshold = int((NOW - pr.updated_at).total_seconds()) + 150
    clock_turn = stock_turn.replace(
        "def wait_quiet(pr, policy, intake):",
        'def wait_quiet(pr, policy, intake):\n'
        f'    if pr.activity_seconds > {activity_threshold}:\n'
        '        return step.wait(turn = "settling", reason = "candidate clock threshold")',
    )
    (path.parent / "clock-turn.star").write_text(clock_turn)
    clock_pin = 'storm.graph_ref(":clock-turn.star", "review_turn")'
    path.write_text(path.read_text().replace(
        'decisions = {"landing":',
        f'decisions = {{"turn": {clock_pin}, "turn_baseline": {clock_pin}, "landing":',
    ))
    report = replay_saved_fixture(path, tmp_path, since=first)
    unchanged = {sample["id"] for sample in report["samples"]["unchanged"]}
    suppressed = {sample["id"]: sample for sample in report["samples"]["newly_suppressed"]}
    assert turn_rows[0].id in unchanged, [
        (kind, sample) for kind, samples in report["samples"].items() for sample in samples
        if sample["id"] in {row.id for row in turn_rows}
    ]
    assert suppressed[turn_rows[1].id]["after_reason"] == "candidate clock threshold"


def test_pinned_landing_replays_on_identical_recorded_facts(tmp_path):
    rig, watch, pr, merger = setup(tmp_path, rule=None)
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    recorded = traces(watch, pr, phase="settled")
    chart = watch.bound.review.landing
    pinned = StateChart.from_definition(chart.definition, chart.name)
    assert pinned.decide(recorded["facts"]) == recorded["outcome"]
    assert recorded["outcome"]["path"] == ["campaign", "readiness"]
    assert recorded["outcome"]["reason"] == "KTF delivery is ready"
    assert recorded["outcome"]["action"] == "squash"

    stormfile = tmp_path / "stormfile/Stormfile"
    before = replay_saved_fixture(stormfile, tmp_path, since=NOW.isoformat())
    assert before["counts"]["outcome_changed"] == 0
    (stormfile.parent / "_landing.star").write_text(EXAMPLE.read_text().replace(CHECK, "another-required-check"))
    stricter = replay_saved_fixture(stormfile, tmp_path, since=NOW.isoformat())
    [changed] = stricter["samples"]["outcome_changed"]
    assert changed["after"]["action"] == "wait"
    assert changed["after_reason"] == "Waiting for green repository CI and all campaign checks"
    stormfile.write_text(
        stormfile.read_text().replace(
            '    decisions = {"landing": storm.machine_ref(":_landing.star", "ktf_landing")},\n',
            "",
        )
    )
    after = replay_stormfile(stormfile, tmp_path, since=NOW.isoformat())
    [scope] = [row for row in after["samples"]["newly_suppressed"] if row["decision_slot"] == "landing"]
    assert before["manifest_id"] != after["manifest_id"]
    assert scope["decision_slot"] == "landing"
    assert scope["before"]["action"] == "observe"
    assert scope["after"]["action"] == "director"
    assert scope["after_reason"] == "No automatic landing policy is bound"
    assert any(row["phase"] == "settled" for row in after["unavailable_samples"])
    assert not any(row["phase"] == "settled" for row in after["samples"]["outcome_changed"])
    assert not merger.merged


def test_ready_revoked_on_base_only_conflict_even_when_open_list_is_stale(tmp_path, monkeypatch):
    rig, watch, pr, merger = setup(tmp_path, rule=None)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    approve(forge, pr)
    sweep(rig, watch)
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["status"] == "success"

    live = replace(pr, base_sha=sha(1354), mergeable=False)
    forge.pulls[pr.number] = live
    forge.branches[pr.base_ref] = live.base_sha
    monkeypatch.setattr(forge, "open_pulls", lambda: [pr])
    sweep(rig, watch, after=1)

    assert forge.statuses[pr.head_sha, "firestorm/review"]["status"] == "success"
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["description"] == "Pull request conflicts with its base"
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["status"] == "pending"
    assert not merger.merged and not forge.merged
    assert [r.state for r in forge.reviews(pr.number)] == ["APPROVED"]
    receipts = replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}")
    [conflict] = [row for row in receipts if row["phase"] == "ready" and row["facts"]["base_sha"] == live.base_sha]
    assert conflict["facts"]["mergeable"] is False and conflict["matches"]


@pytest.mark.parametrize("statuses", [None, [{"context": CHECK, "status": "pending"}]], ids=["null", "pending"])
def test_replay_periodic_sweep_keeps_unobserved_or_pending_ci_non_green(tmp_path, monkeypatch, statuses):
    rig, watch, pr, merger = setup(tmp_path)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    approve(forge, pr)

    adapter = Forgejo("https://forge", "o/r", "token")
    reads = []

    def read_status(method, path, **_kwargs):
        assert method == "GET" and path.endswith(f"/commits/{pr.head_sha}/status")
        reads.append(path)
        return {"statuses": statuses}

    monkeypatch.setattr(adapter, "_call", read_status)
    monkeypatch.setattr(forge, "ci", adapter.ci)
    sweep(rig, watch)
    interval = watch.config.interval_seconds
    assert interval > 0 and reads
    reads.clear()
    assert rig.tick(interval - 1, service=watch, sweep=False)["sweep"] is None
    assert not reads
    assert rig.tick(interval, service=watch, sweep=False)["sweep"]["reason"] == "interval"
    assert reads  # The host reread CI without a status webhook.

    since = (NOW + timedelta(seconds=interval)).isoformat()
    report = replay_bundle(watch.bound.bundle, tmp_path, since=since)
    [timer] = [r for r in report["samples"]["unchanged"] if r["phase"] == "before_collect"]
    assert timer["after"]["reason"] == "interval"
    receipts = replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}")
    ready = [r for r in receipts if r["phase"] == "ready"]
    assert ready and all(r["matches"] and r["replayed_intent"][0] == "pending" for r in ready)
    assert ready[-1]["facts"]["ci"] == ("none" if statuses is None else "pending")
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["status"] == "pending"
    assert not merger.merge_styles and not forge.merge_styles


@pytest.mark.parametrize("granted", [True, False])
def test_named_ci_pin_on_identical_evidence_cannot_enlarge_grant(tmp_path, capsys, granted):
    rig, watch, pr, merger = setup(tmp_path, rule=RULE if granted else None)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    approve(forge, pr)
    forge.set_commit_status(pr.head_sha, context="lint/advisory", state="warning", description="Not a required check")
    sweep(rig, watch)
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["status"] == "pending"
    assert not merger.merged
    assert traces(watch, pr, phase="settled")["facts"]["ci"] == "warning"

    stormfile = tmp_path / "stormfile" / "Stormfile"
    (stormfile.parent / "_continuation.star").write_text(
        'load("@firestorm//defs:review_continuation.star", stock = "review_continuation")\n'
        "def named(phase, facts):\n"
        f'    return [{CHECK!r}] if phase == "checks" else stock(phase, facts)\n'
    )
    stormfile.write_text(
        stormfile.read_text().replace(
            'decisions = {"landing":',
            'decisions = {"review_continuation": storm.function(":_continuation.star", "named"), "landing":',
        )
    )
    candidate = build_saved_fixture(stormfile)
    entity = f"pr:{pr.number}"
    [checks] = [
        r
        for r in replay_review_continuation(tmp_path, watch.job_id, entity, candidate=candidate)
        if r["phase"] == "checks"
    ]
    assert checks["recorded_intent"] == [] and checks["replayed_intent"] == [CHECK]
    assert not checks["matches"] and not merger.merged
    install(candidate, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    sweep(rig, watch, after=61)
    assert watch.bound.manifest_id == candidate.manifest_id
    assert forge.statuses[pr.head_sha, "firestorm/ready"]["status"] == "success"
    assert traces(watch, pr, phase="settled")["facts"]["ci"] == "warning"
    assert merger.merged == ([(pr.number, pr.head_sha)] if granted else [])
    assert not forge.merged and not merger.deleted_merge_branches

    assert bundle_main(["replay-review-continuation", watch.job_id, entity, "--instance", str(tmp_path)]) == 0
    replayed = json.loads(capsys.readouterr().out)
    assert all(row["matches"] for row in replayed)
    [strict, named] = [row for row in replayed if row["phase"] == "checks"]

    def ci_facts(row):
        return {
            c["context"]: c["status"] for c in row["facts"]["contexts"] if not c["context"].startswith("firestorm/")
        }

    assert ci_facts(strict) == ci_facts(named) == {CHECK: "success", "lint/advisory": "warning"}
    receipt = [row for row in replayed if row["chart"] == CONTINUATION and row["phase"] == "receipt"][-1]
    assert receipt["facts"]["outcome"] == ("merged" if granted else "refused")
    assert receipt["replayed_intent"] == ("reconcile" if granted else "wait")


def test_host_credential_cannot_be_resolved_as_a_worker_secret():
    with pytest.raises(ValueError, match="protected landing effect"):
        resolve_credential(f"env:{LANDING_TOKEN_ENV}", {LANDING_TOKEN_ENV: "not-a-worker-token"})


@pytest.mark.parametrize(
    "value",
    [
        "bad json",
        json.dumps(RULE | {"author": "Claude-Reviewer"}),
        json.dumps(RULE | {"landing_login": "Claude"}),  # Ambiguous casing is not explicit reuse.
        json.dumps(RULE | {"landing_login": "Claude-Reviewer"}),
        json.dumps({key: value for key, value in RULE.items() if key != "landing_login"}),
        json.dumps(RULE | {"head_prefixes": ["arrdem/"]}),
        json.dumps(RULE | {"head_prefixes": ["*/ktf-"]}),
        json.dumps(RULE | {"ci_contexts": [CHECK]}),
        json.dumps(RULE | {"base": ""}),
        "[]",
        json.dumps([RULE, RULE | {"base": ""}]),
    ],
)
def test_invalid_policy_disables_exception(value):
    assert LandingGrant.from_env({GRANT_ENV: value}) is None
    assert LandingGrant.all_from_env({GRANT_ENV: value}) == ()


def test_multi_grant_env_admits_each_matching_campaign(tmp_path):
    other_rule = RULE | {
        "repo": "https://git.tirefireind.us/arrdem/source",
        "job": "source-review",
        "owner": "sv-andromalius-97a5",
        "head_prefixes": ["arrdem/sv-andromalius-97a5-"],
    }
    env = {GRANT_ENV: json.dumps([other_rule, RULE])}
    grants = LandingGrant.all_from_env(env)
    assert len(grants) == 2
    rig, watch, pr, merger = setup(tmp_path)
    watch.environ[GRANT_ENV] = env[GRANT_ENV]
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.branches[pr.head_ref] = pr.head_sha
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    assert merger.merged == [(pr.number, pr.head_sha)]


@pytest.mark.parametrize("legacy_pin", [False, True], ids=["current-pin", "legacy-pin"])
def test_wildcard_owner_grant_admits_standalone_claude_pr_on_namespace_prefix(tmp_path, monkeypatch, legacy_pin):
    if legacy_pin:
        # Build and apply a bundle using the Landing schema before chat ownership was exposed.
        resolve_label = stormfile.resolve_label
        label = "@firestorm//defs:landing.star"
        source = resolve_label(label, tmp_path / "Stormfile").read_text()
        legacy = tmp_path / "legacy_landing.star"
        legacy.write_text(source.replace("    owner_is_conversation = False,\n", ""))

        def resolve_pinned_label(name, *args, **kwargs):
            return legacy if name == label else resolve_label(name, *args, **kwargs)

        monkeypatch.setattr(stormfile, "resolve_label", resolve_pinned_label)

    wildcard = RULE | {"owner": "*", "head_prefixes": ["arrdem/"]}
    grant = LandingGrant.from_env({GRANT_ENV: json.dumps(wildcard)})
    assert grant is not None
    facts = {
        "repo": RULE["repo"],
        "job": RULE["job"],
        "owner": "",
        "reviewer": RULE["reviewer"],
        "author": RULE["author"],
        "base_ref": RULE["base"],
        "head_ref": "arrdem/standalone-feature",
    }
    assert grant.admits(facts)
    assert grant.admits(facts | {"owner": "conv-abc-1234"})
    assert not grant.admits(facts | {"author": "someone-else"})
    assert not grant.admits(facts | {"head_ref": "other/standalone-feature"})

    # Watch-level: ownerless PR lands under wildcard grant, while storm-owned delivery=director PR stays held.
    standalone = _merge_pull(38, base_ref="trunk", head_ref="arrdem/standalone-feature")
    rig, watch, pr, merger = setup(
        tmp_path / "standalone",
        policy="affirmative",
        mode="director",
        rule=wildcard,
        pr=standalone,
        owned=False,
    )
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    fields = watch.bound.review.landing.observation_fields
    assert ("owner_is_conversation" in fields) == (not legacy_pin)
    assert merger.merged == [(pr.number, pr.head_sha)]

    rig2, watch2, pr2, merger2 = setup(
        tmp_path / "storm-director", policy="affirmative", mode="director", rule=wildcard
    )
    rig2.forgejo.pulls[pr2.number] = pr2
    approve(rig2.forgejo, pr2)
    sweep(rig2, watch2)
    assert merger2.merged == []
    scope_facts = traces(watch2, pr2, phase="scope")["facts"]
    if legacy_pin:
        assert "owner_is_conversation" not in scope_facts
    else:
        assert scope_facts["owner_is_conversation"] is False

    # After "Take over in chat" (demote_storm), the same sv-* owner becomes a conversation and squashes.
    rig2.web.demote_storm(RULE["owner"])
    sweep(rig2, watch2, after=1)
    assert merger2.merged == [(pr2.number, pr2.head_sha)]
    settled_facts = traces(watch2, pr2, phase="settled")["facts"]
    if legacy_pin:
        assert "owner_is_conversation" not in settled_facts
    else:
        assert settled_facts["owner_is_conversation"] is True


@pytest.mark.parametrize(
    "changes",
    [
        {"head_ref": "arrdem/sv-other-fix"},
        {"head_repo": "someone/source"},
        {"base_repo": "someone/source"},
        {"base_ref": "other-trusted"},
        {"author": "someone-else"},
        {"draft": True},
        {"title": "WIP: not ready"},
        {"mergeable": False},
        {"labels": ("do-not-merge",)},
        {"labels": ("Playtest",)},
        {"labels": ("wip",), "updated_at": NOW - timedelta(hours=36)},
        {"body": "Stack parent: `arrdem/unrelated`.\n"},
    ],
)
def test_ineligible_pr_does_not_merge(tmp_path, changes):
    rig, watch, pr, merger = setup(tmp_path)
    pr = replace(pr, **changes)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.branches[pr.head_ref] = pr.head_sha
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    assert not merger.merge_styles


@pytest.mark.parametrize(
    "failure",
    [
        "dry-run",
        "missing-token",
        "same-token",
        "wrong-login",
        "topic-login",
        "ci-missing",
        "ci-warning",
        "ci-failed",
        "wrong-check",
        "dismissed",
        "stale",
        "old-head",
        "changes-requested",
        "held",
        "acceptance-missing",
        "acceptance-failed",
        "unowned",
    ],
)
def test_squash_requires_all_live_evidence(tmp_path, monkeypatch, failure):
    # An affirmative policy is not sufficient. Only campaign-specific checks depend on the example chart.
    policy = "example" if failure == "wrong-check" else "affirmative"
    rig, watch, pr, merger = setup(tmp_path, dry_run=failure == "dry-run", owned=failure != "unowned", policy=policy)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.review(pr.number, forge.login, "APPROVED", sha(999) if failure == "old-head" else pr.head_sha)
    if failure == "missing-token":
        del watch.environ[LANDING_TOKEN_ENV]
    elif failure == "same-token":
        watch.environ[LANDING_TOKEN_ENV] = watch.environ["FIRESTORM_AUTHOR_TOKEN"]
    elif failure == "wrong-login":
        merger.login = forge.login
    elif failure == "topic-login":
        merger.login = pr.author
    elif failure.startswith("ci-"):
        forge.ci_states[pr.head_sha] = {"ci-missing": "none", "ci-warning": "warning", "ci-failed": "failure"}[failure]
    elif failure == "wrong-check":
        ci = forge.ci
        forge.ci = lambda head: (
            ci(head)[0],
            [dict(row, context="other-green") if row["context"] == CHECK else row for row in ci(head)[1]],
        )
    elif failure in {"dismissed", "stale"}:
        forge.others[pr.number][0] = replace(forge.others[pr.number][0], **{failure: True})
    elif failure == "changes-requested":
        forge.review(pr.number, "independent-human", "REQUEST_CHANGES", pr.head_sha)
    elif failure == "held":
        monkeypatch.setattr(watch.store, "pull_held", lambda *_: True)
    elif failure == "acceptance-missing":
        monkeypatch.setattr("firestorm.watch.review_workflow.ReviewWorkflow.requires_acceptance", lambda self: True)
    elif failure == "acceptance-failed":
        forge.set_commit_status(pr.head_sha, context="firestorm/acceptance", state="failure", description="Rejected")
    sweep(rig, watch)
    assert not merger.merge_styles
    assert not forge.merge_styles


@pytest.mark.parametrize("resolution", ["dismissed", "superseded"])
@pytest.mark.parametrize("policy", ["example", "affirmative"])
def test_change_request_survives_head_update(tmp_path, resolution, policy):
    rig, watch, pr, merger = setup(tmp_path, policy=policy)
    forge = rig.forgejo
    human = "independent-human"
    forge.pulls[pr.number] = pr
    forge.review(pr.number, human, "REQUEST_CHANGES", pr.head_sha)
    request = forge.others[pr.number][0]

    # Forgejo marks the old request stale after the push, but does not dismiss it.
    updated = replace(pr, head_sha=sha(999))
    forge.pulls[pr.number] = updated
    forge.branches[pr.head_ref] = updated.head_sha
    forge.others[pr.number][0] = replace(request, stale=True)
    approve(forge, updated)
    forge.review(pr.number, human, "COMMENT", updated.head_sha)
    sweep(rig, watch)
    for context in ("firestorm/review", "firestorm/ready"):
        assert forge.statuses[updated.head_sha, context]["status"] == "failure"
        assert human in forge.statuses[updated.head_sha, context]["description"]
    assert not merger.merged

    if resolution == "dismissed":
        forge.dismiss_review(pr.number, request.id, reason="Objection resolved")
    else:
        forge.review(pr.number, human, "APPROVED", updated.head_sha)
    sweep(rig, watch, after=1)
    assert merger.merged == [(pr.number, updated.head_sha)]
    assert merger.merge_styles == ["squash"]
    assert not forge.merged


@pytest.mark.parametrize(
    "body",
    [
        KTF_PARENT.replace("https:", "http:"),
        KTF_PARENT.replace("git.tirefireind.us/", "git.tirefireind.us.other.example/"),
        KTF_PARENT.replace("git.tirefireind.us/", "git.tirefireind.us@other.example/"),
        KTF_PARENT.replace("contact-light/source/", "other/source/"),
        KTF_PARENT.replace("[trunk]", "[work-branch]"),
        KTF_PARENT.replace("/branch/trunk", "/branch/trunk-other"),
        KTF_PARENT.replace("/src/branch/trunk", "/pulls/1959"),
        KTF_PARENT.replace("trunk).", "trunk#other)."),
        KTF_PARENT.replace("trunk).", "trunk?other)."),
        KTF_PARENT + " [another](https://other.example)",
        "Stack parent:",
    ],
)
def test_only_exact_link_caption_and_target_normalize_to_trusted_ref(body):
    assert _stack_parents(body, RULE["repo"], RULE["base"]) == [None]


@pytest.mark.parametrize("body", [KTF_PARENT, "Stack parent: trunk.", "Stack parent: `trunk`."])
def test_bare_and_linked_stack_declarations_have_identical_observations(body):
    assert _stack_parents(body, RULE["repo"], RULE["base"]) == ["trunk"]


@pytest.mark.parametrize("policy", ["example", "affirmative"])
@pytest.mark.parametrize(
    "body",
    [
        KTF_PARENT.replace("contact-light/source/", "other/source/"),
        KTF_PARENT.replace("[trunk]", "[work-branch]"),
        "Stack parent: [#1959](https://git.tirefireind.us/contact-light/source/pulls/1959).",
        KTF_PARENT + "\nStack parent: trunk.",
    ],
)
def test_noncanonical_or_ambiguous_stack_declaration_blocks_squash(tmp_path, policy, body):
    rig, watch, pr, merger = setup(tmp_path, policy=policy)
    pr = replace(pr, body=body)
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    outcome = traces(watch, pr, phase="settled")["outcome"]
    if policy == "example":
        assert outcome["action"] == "wait" and "stacked" in outcome["reason"]
    else:
        assert outcome["action"] == "squash"  # The host rejects this even when the chart asks.
    assert not merger.merged


@pytest.fixture
def ancestry_repo(tmp_path):
    checkout = ReviewCheckout(tmp_path, "unused")
    checkout._git("init", "--bare", str(checkout.repo), cwd=tmp_path)
    tree = checkout._git_process("mktree", stdin="").stdout.strip()

    def commit(name, *parents):
        args = [arg for parent in parents for arg in ("-p", parent)]
        return checkout._git(
            "-c", "user.name=test", "-c", "user.email=test@example.com", "commit-tree", tree, "-m", name, *args
        )

    return checkout, commit


def test_git_distinguishes_orphan_histories_from_missing_or_shallow_evidence(ancestry_repo):
    checkout, commit = ancestry_repo
    trunk, book = commit("trunk"), commit("orphan docs")
    topic = commit("campaign", trunk)
    assert checkout.merge_bases(topic, book) == ()
    assert checkout.merge_bases(topic, sha(999)) is None
    assert checkout.has_stable_ancestry()
    (checkout.repo / "shallow").write_text(book + "\n")
    assert checkout.merge_bases(topic, book) is None
    assert not checkout.has_stable_ancestry()


def test_ancestry_reuses_results_until_a_commit_pin_moves(ancestry_repo, monkeypatch):
    checkout, commit = ancestry_repo
    trunk = commit("trunk")
    parent = commit("unpublished", trunk)
    topic = commit("topic", parent)
    unrelated = commit("unrelated", trunk)
    orphan = commit("orphan")
    landing = ProtectedLanding(SimpleNamespace(checkout=checkout))
    pr = _merge_pull(37, head_sha=topic, base_sha=trunk)
    stale = [_merge_pull(n, head_sha=commit(f"stale {n}", trunk)) for n in range(40, 50)]
    fork = _merge_pull(38, head_repo="someone/fork", head_sha=unrelated)
    opened = [pr, *stale, _merge_pull(39, head_sha=orphan), fork]
    compare = checkout.merge_bases
    pairs = []

    def merge_bases(left, right):
        pairs.append((left, right))
        return compare(left, right)

    monkeypatch.setattr(checkout, "merge_bases", merge_bases)
    assert landing._ancestry(pr, opened) == "independent"
    assert len(pairs) == len(opened) - 1
    pairs.clear()
    assert landing._ancestry(pr, opened) == "independent"
    assert not pairs  # No Git pair comparisons when the poll returns the same pins.

    # Only the fork moved. Same branch names, but it now contains the candidate's commits.
    fork = replace(fork, head_sha=commit("fork stacked on topic", topic))
    assert landing._ancestry(pr, [*opened[:-1], fork]) == "shared"
    assert landing._ancestry(pr, [*opened[:-1], fork]) == "shared"
    assert pairs == [(topic, fork.head_sha)]
    assert landing._ancestry(replace(fork, base_sha=trunk), [pr, fork]) == "shared"
    assert pairs[-1] == (fork.head_sha, topic)

    # An older stack becomes independent once its common commits are published to the base.
    fork = replace(fork, head_sha=parent)
    assert landing._ancestry(pr, [pr, fork]) == "shared"
    advanced = replace(pr, base_sha=parent)
    assert landing._ancestry(advanced, [advanced, fork]) == "independent"
    # Rewriting the candidate itself also invalidates comparisons keyed by its old head.
    rewritten = replace(pr, head_sha=unrelated)
    assert landing._ancestry(rewritten, [rewritten, fork]) == "independent"


def test_ancestry_does_not_cache_incomplete_evidence(ancestry_repo, monkeypatch):
    checkout, commit = ancestry_repo
    trunk = commit("trunk")
    pr = _merge_pull(37, head_sha=commit("topic", trunk), base_sha=trunk)
    fork = _merge_pull(38, head_sha=sha(999), head_repo="someone/fork")
    landing = ProtectedLanding(SimpleNamespace(checkout=checkout, config=SimpleNamespace(trusted_ref="trunk")))
    fetches = []
    fetched_head = sha(1000)

    def fetch_head(number, *, head_ref, expected_head_sha):
        fetches.append((number, expected_head_sha))
        assert head_ref is None  # The head lives in a fork.
        return fetched_head

    monkeypatch.setattr(checkout, "fetch_pull_head", fetch_head)
    assert landing._ancestry(pr, [pr, replace(fork, head_sha="not-a-commit")]) == "unknown"
    assert not fetches
    assert landing._ancestry(pr, [pr, fork]) == "unknown"  # The fetched pin differs.
    fetched_head = fork.head_sha
    assert landing._ancestry(pr, [pr, fork]) == "unknown"  # The matching commit is still missing.
    fetched = False
    compare = checkout.merge_bases

    def merge_bases(left, right):
        if right == fork.head_sha and fetched:
            return (trunk,)
        return compare(left, right)

    def fetch_with_object(*args, **kwargs):
        nonlocal fetched
        fetched = True
        return fetch_head(*args, **kwargs)

    monkeypatch.setattr(checkout, "merge_bases", merge_bases)
    monkeypatch.setattr(checkout, "fetch_pull_head", fetch_with_object)
    assert landing._ancestry(pr, [pr, fork]) == "independent"
    assert landing._ancestry(pr, [pr, fork]) == "independent"
    assert fetches == [(fork.number, fork.head_sha)] * 3


@pytest.mark.parametrize(
    ("scenario", "verdict"),
    [
        ("peer-stale", "independent"),
        ("peer-advanced", "independent"),
        ("peer-shared", "shared"),
        ("candidate-stale", "independent"),
        ("candidate-advanced", "independent"),
        ("fork", "unknown"),
        ("branch-deleted", "unknown"),
    ],
)
def test_ancestry_with_stale_forge_pull_refs(tmp_path, ancestry_repo, caplog, scenario, verdict):
    origin, commit = ancestry_repo
    trunk = commit("trunk")
    origin._git("update-ref", "refs/heads/trunk", trunk)
    origin._git("symbolic-ref", "HEAD", "refs/heads/trunk")
    checkout = ReviewCheckout(tmp_path / "mirror", str(origin.repo))
    checkout.ensure_clone()  # Neither PR object is present when the mirror is created.
    landing = ProtectedLanding(SimpleNamespace(checkout=checkout, config=SimpleNamespace(trusted_ref="trunk")))

    stale = commit("stale pull head", trunk)
    topic = commit("candidate", trunk)
    peer = commit("peer pin", topic if scenario == "peer-shared" else trunk)
    pr = _merge_pull(37, head_ref="candidate", head_sha=topic, base_ref="trunk", base_sha=trunk)
    other = _merge_pull(38, head_ref="peer", head_sha=peer, base_ref="already-deleted-base")
    if scenario == "fork":
        other = replace(other, head_repo="someone/fork")
    candidate_stale = scenario in ("candidate-stale", "candidate-advanced")
    origin._git("update-ref", f"refs/pull/{pr.number}/head", stale if candidate_stale else topic)
    origin._git("update-ref", f"refs/pull/{other.number}/head", peer if candidate_stale else stale)
    candidate_tip = commit("candidate advanced", topic, peer) if scenario == "candidate-advanced" else topic
    origin._git("update-ref", f"refs/heads/{pr.head_ref}", candidate_tip)
    # The advanced branch now shares unpublished history with the candidate, unlike the API's pin.
    tip = commit("peer advanced", peer, topic) if scenario == "peer-advanced" else peer
    origin._git("update-ref", f"refs/heads/{other.head_ref}", tip)
    if scenario == "branch-deleted":
        origin._git("update-ref", "-d", f"refs/heads/{other.head_ref}")

    assert checkout.merge_bases(trunk, topic) is None
    assert checkout.merge_bases(trunk, peer) is None
    assert landing._ancestry(pr, [pr, other]) == verdict
    if verdict == "unknown":
        # The fork's namesake branch was available at the exact pin but was never fetched.
        assert checkout.merge_bases(topic, peer) is None
        assert (
            f"landing ancestry unknown for PR #{pr.number}: blocked by PR #{other.number} "
            f"(expected_head_sha={peer}, fetched_head_sha={stale})" in caplog.text
        )
    else:
        assert checkout.merge_bases(topic, peer) == ((topic,) if verdict == "shared" else (trunk,))
        rescued = pr if candidate_stale else other
        assert f"stale refs/pull/{rescued.number}/head" in caplog.text
        assert f"after fetching refs/heads/{rescued.head_ref}" in caplog.text
    if scenario == "peer-advanced":
        assert checkout.merge_bases(topic, tip) == (topic,)
    if scenario == "candidate-advanced":
        assert checkout.merge_bases(candidate_tip, peer) == (peer,)


@pytest.mark.parametrize("stack", ["parent", "shared-head", "common-commits", "unrelated", "orphan", "missing"])
def test_stack_guard(tmp_path, monkeypatch, stack):
    rig, watch, pr, merger = setup(tmp_path)
    other = _merge_pull(38, base_ref="trunk", author="someone-else")
    if stack == "parent":
        other = replace(other, base_ref=pr.head_ref)
    elif stack == "shared-head":
        other = replace(other, head_ref=pr.head_ref)
    elif stack in ("orphan", "missing"):
        other = replace(other, base_ref="docs")
        monkeypatch.setattr(rig.checkout, "merge_bases", lambda *_: () if stack == "orphan" else None, raising=False)
    else:
        # Two independent commits can share a history already on trunk, but any
        # merge base outside of trunk (even with multiple merge bases) is a stack.
        shared = (pr.base_sha,) if stack == "unrelated" else (pr.base_sha, sha(12345))
        monkeypatch.setattr(rig.checkout, "merge_bases", lambda *_: shared, raising=False)
    rig.forgejo.pulls.update({pr.number: pr, other.number: other})
    approve(rig.forgejo, pr)
    sweep(rig, watch)
    assert merger.merged == ([(pr.number, pr.head_sha)] if stack in ("unrelated", "orphan") else [])


@pytest.mark.parametrize(
    "race",
    [
        "retarget",
        "head-moved",
        "base-moved",
        "late-hold",
        "late-stack",
        "lost-ancestry",
        "withdrawn",
        "ci-rerun",
        "not-ready",
    ],
)
def test_rechecks_after_ready_observation(tmp_path, monkeypatch, race):
    rig, watch, pr, merger = setup(tmp_path)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    approve(forge, pr)
    if race == "lost-ancestry":
        forge.pulls[42] = _merge_pull(42, base_ref="docs", author="someone-else")
        monkeypatch.setattr(rig.checkout, "merge_bases", lambda *_: (pr.base_sha,))

    # Race after the persisted affirmative chart decision, before the host's final observation.
    def authorize():
        if race in {"retarget", "head-moved", "late-hold"}:
            forge.pulls[pr.number] = replace(
                pr,
                **{
                    "retarget": {"base_ref": "unrelated"},
                    "head-moved": {"head_sha": sha(999)},
                    "late-hold": {"labels": ("playtest",)},
                }[race],
            )
        elif race == "base-moved":
            forge.branches[pr.base_ref] = sha(999)
        elif race == "late-stack":
            forge.pulls[42] = _merge_pull(42, base_ref=pr.head_ref)
        elif race == "lost-ancestry":
            monkeypatch.setattr(rig.checkout, "merge_bases", lambda *_: None)
        elif race == "withdrawn":
            forge.posted.clear()
        elif race == "ci-rerun":
            forge.ci_states[pr.head_sha] = "pending"
        elif race == "not-ready":
            forge.statuses[pr.head_sha, "firestorm/ready"]["status"] = "pending"
        return merger.login

    monkeypatch.setattr(merger, "whoami", authorize)
    sweep(rig, watch)
    assert traces(watch, pr, phase="settled")["outcome"]["action"] == "squash"
    assert not merger.merge_styles


def test_forge_rejection_never_enables_rebase(tmp_path, monkeypatch):
    rig, watch, pr, merger = setup(tmp_path)
    rig.forgejo.pulls[pr.number] = pr
    approve(rig.forgejo, pr)
    calls = []

    def refuse(number, **options):
        calls.append((number, options))
        raise ForgejoMergeNeedsUpdate("The head branch is behind the base branch", status=405)

    monkeypatch.setattr(merger, "merge", refuse)
    sweep(rig, watch)
    assert calls == [
        (pr.number, {"head_sha": pr.head_sha, "message": "", "style": "squash", "delete_branch_after_merge": False})
    ]
    assert rig.forgejo.pulls[pr.number] == pr
    assert not rig.forgejo.merge_styles
    [receipt] = [
        row
        for row in replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}")
        if row["phase"] == "receipt"
    ]
    assert receipt["facts"]["outcome"] == "needs_update" and receipt["replayed_intent"] == "wait"


def test_retire_targets_accepts_same_repo_declarations_only():
    repo = RULE["repo"]
    body = f"""
Supersedes: #37, #41
- Supersedes #42, [#43]({repo}/pulls/43)
 * Closes: {repo}/pulls/44, {PROJECT}#45, other/repo#46
+ closes #47, #41, [#48](https://other.example/{PROJECT}/pulls/48)
Closes: [#49]({repo}/pulls/50), {repo}-other/pulls/51, [#52]({repo}/issues/52), #53
Supersedes: {repo}/pulls/54/more, {repo}@evil.example/pulls/55, #0, #{'9' * 100}
A sentence that says Closes #60 is not a declaration.
> Supersedes: #61
    Closes: #62
<!--
Supersedes: #63
-->
```markdown
Closes: #64
````
~~~
Closes: #65
~~~
Closes: #66
"""
    assert list(_retire_targets(body, repo, 37).items()) == [
        (41, "supersedes"), (42, "supersedes"), (43, "supersedes"), (44, "closes"),
        (45, "closes"), (47, "closes"), (53, "closes"), (66, "closes"),
    ]


def test_retire_targets_caps_unique_nonself_references_in_body_order():
    body = "Closes: #37, #45, #45\nSupersedes " + ", ".join(f"#{n}" for n in range(1, 12))
    assert list(_retire_targets(body, RULE["repo"], 37).items()) == [
        (45, "closes"), *((n, "supersedes") for n in range(1, 10)),
    ]


def retirement_setup(tmp_path, monkeypatch, *, directives, targets, dry_run=False):
    rig, watch, pr, merger = setup(tmp_path, dry_run=dry_run)
    pr = replace(pr, body=f"{pr.body}\n{directives}")
    rig.forgejo.pulls.update({row.number: row for row in (pr, *targets)})
    monkeypatch.setattr(rig.checkout, "merge_bases", lambda *_: (pr.base_sha,))
    for target in targets:
        rig.forgejo.branches[target.head_ref] = target.head_sha
    return rig, watch, pr, merger


def landing_outcome(tmp_path, watch, pr):
    return [
        row["facts"]["outcome"]
        for row in replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}")
        if row["phase"] == "receipt"
    ]


def test_successful_landing_retires_open_prs_only(tmp_path, monkeypatch, caplog):
    old = _merge_pull(38, author="human", base_ref="arrdem/older-stack", head_repo="human/fork")
    closed = _merge_pull(39, state="closed")
    merged = _merge_pull(40, merged=True)
    foreign = _merge_pull(41, base_repo="other/repo")
    obsolete = _merge_pull(42, base_ref="trunk")
    rig, watch, pr, merger = retirement_setup(
        tmp_path, monkeypatch, directives="Supersedes: #100, #38, #39, #40, #41\nCloses: #38, #42",
        targets=(old, closed, merged, foreign, obsolete),
    )
    approve(rig.forgejo, pr)
    rig.web.register_pr_ownership(RULE["repo"], obsolete, RULE["owner"])
    probes = []
    pull = merger.pull

    def probe(number):
        assert merger.merged == [(pr.number, pr.head_sha)]
        probes.append(number)
        return pull(number)

    monkeypatch.setattr(merger, "pull", probe)
    sweep(rig, watch)

    assert landing_outcome(tmp_path, watch, pr) == [MergeOutcome.MERGED]
    assert probes == [100, 38, 39, 40, 41, 42]
    assert merger.comments == [
        (n, f"{reason} #{pr.number} (merged into trunk at {pr.head_sha[:10]}). "
            "Closing; branch and commits remain on the forge.")
        for n, reason in [(38, "Superseded by"), (42, "Closed on merge of")]
    ]
    assert not rig.forgejo.comments
    for target in (old, obsolete):
        assert merger.pulls[target.number] == replace(target, state="closed", closed_at=NOW)
        assert rig.forgejo.branches[target.head_ref] == target.head_sha
    for target in (closed, merged, foreign):
        assert merger.pulls[target.number] == target
    assert not [row for row in caplog.records if row.name == "firestorm.watch.landing"]

    sweep(rig, watch, after=1)
    assert rig.web.q.pr_owner(repo=RULE["repo"], pr_number=obsolete.number).state == "closed"
    assert [number for number, _ in merger.comments] == [38, 42]


@pytest.mark.parametrize(
    ("operation", "error"),
    [
        ("pull", ForgejoError("forge unavailable", status=503)),
        ("pull", ValueError("invalid forge response")),
        ("pull", KeyError("number")),
        ("comment", ForgejoError("comment failed", status=502)),
        # A 404 on a write is not a missing-PR probe and is still logged.
        ("close_pull", ForgejoError("close failed", status=404)),
    ],
)
def test_retire_failure_is_logged_and_does_not_stop_landing_or_other_targets(
    tmp_path, monkeypatch, caplog, operation, error,
):
    first, last = _merge_pull(38), _merge_pull(39)
    rig, watch, pr, merger = retirement_setup(
        tmp_path, monkeypatch, directives="Closes #38, #39", targets=(first, last),
    )
    approve(rig.forgejo, pr)
    perform = getattr(merger, operation)

    def fail_first(number, *args):
        if number == first.number:
            raise error
        return perform(number, *args)

    monkeypatch.setattr(merger, operation, fail_first)
    sweep(rig, watch)
    assert landing_outcome(tmp_path, watch, pr) == [MergeOutcome.MERGED]
    assert merger.pulls[first.number] == first
    assert merger.pulls[last.number].state == "closed"
    assert [number for number, _ in merger.comments] == ([38, 39] if operation == "close_pull" else [39])
    [record] = [row for row in caplog.records if row.name == "firestorm.watch.landing"]
    assert f"After merging #{pr.number}, could not retire PR #{first.number}:" in record.message


@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("dry_run", MergeOutcome.WAIT), ("wait", MergeOutcome.WAIT), ("refused", MergeOutcome.REFUSED),
        ("needs_update", MergeOutcome.NEEDS_UPDATE), ("rebase_conflict", MergeOutcome.REBASE_CONFLICT),
        ("unconfirmed", MergeOutcome.UNCONFIRMED),
    ],
)
def test_landing_without_acknowledged_merge_never_retires_prs(tmp_path, monkeypatch, case, expected):
    target = _merge_pull(38)
    rig, watch, pr, merger = retirement_setup(
        tmp_path, monkeypatch, directives="Supersedes: #38", targets=(target,), dry_run=case == "dry_run",
    )
    if case != "wait":
        approve(rig.forgejo, pr)
    if case == "refused":
        merger.login = "not-the-landing-principal"

    def reject_merge(*args, **kwargs):
        if case == "needs_update":
            raise ForgejoMergeNeedsUpdate("Branch behind", status=405)
        if case == "rebase_conflict":
            raise ForgejoMergeRebaseConflict("Conflict", commit_sha=pr.head_sha)
        if case == "unconfirmed":
            raise ForgejoError("forge unavailable", status=503)
        pytest.fail(f"Unexpected merge attempt in {case}")

    def reject_probe(number):
        pytest.fail(f"Unexpected retirement probe for #{number} in {case}")

    monkeypatch.setattr(merger, "merge", reject_merge)
    monkeypatch.setattr(merger, "pull", reject_probe)
    sweep(rig, watch)
    assert landing_outcome(tmp_path, watch, pr) == [expected]
    assert merger.pulls[target.number] == target
    assert not merger.comments


STANDING_LANDING = """
load("@firestorm//defs:landing.star", "Landing", "landing_blocker", "squash_request")

def campaign(pr):
    if pr.delivery != "review-watch" or not pr.head_ref.startswith("arrdem/"):
        return step.done(turn = "director", action = "director", reason = "Not delegated")
    if not pr.detailed:
        return step.classical(turn = "landing", action = "observe", reason = "Read live facts")
    return readiness

def readiness(pr):
    reason = landing_blocker(pr, ["Bazel Test / Test (pull_request)"])
    if reason != None:
        return step.wait(turn = "landing", action = "wait", reason = reason)
    return step.classical(turn = "landing", action = "squash", landing = squash_request(pr), reason = "Ready")

ktf_landing = storm.machine(name = "ktf_landing", entry = campaign, args = [Landing], decision = True)
"""


def _standing_mend_setup(
    tmp_path,
    *,
    owner="cl-mend",
    head_ref="arrdem/flake-42-fix",
    mend_merge="review-watch",
    grant_owner="*",
    policy="standing",
    register_owner=True,
):
    sources = {
        "example": EXAMPLE.read_text(),
        "standing": STANDING_LANDING,
        "affirmative": AFFIRMATIVE,
        "default": None,
    }
    rig, watch = _merge_watch(
        tmp_path,
        auto_rebase=True,
        task_merge="review-watch",
        mend_merge=mend_merge,
        landing_source=sources[policy],
    )
    reviewer = rig.forgejo
    read_ci = reviewer.ci

    def ci(head):
        state, rows = read_ci(head)
        return state, [dict(row, context=CHECK) if row["context"] == "test" else row for row in rows]

    reviewer.ci = ci
    merger = FakeForgejo([])
    merger.login = RULE["landing_login"]
    merger.pulls = reviewer.pulls
    rule = RULE | {"owner": grant_owner, "head_prefixes": ["arrdem/flake-", "arrdem/isolated-"]}
    watch.environ[GRANT_ENV] = json.dumps(rule)
    watch.environ[LANDING_TOKEN_ENV] = "landing-only"
    clients = {watch.environ["FIRESTORM_REVIEWER_TOKEN"]: reviewer, watch.environ[LANDING_TOKEN_ENV]: merger}
    watch.forge = lambda _config, token: clients[token]
    pr = _merge_pull(42, base_ref="trunk", head_ref=head_ref)
    reviewer.branches[pr.head_ref] = pr.head_sha
    reviewer.branches[pr.base_ref] = pr.base_sha
    if register_owner:
        rig.web.register_pr_ownership(RULE["repo"], pr, owner)
    reviewer.pulls[pr.number] = pr
    approve(reviewer, pr)
    return rig, watch, pr, merger


@pytest.mark.parametrize(
    "owner,head_ref,grant_owner",
    [
        ("cl-mend", "arrdem/flake-42-fix", "*"),
        ("cl-mend", "arrdem/flake-42-fix", "cl-mend"),
        ("cl-isolated", "arrdem/isolated-42-fix", "*"),
    ],
)
def test_standing_mend_delegates_protected_landing_to_review_watch(tmp_path, owner, head_ref, grant_owner):
    rig, watch, pr, merger = _standing_mend_setup(
        tmp_path, owner=owner, head_ref=head_ref, mend_merge="review-watch", grant_owner=grant_owner
    )
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["owner"] == owner
    assert trace["facts"]["delivery"] == "review-watch"
    assert trace["facts"]["owner_policy"] == watch.bound.manifest_id
    assert trace["outcome"]["action"] == "squash"
    assert merger.merged == [(pr.number, pr.head_sha)]


@pytest.mark.parametrize("mode", ["director", "auto"])
def test_standing_mend_non_delegated_merge_mode_cannot_auto_land(tmp_path, mode):
    rig, watch, pr, merger = _standing_mend_setup(tmp_path, mend_merge=mode, policy="affirmative")
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["delivery"] == mode
    assert not merger.merged


def test_standing_mend_held_job_revokes_delegation(tmp_path):
    rig, watch, pr, merger = _standing_mend_setup(tmp_path, mend_merge="review-watch", policy="affirmative")
    rig.web.set_job_state("cl-mend", "paused")
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["delivery"] == "director"
    assert not merger.merged


def test_standing_mend_manifest_mismatch_revokes_delegation(tmp_path, monkeypatch):
    rig, watch, pr, merger = _standing_mend_setup(tmp_path, mend_merge="review-watch", policy="affirmative")
    real = landing_mod.standing_target_for_job

    def stale_manifest(instance, job_id, job, **kw):
        direct = real(instance, job_id, job, **kw)
        if direct is None:
            return None
        applied, found = direct
        return applied, replace(found, manifest_id="sha256:stale-manifest")

    monkeypatch.setattr(landing_mod, "standing_target_for_job", stale_manifest)
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["delivery"] == "director"
    assert trace["facts"]["owner_policy"] == "sha256:stale-manifest"
    assert not merger.merged


def test_standing_mend_review_ref_mismatch_revokes_delegation(tmp_path, monkeypatch):
    rig, watch, pr, merger = _standing_mend_setup(tmp_path, mend_merge="review-watch", policy="affirmative")
    real = landing_mod.standing_target_for_job

    def other_reviewer(instance, job_id, job, **kw):
        direct = real(instance, job_id, job, **kw)
        if direct is None:
            return None
        applied, found = direct
        target = dict(found.target, attr={**found.target["attr"], "review_ref": {"ref": "other-review"}})
        return applied, replace(found, target=target)

    monkeypatch.setattr(landing_mod, "standing_target_for_job", other_reviewer)
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["delivery"] == "director"
    assert not merger.merged


def test_untriggered_mend_minion_cannot_delegate_as_standing_owner(tmp_path):
    rig, watch, pr, merger = _standing_mend_setup(
        tmp_path,
        owner="cl-tasks",
        head_ref="arrdem/flake-42-fix",
        mend_merge="review-watch",
        policy="affirmative",
        register_owner=False,
    )
    rig.web.register_bundle_job(
        "cl-tasks", "Tasks", f"midden:{PROJECT}", project=PROJECT, forge="https://git.tirefireind.us"
    )
    rig.web.register_pr_ownership(RULE["repo"], pr, "cl-tasks")
    sweep(rig, watch)
    trace = traces(watch, pr, phase="settled")
    assert trace["facts"]["delivery"] == "director"
    assert not merger.merged


def test_squash_wire_request_pins_head_and_leaves_branch(monkeypatch):
    forge = Forgejo("https://forge.example", "test/repo", "fake-author-token")
    calls = []
    monkeypatch.setattr(forge, "_call", lambda *args, **options: calls.append((args, options)))
    forge.merge(37, head_sha=sha(37), message="", style="squash")
    assert calls == [
        (
            ("POST", "/repos/test/repo/pulls/37/merge"),
            {
                "body": {
                    "Do": "squash",
                    "head_commit_id": sha(37),
                    "merge_message_field": "",
                    "delete_branch_after_merge": False,
                }
            },
        )
    ]
