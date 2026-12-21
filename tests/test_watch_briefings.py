"""Watch the persisted PR stream; no forge client or runner is involved."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from urllib.parse import urlencode

import pytest
from watch_progress_fixture import response_tape

from firestorm import app as console
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.forgejo import PullRequest
from firestorm.pr_events import location
from firestorm.store import Store
from firestorm.watch.briefings import BriefingQuery, read_briefing
from firestorm.watch.cases import MendCases

NOW = datetime(2026, 12, 16, 15, 0, tzinfo=UTC)
FORGE = "https://forge.test"
PROJECT = "arrdem/source"
BASE = "arrdem/firestorm-review"
JOB = "source-review"
PR = 1139
HEAD = "a" * 40
BASE_SHA = "b" * 40
MERGED = "c" * 40
REBASED = "d" * 40
MERGE = {"mode": "outcome_only", "project": PROJECT, "repo": PROJECT, "base_ref": BASE, "pr": str(PR)}


@pytest.fixture
def watch(tmp_path):
    store = Store(tmp_path / "state.sqlite3")
    path = tmp_path / "dispatch.sqlite3"
    dispatch = DispatchStore(path)
    store.register_bundle_job(JOB, JOB, f"forgejo:{PROJECT}", project=PROJECT, forge=FORGE)
    dispatch.watches.ensure(JOB)

    def poll(mode, **filters):
        return read_briefing(store, path, BriefingQuery.parse({"mode": mode, **filters}))

    try:
        yield store, dispatch, poll
    finally:
        dispatch.db.close()
        store.db.close()


def test_progress_wakes_only_for_confirmed_outcomes_and_explicit_blockers(watch, tmp_path):
    store, dispatch, _ = watch
    tape = response_tape(store, dispatch, tmp_path / "dispatch.sqlite3")
    for scenario, expected in {
        "normal": {"blocker": "pr_action_required", "other_merge": "pr_merged", "merge": "pr_merged"},
        "pushes": {"push": "pr_head_changed", "blocker": "pr_action_required", "merge": "pr_merged"},
        "merge": {"merge": "pr_merged"},
    }.items():
        for stage, page in tape[scenario]["pages"].items():
            if stage not in expected:
                assert page["briefing"] is None, (scenario, stage)
            else:
                assert page["briefing"]["wake"]
                assert [item["source"] for item in page["briefing"]["items"]] == [expected[stage]]
            assert page["done"] == (scenario == "merge" and stage == "merge")


def test_push_opt_in_requires_exact_pr(watch):
    _, _, poll = watch
    with pytest.raises(ValueError, match="include_pushes=true requires"):
        poll("pr_progress", project=PROJECT, repo=PROJECT, base_ref=BASE, include_pushes="true")


def test_briefing_api_arms_without_replaying_existing_merge(watch, monkeypatch):
    store, _, _ = watch
    store.topics.pr_merged(FORGE, PROJECT, pull(), NOW)
    monkeypatch.setattr(console, "runtime", SimpleNamespace(driver_path=None, store=store), raising=False)

    async def request(query):
        messages = []

        async def send(message):
            messages.append(message)

        async def receive():
            return {"type": "http.request", "body": b""}

        await console.app(
            {
                "type": "http",
                "method": "GET",
                "path": "/api/watch-briefings",
                "scheme": "http",
                "headers": [],
                "query_string": urlencode(query).encode(),
            },
            receive,
            send,
        )
        return messages[0], json.loads(messages[1]["body"])

    response, armed = asyncio.run(request(MERGE))
    assert response["status"] == 200 and (b"cache-control", b"no-store") in response["headers"]
    assert armed["briefing"] is None and armed["cursor"] != "0"
    response, error = asyncio.run(request({"mode": "outcome_only", "pr": str(PR)}))
    assert response["status"] == 400 and "requires exact" in error["error"]


def pull(**overrides):
    return replace(
        PullRequest(
            number=PR,
            title="Release candidate",
            body="not in the briefing",
            author="someone",
            state="closed",
            draft=False,
            merged=True,
            head_sha=HEAD,
            head_ref="arrdem/release-candidate",
            head_repo=PROJECT,
            base_sha=BASE_SHA,
            base_ref=BASE,
            base_repo=PROJECT,
            labels=(),
            created_at=NOW,
            updated_at=NOW,
            html_url=f"{FORGE}/{PROJECT}/pulls/{PR}",
            closed_at=NOW,
            merge_commit_sha=MERGED,
        ),
        **overrides,
    )


def test_one_shot_merge_waits_for_verified_merge_commit(watch):
    store, _, poll = watch
    armed = poll(**MERGE)
    assert armed == {"cursor": "0", "interval_seconds": 15, "briefing": None, "done": False}
    # The topic exists before Forgejo has returned the actual squash/merge commit.
    store.topics.pr_merged(FORGE, PROJECT, pull(merge_commit_sha=None), NOW)
    assert poll(**MERGE, cursor=armed["cursor"])["briefing"] is None
    # Unrelated traffic with later IDs must not advance this watch past hydration.
    for n in range(PR + 1, PR + 85):
        store.topics.pr_merged(FORGE, PROJECT, pull(number=n), NOW)
    quiet = poll(**MERGE, cursor=armed["cursor"])
    assert quiet["briefing"] is None and not quiet["done"]
    store.topics.pr_merged(FORGE, PROJECT, pull(), NOW + timedelta(seconds=20))
    delivered = poll(**MERGE, cursor=quiet["cursor"])
    assert delivered["done"] is True
    briefing = delivered["briefing"]
    assert briefing["wake"] is True
    assert f"{PROJECT}#{PR} → {BASE}: merged at {MERGED}" in briefing["content"]
    assert len(briefing["items"]) == 1
    assert briefing["items"][0]["merge_commit_sha"] == MERGED
    assert briefing["items"][0]["head_sha"] == HEAD
    assert poll(**MERGE, cursor=delivered["cursor"])["briefing"] is None
    # Re-arming skips already confirmed history rather than deploying it again.
    rearmed = poll(**MERGE)
    assert rearmed["cursor"] == delivered["cursor"] and rearmed["briefing"] is None


@pytest.mark.parametrize("legacy", [False, True])
def test_placeholder_merge_stays_pending_until_exact_evidence_arrives(watch, legacy):
    store, _, poll = watch
    scope = {**MERGE, "mode": "pr_progress"}
    before = poll(**scope)["cursor"]
    if legacy:
        # Pre-normalization topic as written by an older release.
        store.q.record_pr_merge_topic(
            forge=FORGE,
            project=PROJECT,
            event_key=str(PR),
            summary="Merged PR",
            at=NOW.isoformat(),
            pr_detail=json.dumps(
                {
                    **location(FORGE, PROJECT, PR),
                    "outcome": "merged",
                    "head_sha": HEAD,
                    "base_ref": BASE,
                    "merge_commit_sha": "0" * 40,
                }
            ),
        )
        store.db.commit()
    else:
        store.topics.pr_merged(FORGE, PROJECT, pull(merge_commit_sha="0" * 40), NOW)
        row = store.db.execute("SELECT json_extract(pr_detail, '$.merge_commit_sha') FROM topic_event").fetchone()
        assert row[0] is None
    assert store.topics.pending_pr_merges(FORGE, PROJECT) == {PR}
    store.topics.pr_merged(FORGE, PROJECT, pull(head_sha=REBASED), NOW)
    still_pending = poll(**scope, cursor=before)
    assert still_pending["briefing"] is None
    assert store.topics.pending_pr_merges(FORGE, PROJECT) == {PR}
    store.topics.pr_merged(FORGE, PROJECT, pull(), NOW)
    assert store.topics.pending_pr_merges(FORGE, PROJECT) == set()
    page = poll(**scope, cursor=still_pending["cursor"])
    [item] = page["briefing"]["items"]
    assert item["merge_commit_sha"] == MERGED
    store.topics.pr_merged(FORGE, PROJECT, pull(), NOW)
    assert poll(**scope, cursor=page["cursor"])["briefing"] is None


@pytest.mark.parametrize(
    "different",
    [
        {"project": "other/source"},
        {"repo": "other/source"},
        {"base_ref": "trunk"},
        {"pr": "1138"},
        {"forge": "https://other-forge.test"},
    ],
)
def test_merge_watch_scope_is_exact(watch, different):
    store, _, poll = watch
    scope = {**MERGE, **different}
    armed = poll(**scope)
    store.topics.pr_merged(FORGE, PROJECT, pull(), NOW)
    result = poll(**scope, cursor=armed["cursor"])
    assert result["briefing"] is None and not result["done"]


@pytest.mark.parametrize("field", ["project", "repo", "base_ref", "pr"])
def test_outcome_requires_a_fully_qualified_pr(field):
    with pytest.raises(ValueError, match="requires exact"):
        BriefingQuery.parse({key: value for key, value in MERGE.items() if key != field})


def circuit(pr, *, code="circuit_open", action=True):
    return {
        "pr": pr,
        "repo": PROJECT,
        "forge": FORGE,
        "base_ref": BASE,
        "head_sha": HEAD,
        "outcome": "blocked",
        "action_required": action,
        "reason": {
            "code": code,
            "message": "Automatic repair is not progressing.",
            **({"blocking_prs": [PR + 12]} if code == "stack_guard" else {}),
        },
    }


def review(dispatch, pr, at, *, state="posted", revision=HEAD, base_ref=BASE, verdict="approve"):
    case_id = f"review-{pr}-{at}"
    now = NOW + timedelta(seconds=at)
    dispatch.watches.start_case(
        activation_id=case_id,
        watch_id=JOB,
        pr=pr,
        head_sha=revision,
        base_ref=base_ref,
        base_sha=BASE_SHA,
        attempt=at,
        slot=0,
        now=now,
        graph_revision=1,
        actor_profile_revision=1,
        actor={},
        prompt="",
    )
    dispatch.watches.finish_case(case_id, state, now=now, verdict=verdict, pr_detail=location(FORGE, PROJECT, pr))


def rebase(dispatch, pr, at):
    stamp = (NOW + timedelta(seconds=at)).isoformat()
    q = dispatch.watches.q
    with dispatch.db:
        [row] = q.claim_auto_rebase(
            repo=f"{FORGE}/{PROJECT}", watch_id=JOB, pr=pr, head_sha=HEAD, base_sha=BASE_SHA, at=stamp
        )
        q.set_auto_rebase_feed_base(id=row.id, base_ref=BASE)
        q.finish_auto_rebase(id=row.id, at=stamp, outcome="rebased", detail="Published", new_head_sha=REBASED)


def test_action_watch_handles_only_explicit_operator_blockers(watch):
    store, dispatch, poll = watch
    scope = {"project": PROJECT, "repo": PROJECT, "base_ref": BASE}
    armed = poll("action_required", **scope)
    review(dispatch, PR, 1)
    review(dispatch, PR, 2, state="awaiting_ci")
    review(dispatch, PR, 3, state="stale")
    rebase(dispatch, PR, 4)
    circuit_event = {**circuit(PR), "repo": f"{FORGE}/{PROJECT}", "project": PROJECT}
    store.append("", JOB, "review_repair_circuit_open", {**circuit_event, "action_required": "true"})
    quiet = poll("action_required", **scope, cursor=armed["cursor"])
    assert quiet["briefing"] is None and not quiet["done"]

    store.append("", JOB, "review_repair_circuit_open", circuit_event)
    with dispatch.db:
        for n, code in enumerate(("no_recorded_owner", "no_eligible_owner", "stack_guard"), 1):
            dispatch.watches.record_pr_feed_fact(
                JOB, PR + n, NOW, "pr_action_required", code, {**circuit(PR + n, code=code), "summary": code}
            )
    active = poll("action_required", **scope, cursor=quiet["cursor"])
    briefing = active["briefing"]
    assert briefing["wake"] and not active["done"]
    assert [item["reason"]["code"] for item in briefing["items"]] == [
        "circuit_open",
        "no_recorded_owner",
        "no_eligible_owner",
        "stack_guard",
    ]
    assert "Coordinate a stack restack" in briefing["content"] and "assign an eligible owner" in briefing["content"]
    assert f"blocking PRs #{PR + 12}" in briefing["content"]
    assert poll("action_required", **scope, cursor=active["cursor"])["briefing"] is None


def test_action_batch_keeps_unread_blockers_for_the_next_poll(watch):
    store, _, poll = watch
    armed = poll("action_required")
    for pr in range(PR, PR + 10):
        store.append("", JOB, "review_repair_circuit_open", {**circuit(pr), "project": PROJECT})
    first = poll("action_required", cursor=armed["cursor"])
    second = poll("action_required", cursor=first["cursor"])
    delivered = first["briefing"]["items"] + second["briefing"]["items"]
    assert [item["pr"] for item in delivered] == list(range(PR, PR + 10))
    assert poll("action_required", cursor=second["cursor"])["briefing"] is None


def test_noisy_routine_sequence_collapses_to_quiet_digest(watch):
    _, dispatch, poll = watch
    scope = {"project": PROJECT, "repo": PROJECT, "base_ref": BASE, "forge": FORGE}
    review(dispatch, PR + 10, 0)  # Add a row before arming rather than replaying history.
    armed = poll("routine_digest", **scope)
    assert armed["briefing"] is None and armed["interval_seconds"] == 300

    review(dispatch, PR + 1, 2, state="awaiting_ci")
    for n in range(3, 90):
        review(dispatch, PR, n, state="stale" if n % 2 else "posted")
    review(dispatch, PR + 2, 90, base_ref="trunk")
    rebase(dispatch, PR, 91)
    page = poll("routine_digest", **scope, cursor=armed["cursor"])
    briefing = page["briefing"]
    assert briefing["wake"] is False and not page["done"]
    assert [item["pr"] for item in briefing["items"]] == [PR, PR + 1]
    assert briefing["items"][0]["revision"] == REBASED
    assert briefing["items"][0]["outcome"] == "rebased"
    assert f"#{PR} → {BASE}: rebased · revision {REBASED[:12]}" in briefing["content"]
    assert briefing["content"].count("\n- ") == 2
    assert poll("routine_digest", **scope, cursor=page["cursor"])["briefing"] is None


@pytest.mark.parametrize("workflow", [False, True], ids=["review-case", "workflow-fact"])
def test_digest_uses_published_revision_when_rebase_and_stale_review_share_a_stamp(watch, workflow):
    _, dispatch, poll = watch
    armed = poll("routine_digest")
    if workflow:
        with dispatch.db:
            dispatch.watches.record_pr_feed_fact(
                JOB,
                PR,
                NOW + timedelta(seconds=10),
                "review_result",
                ["run", "stale"],
                {
                    **location(FORGE, PROJECT, PR),
                    "base_ref": BASE,
                    "head_sha": "e" * 40,
                    "outcome": "stale",
                    "action_required": False,
                },
            )
    else:
        review(dispatch, PR, 10, state="stale", revision="e" * 40)
    rebase(dispatch, PR, 10)

    page = poll("routine_digest", cursor=armed["cursor"])
    [item] = page["briefing"]["items"]
    assert (item["outcome"], item["revision"]) == ("rebased", REBASED)
    assert f"#{PR} → {BASE}: rebased · revision {REBASED[:12]}" in page["briefing"]["content"]


def test_digest_reads_late_commits_and_includes_posted_verdicts(watch):
    _, dispatch, poll = watch
    armed = poll("routine_digest")
    review(dispatch, PR, 100)
    first = poll("routine_digest", cursor=armed["cursor"])
    assert "posted (approve)" in first["briefing"]["content"]

    # This write commits after the poll despite carrying an earlier sweep stamp.
    review(dispatch, PR, 10, verdict="request_changes")
    second = poll("routine_digest", cursor=first["cursor"])
    [item] = second["briefing"]["items"]
    assert item["verdict"] == "request_changes"
    assert "posted (request changes)" in second["briefing"]["content"]
    assert poll("routine_digest", cursor=second["cursor"])["briefing"] is None


def test_digest_reports_a_released_review_even_with_the_same_event_id_and_stamp(watch):
    _, dispatch, poll = watch
    armed = poll("routine_digest")
    review(dispatch, PR, 10, state="held")
    first = poll("routine_digest", cursor=armed["cursor"])
    [held] = first["briefing"]["items"]
    assert held["outcome"] == "held"
    assert dispatch.watches.release_held(
        f"review-{PR}-10", "posted", now=NOW + timedelta(seconds=10), pr_detail=location(FORGE, PROJECT, PR)
    )
    second = poll("routine_digest", cursor=first["cursor"])
    [posted] = second["briefing"]["items"]
    assert (posted["id"], posted["outcome"]) == (held["id"], "posted")


@pytest.mark.parametrize("assisted", [False, True], ids=["classical", "repair"])
def test_digest_captures_rebase_publication(watch, assisted):
    _, dispatch, poll = watch
    q = dispatch.watches.q
    key = {"watch_id": JOB, "pr": PR, "head_sha": HEAD, "base_sha": BASE_SHA}
    activation = "rebase-case" if assisted else None
    mends = MendCases(dispatch.watches)
    armed = poll("routine_digest")
    if assisted:
        mends.start_case(
            activation_id=activation,
            watch_id=JOB,
            span=1,
            label="Rebase",
            branch="topic",
            trunk_sha=BASE_SHA,
            attempt=1,
            slot=0,
            now=NOW,
            graph_revision=1,
            actor_profile_revision=1,
            actor={},
            prompt="",
            kind="rebase",
            pr=PR,
            head_sha=HEAD,
        )
    with dispatch.db:
        q.remember_rebase(span=1, updated_at=NOW.isoformat(), **key)
        q.set_rebase_feed_base(base_ref=BASE, **key)
        q.finish_rebase(
            state="published", detail="Published", activation_id=activation, updated_at=NOW.isoformat(), **key
        )
        q.record_rebase_publication(repo_key=f"{FORGE}/{PROJECT}", new_head_sha=REBASED, patch_equivalent=1, **key)
    if assisted:
        assert mends.finish_case(activation, "updated", now=NOW)
    page = poll("routine_digest", cursor=armed["cursor"])
    [item] = page["briefing"]["items"]
    assert item["source"] == ("repair_result" if assisted else "classical_rebase")
    assert (item["outcome"], item["revision"]) == ("rebased", REBASED)


def test_digest_size_and_poll_cadence_are_bounded(watch):
    _, dispatch, poll = watch
    assert poll("routine_digest", interval_seconds="1")["interval_seconds"] == 60
    assert poll("routine_digest", interval_seconds="99999")["interval_seconds"] == 3600
    assert poll("action_required", interval_seconds="99999")["interval_seconds"] == 60
    armed = poll("routine_digest")
    for n in range(14):
        review(dispatch, PR + n, n + 1)
    page = poll("routine_digest", cursor=armed["cursor"])
    assert len(page["briefing"]["items"]) == 12
    assert "More PRs changed" in page["briefing"]["content"]
    assert poll("routine_digest", cursor=page["cursor"])["briefing"] is None
