"""A review and the repository's checks independently feed the integration gate."""

from dataclasses import replace
from datetime import timedelta

import pytest
from test_bundle_binding import _merge_pull, _merge_watch, apply
from watch_rig import NOW

from firestorm.watch.forgejo import Forgejo, ForgejoError

REVIEW = "firestorm/review"
READY = "firestorm/ready"
ACCEPTANCE = "firestorm/acceptance"


def test_forgejo_commit_status_payload(monkeypatch):
    forge = Forgejo("https://forge", "o/r", "token")
    calls = []
    monkeypatch.setattr(forge, "_call", lambda method, path, **kw: calls.append((method, path, kw)))
    forge.set_commit_status("abc", context=REVIEW, state="success", description="x" * 141, target_url="https://review")
    forge.set_commit_status("abc", context=READY, state="pending", description="Waiting")
    assert calls == [
        (
            "POST",
            "/repos/o/r/statuses/abc",
            {
                "body": {
                    "context": REVIEW,
                    "state": "success",
                    "description": "x" * 140,
                    "target_url": "https://review",
                }
            },
        ),
        (
            "POST",
            "/repos/o/r/statuses/abc",
            {
                "body": {
                    "context": READY,
                    "state": "pending",
                    "description": "Waiting",
                }
            },
        ),
    ]


def test_forgejo_ci_ignores_firestorm_but_exposes_its_contexts(monkeypatch):
    forge = Forgejo("https://forge", "o/r", "token")
    reply = {
        "state": "failure",
        "statuses": [
            {"context": READY, "status": "pending"},
            {"context": REVIEW, "status": "failure"},
            {"context": ACCEPTANCE, "status": "error"},
        ],
    }
    monkeypatch.setattr(forge, "_call", lambda *args, **kw: reply)
    state, contexts = forge.ci("abc")
    assert state == "none"
    assert {row["context"] for row in contexts} == {READY, REVIEW, ACCEPTANCE}
    reply["statuses"].append({"context": "ci/test", "status": "success"})
    assert forge.ci("abc")[0] == "success"


def test_ci_reads_pending_checks_past_a_green_first_page(monkeypatch):
    forge = Forgejo("https://forge", "o/r", "token")
    pages = []

    def status_page(method, path, *, query):
        pages.append(query["page"])
        if query["page"] == 1:
            return {"statuses": [{"context": f"ci/{i}", "status": "success"} for i in range(query["limit"])]}
        return {"statuses": [{"context": "ci/still-running", "status": "pending"}]}

    monkeypatch.setattr(forge, "_call", status_page)
    assert forge.ci("abc")[0] == "pending"
    assert pages == [1, 2]


def _state(rig, pr, context):
    return rig.forgejo.statuses[pr.head_sha, context]["status"]


def _dispatch(rig, watch, pr):
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(0, service=watch)
    rig.tick(301, service=watch)
    [activation] = [row["activation_id"] for row in rig.runners.launched if row["role"] == "critic"]
    return activation


def _report(rig, watch, pr, activation, verdict):
    rig.web.record_pr_review(
        command_id="review",
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict=verdict,
        body="Technical review findings.",
        summary="Review finished.",
        checks=[],
    )
    rig.tick(302, service=watch, sweep=False)


@pytest.mark.parametrize(
    ("verdict", "ci", "review", "ready", "merge"),
    [
        ("approve", "pending", "success", "pending", False),
        ("approve", "none", "success", "pending", False),
        ("approve", "warning", "success", "pending", False),
        ("approve", "failure", "success", "failure", False),
        ("approve", "success", "success", "success", True),
        ("request_changes", "success", "failure", "failure", False),
        ("no_verdict", "success", "error", "pending", False),
    ],
)
def test_review_and_ready_transitions(tmp_path, verdict, ci, review, ready, merge):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.ci_states[pr.head_sha] = ci
    activation = _dispatch(rig, watch, pr)
    assert _state(rig, pr, REVIEW) == "pending"
    _report(rig, watch, pr, activation, verdict)
    assert _state(rig, pr, REVIEW) == review
    assert _state(rig, pr, READY) == ready
    assert rig.forgejo.merged == ([(pr.number, pr.head_sha)] if merge else [])
    topics = rig.web.topics.digest("sv-netauth", NOW + timedelta(seconds=302))
    assert [(row["kind"], row["event_key"]) for row in topics] == ([("pr_merged", str(pr.number))] if merge else [])


@pytest.mark.parametrize("resolution", ["dismiss", "approve"])
def test_owner_objection_overrides_bot_green_on_both_contexts(tmp_path, resolution):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31, base_ref="trunk")
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.review(pr.number, forge.login, "APPROVED", pr.head_sha)
    forge.review(pr.number, "arrdem", "COMMENT", pr.head_sha)
    rig.tick(0, service=watch)
    assert [_state(rig, pr, c) for c in (REVIEW, READY)] == ["success", "success"]

    forge.review(pr.number, "arrdem", "REQUEST_CHANGES", pr.head_sha)
    link = pr.html_url + "#issuecomment-49364"
    request = replace(forge.others[pr.number][-1], html_url=link)
    forge.others[pr.number][-1] = request
    forge.review(pr.number, "arrdem", "COMMENT", pr.head_sha)
    forge.review(pr.number, "another", "APPROVED", pr.head_sha)
    rig.tick(301, service=watch)
    for context in (REVIEW, READY):
        status = forge.statuses[pr.head_sha, context]
        assert status["status"] == "failure"
        assert "Changes requested by @arrdem" in status["description"]
        assert status["target_url"] == link
    assert not forge.merged
    if resolution == "dismiss":
        forge.dismiss_review(pr.number, request.id, reason="resolved")
    else:
        forge.review(pr.number, "arrdem", "APPROVED", pr.head_sha)
    rig.tick(602, service=watch)
    assert [_state(rig, pr, c) for c in (REVIEW, READY)] == ["success", "success"]


def test_pinned_review_status_can_withhold_delivery_on_identical_facts(tmp_path):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.review(pr.number, forge.login, "APPROVED", pr.head_sha)
    (tmp_path / "stormfile/_status.star").write_text(
        'def pause(reviews, author, critic, technical, description, ci, acceptance, reviewable):\n'
        '    return dict(review = technical, description = description, ready = "pending", reason = "Manual gate")\n'
    )
    settings = '    auto_merge_bases = ["%s"],' % pr.base_ref
    apply(tmp_path, tmp_path, review_settings=settings +
          '\n    decisions = {"review_status": storm.function(":_status.star", "pause")},')
    rig.tick(0, service=watch)
    assert not forge.merged
    assert forge.statuses[pr.head_sha, READY]["description"] == "Manual gate"
    assert _state(rig, pr, REVIEW) == "success"
    pinned = watch.bound.manifest_id
    forge.review(pr.number, "arrdem", "REQUEST_CHANGES", pr.head_sha)
    link = pr.html_url + "#issuecomment-49364"
    request = replace(forge.others[pr.number][-1], html_url=link)
    forge.others[pr.number][-1] = request
    tick = rig.tick(100, service=watch)
    assert not tick.get("fault"), tick
    assert watch.bound.manifest_id == pinned
    for context in (REVIEW, READY):
        status = forge.statuses[pr.head_sha, context]
        assert status["status"] == "failure"
        assert status["description"] == "Changes requested by @arrdem"
        assert status["target_url"] == link
    assert not forge.merged
    forge.dismiss_review(pr.number, request.id, reason="resolved")
    rig.tick(200, service=watch)
    assert watch.bound.manifest_id == pinned
    assert forge.statuses[pr.head_sha, READY]["description"] == "Manual gate"
    assert not forge.merged
    apply(tmp_path, tmp_path, review_settings=settings)
    rig.tick(301, service=watch)
    assert forge.merged == [(pr.number, pr.head_sha)]


def test_owner_request_during_review_prevents_immediate_green_and_merge(tmp_path):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    activation = _dispatch(rig, watch, pr)
    rig.forgejo.review(pr.number, "arrdem", "REQUEST_CHANGES", pr.head_sha)
    _report(rig, watch, pr, activation, "approve")
    assert not rig.forgejo.merged
    assert [_state(rig, pr, c) for c in (REVIEW, READY)] == ["failure", "failure"]
    assert not any(post[2] == "success" for post in rig.forgejo.status_posts)


def test_approval_waits_for_ci_and_acceptance_and_posts_only_transitions(tmp_path):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    rig.forgejo.set_commit_status(pr.head_sha, context=ACCEPTANCE, state="pending", description="Waiting")
    activation = _dispatch(rig, watch, pr)
    _report(rig, watch, pr, activation, "approve")
    assert (_state(rig, pr, REVIEW), _state(rig, pr, READY)) == ("success", "pending")
    before = rig.forgejo.status_posts[:]
    restarted = rig.make(watch.job_id)
    restarted.environ.update(watch.environ)
    rig.tick(303, service=restarted)
    assert rig.forgejo.status_posts == before
    row = rig.dispatch.watches.projected_status(watch.job_id, watch.config.repo_key, pr, REVIEW)
    assert (row.state, row.description, row.target_url) == ("success", "Technical review approved", pr.html_url)

    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.tick(304, service=restarted)
    assert _state(rig, pr, READY) == "pending"
    assert not rig.forgejo.merged
    rig.forgejo.set_commit_status(pr.head_sha, context=ACCEPTANCE, state="failure", description="Rejected")
    rig.tick(305, service=restarted)
    assert _state(rig, pr, READY) == "failure"
    assert not rig.forgejo.merged
    rig.forgejo.set_commit_status(pr.head_sha, context=ACCEPTANCE, state="success", description="Accepted")
    rig.tick(306, service=restarted)
    assert _state(rig, pr, READY) == "success"
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]
    assert [post[2] for post in rig.forgejo.status_posts if post[1] == REVIEW] == ["pending", "success"]


def test_bad_status_write_does_not_break_review_or_allow_merge(tmp_path, monkeypatch, caplog):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    post = rig.forgejo.set_commit_status

    def unavailable(*args, **kwargs):
        raise ForgejoError("POST statuses -> 503", status=503)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", unavailable)
    activation = _dispatch(rig, watch, pr)
    assert "could not publish firestorm/review" in caplog.text
    _report(rig, watch, pr, activation, "approve")
    assert [row["event"] for row in rig.forgejo.posted] == ["APPROVED"]
    assert not rig.forgejo.merged
    assert not rig.dispatch.watches.projected_status(watch.job_id, watch.config.repo_key, pr, REVIEW)
    monkeypatch.setattr(rig.forgejo, "set_commit_status", post)
    rig.tick(303, service=watch)
    assert _state(rig, pr, REVIEW) == _state(rig, pr, READY) == "success"
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]


def test_published_review_alone_does_not_merge_if_ready_post_fails(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    activation = _dispatch(rig, watch, pr)
    post = rig.forgejo.set_commit_status

    def refuse_green_ready(*args, **kwargs):
        if (kwargs["context"], kwargs["state"]) == (READY, "success"):
            raise ForgejoError("POST statuses -> 503", status=503)
        post(*args, **kwargs)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", refuse_green_ready)
    _report(rig, watch, pr, activation, "approve")
    assert (_state(rig, pr, REVIEW), _state(rig, pr, READY)) == ("success", "pending")
    assert not rig.forgejo.merged
    monkeypatch.setattr(rig.forgejo, "set_commit_status", post)
    rig.tick(303, service=watch)
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]


def test_timed_out_status_write_invalidates_stale_green_ack(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.refuse_merges = 1
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    rig.tick(0, service=watch)
    assert _state(rig, pr, READY) == "success"
    assert not rig.forgejo.merged

    post = rig.forgejo.set_commit_status

    def write_pending_but_lose_response(sha, **kwargs):
        if kwargs["context"] == READY:
            if kwargs["state"] == "pending":
                post(sha, **kwargs)
            raise ForgejoError("POST statuses timed out")
        post(sha, **kwargs)

    monkeypatch.setattr(rig.forgejo, "set_commit_status", write_pending_but_lose_response)
    rig.forgejo.ci_states[pr.head_sha] = "pending"
    rig.tick(1, service=watch)
    row = rig.dispatch.watches.projected_status(watch.job_id, watch.config.repo_key, pr, READY)
    assert row.state == "success"
    assert _state(rig, pr, READY) == "pending"

    rig.forgejo.ci_states[pr.head_sha] = "success"
    rig.tick(2, service=watch)
    assert _state(rig, pr, READY) == "pending"
    assert not rig.forgejo.merged

    monkeypatch.setattr(rig.forgejo, "set_commit_status", post)
    rig.tick(3, service=watch)
    assert _state(rig, pr, READY) == "success"
    assert rig.forgejo.merged == [(pr.number, pr.head_sha)]


def test_live_acceptance_revocation_overrides_older_head_and_sweep_snapshot(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    rig.forgejo.set_commit_status("older-head", context=ACCEPTANCE, state="success", description="Accepted")
    rig.forgejo.set_commit_status(pr.head_sha, context=ACCEPTANCE, state="success", description="Accepted")
    live_pull = rig.forgejo.pull

    def reject_acceptance(number):
        rig.forgejo.set_commit_status(pr.head_sha, context=ACCEPTANCE, state="failure", description="Rejected")
        return live_pull(number)

    monkeypatch.setattr(rig.forgejo, "pull", reject_acceptance)
    rig.tick(0, service=watch)
    assert [post[2] for post in rig.forgejo.status_posts if post[1] == READY] == ["success", "failure"]
    assert not rig.forgejo.merged


def test_a_ci_rerun_before_the_merge_revokes_green(tmp_path, monkeypatch):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    live_pull = rig.forgejo.pull

    def start_rerun(number):
        rig.forgejo.ci_states[pr.head_sha] = "pending"
        return live_pull(number)

    monkeypatch.setattr(rig.forgejo, "pull", start_rerun)
    rig.tick(0, service=watch)
    assert [post[2] for post in rig.forgejo.status_posts if post[1] == READY] == ["success", "pending"]
    assert not rig.forgejo.merged


def test_a_draft_cannot_keep_a_green_gate(tmp_path):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    rig.forgejo.pulls[pr.number] = pr
    rig.forgejo.refuse_merges = 1
    rig.forgejo.review(pr.number, rig.forgejo.login, "APPROVED", pr.head_sha)
    rig.tick(0, service=watch)
    assert _state(rig, pr, READY) == "success"
    rig.forgejo.pulls[pr.number] = replace(pr, draft=True)
    rig.tick(1, service=watch)
    assert _state(rig, pr, READY) == "pending"
    assert not rig.forgejo.merged
