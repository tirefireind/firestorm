"""A review and the repository's checks independently feed the integration gate."""

from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace

import pytest
from saved_fixture import build_saved_fixture, replay_saved_fixture
from test_bundle_binding import SECRETS, _merge_pull, _merge_watch, apply
from watch_rig import NOW

from firestorm.bundles import stormfile
from firestorm.bundles.continuation_replay import replay_review_continuation, replay_review_intent
from firestorm.bundles.manifest import build_stormfile, install
from firestorm.bundles.replay import replay_bundle
from firestorm.plugins.forgejo import Forgejo, ForgejoError, ci_verdict
from firestorm.watch import policy
from firestorm.watch.review_continuation import CONTINUATION, STATUS, ContinuationPolicy, compatibility_policy
from firestorm.watch.review_publication import PUBLICATION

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


def _report(rig, watch, pr, activation, verdict, *, body="Technical review findings."):
    rig.web.record_pr_review(
        command_id="review",
        activation_id=activation,
        pr=pr.number,
        head_sha=pr.head_sha,
        verdict=verdict,
        body=body,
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


@pytest.mark.parametrize("legacy_pin", [False, True])
def test_replay_cannot_read_findings_after_candidate_stops_publication(tmp_path, monkeypatch, legacy_pin):
    rig, watch = _merge_watch(tmp_path)
    stormfile = tmp_path / "stormfile/Stormfile"
    stock = build_stormfile(stormfile)
    if legacy_pin:
        legacy = build_stormfile(stormfile)
        target = next(
            flow for fs in legacy.manifest["flowsets"] for flow in fs["flows"] if flow["name"] == watch.job_id
        )
        del target["attr"][PUBLICATION]
        install(legacy, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    pr = _merge_pull(31)
    findings_reads = []

    def embed(findings):
        findings_reads.extend(findings)
        return [(1.0,)]

    activation = _dispatch(rig, watch, pr)
    monkeypatch.setattr(
        watch.work, "finding_embeddings", SimpleNamespace(embed=embed, compare=lambda *_: [], space="test")
    )
    _report(rig, watch, pr, activation, "request_changes", body="- **P1** A new blocking finding")
    assert len(findings_reads) == 1
    assert _state(rig, pr, REVIEW) == "failure"
    writes = rig.forgejo.posted[:], rig.forgejo.status_posts[:]

    entity = f"publication:{activation}"
    recorded = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=stock)
    plans = [row for row in recorded if row["phase"] == "plan"]
    assert [row["replayed_intent"]["action"] for row in plans] == ["observe_findings", "post"]
    assert [row["facts"]["findings_observed"] for row in plans] == [False, True]
    assert [row["replayed_intent"] for row in recorded if row["phase"] == "settle"] == [
        ["findings", "status", "repair", "answer"],
    ]
    assert all(row["matches"] for row in recorded)

    stormfile.with_name("_publication.star").write_text(
        'load("//projects/firestorm/defs:review_publication.star", stock = "review_publication")\n'
        "def stop_before_findings(phase, facts):\n"
        "    plan = stock(phase, facts)\n"
        '    if phase == "plan" and plan["action"] == "observe_findings":\n'
        '        return {"action": "wait"}\n'
        "    return plan\n"
    )
    stormfile.write_text(
        stormfile.read_text().replace(
            '    name = "cl-review",',
            '    name = "cl-review",\n    review_publication = storm.function(":_publication.star", "stop_before_findings"),',
        )
    )
    candidate = build_saved_fixture(stormfile)
    shadow = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=candidate)
    first_plan = next(i for i, row in enumerate(shadow) if row["phase"] == "plan")
    assert shadow[first_plan]["replayed_intent"] == {"action": "wait"}
    tail = shadow[first_plan + 1 :]
    assert {"plan", "settle", "entry", STATUS, "route"} <= {row["phase"] for row in tail}
    assert all(row.get("unavailable") and row["matches"] is None for row in tail)

    report = replay_saved_fixture(stormfile, tmp_path, since=NOW.isoformat())
    [changed] = [row for row in report["samples"]["outcome_changed"] if row["entity_key"] == entity]
    assert changed["chart"] == PUBLICATION and changed["phase"] == "plan"
    assert changed["after"]["intent"] == {"action": "wait"}
    unavailable = {row["phase"] for row in report["unavailable_samples"] if row["entity_key"] == entity}
    assert {"plan", "write", "settle", "entry", STATUS, "route"} <= unavailable
    assert (rig.forgejo.posted, rig.forgejo.status_posts) == writes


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
    apply(
        tmp_path,
        tmp_path,
        review_settings=settings + '\n    decisions = {"review_status": storm.function(":_status.star", "pause")},',
    )
    stormfile = tmp_path / "stormfile/Stormfile"
    gate = build_saved_fixture(stormfile)
    # Older targets can pin a status override without pinning a continuation.
    old_gate = build_saved_fixture(stormfile)
    status_source = stormfile.with_name("_status.star")
    status_source.write_text(status_source.read_text().replace('ready = "pending"', 'ready = "pending", index = 99'))
    invalid = build_saved_fixture(stormfile)
    target = next(flow for fs in old_gate.manifest["flowsets"] for flow in fs["flows"] if flow["name"] == watch.job_id)
    del target["decisions"][CONTINUATION]
    install(old_gate, tmp_path, environ=SECRETS, read_1password=lambda _: True)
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

    entity = f"pr:{pr.number}"
    writes = forge.status_posts[:], forge.merged[:]
    recorded = replay_review_continuation(tmp_path, watch.job_id, entity)
    assert all(row["matches"] for row in recorded)
    last_entry = max(i for i, row in enumerate(recorded) if row["phase"] == "entry")
    stock = next(row for row in recorded[last_entry:] if row["phase"] == STATUS)
    assert stock["recorded_intent"]["ready"] == "success"
    gated = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=gate)
    shadow = next(row for row in gated[last_entry:] if row["phase"] == STATUS)
    assert shadow["facts"] == stock["facts"]
    assert shadow["replayed_intent"]["ready"] == "pending"
    assert shadow["replayed_intent"]["reason"] == "Manual gate" and not shadow["matches"]
    # The review write is unchanged, so its acknowledgment is usable. The
    # pending ready write is different and cannot borrow the live green receipt.
    tail = gated[gated.index(shadow) :]
    ready = next(row for row in tail if row["phase"] == "ready")
    assert ready["replayed_facts"]["projection"] == shadow["replayed_intent"]
    assert ready["replayed_facts"]["review_ack"]
    assert ready["replayed_intent"] == ["pending", "Manual gate"]
    for phase in ("route", "integration", "receipt"):
        row = next(row for row in tail if row["phase"] == phase)
        assert row["replayed_intent"] is None and row["unavailable"]

    rejected = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=invalid)
    [mandatory] = [row for row in rejected if row["phase"] == STATUS and row["recorded_intent"].get("mandatory")]
    assert mandatory["matches"] and not mandatory["replayed_host_refused"]
    refused = next(row for row in rejected[last_entry:] if row["phase"] == STATUS)
    assert not refused["matches"] and refused["replayed_host_refused"] and refused["replayed_intent"] is None
    refused_ready = next(row for row in rejected[last_entry:] if row["phase"] == "ready")
    assert refused_ready["unavailable"] and refused_ready["matches"] is None
    assert (forge.status_posts, forge.merged) == writes


@pytest.mark.parametrize("required_state", ["success", "pending"])
def test_integration_obeys_applied_check_selection(tmp_path, monkeypatch, required_state):
    rig, watch = _merge_watch(tmp_path)
    pr = _merge_pull(31)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.review(pr.number, forge.login, "APPROVED", pr.head_sha)
    raw_ci = forge.ci

    def ci(head):
        _, statuses = raw_ci(head)
        statuses += [
            {"context": "ci/required", "status": required_state},
            {"context": "ci/optional", "status": "failure"},
        ]
        return ci_verdict(statuses), statuses

    monkeypatch.setattr(forge, "ci", ci)
    rig.tick(0, service=watch)
    assert not forge.merged
    assert _state(rig, pr, READY) == "failure"
    strict_pin = watch.bound.manifest_id
    strict = build_stormfile(tmp_path / "stormfile/Stormfile")

    (tmp_path / "stormfile/_checks.star").write_text(
        'load("@firestorm//defs:review_continuation.star", stock = "review_continuation")\n'
        "def decide(phase, facts):\n"
        '    return ["ci/required"] if phase == "checks" else stock(phase, facts)\n'
    )
    apply(
        tmp_path,
        tmp_path,
        review_settings=(
            f'    auto_merge_bases = ["{pr.base_ref}"],\n'
            '    decisions = {"review_continuation": storm.function(":_checks.star", "decide")},'
        ),
    )
    required = build_saved_fixture(tmp_path / "stormfile/Stormfile")
    assert watch.bound.manifest_id == strict_pin
    shadow = replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}", candidate=required)
    [ready] = [row for row in shadow if row["phase"] == "ready"]
    assert ready["replayed_intent"][0] == required_state
    assert not forge.merged

    rig.tick(301, service=watch)
    assert watch.bound.manifest_id != strict_pin
    assert _state(rig, pr, READY) == required_state
    assert forge.merged == ([(pr.number, pr.head_sha)] if required_state == "success" else [])
    if required_state == "success":
        recorded = replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}")
        assert all(row["matches"] for row in recorded)
        [integrate] = [row for row in recorded if row["phase"] == "integration"]
        assert (integrate["facts"]["ci"], integrate["recorded_intent"]) == ("success", "merge")
        shadow = replay_review_continuation(tmp_path, watch.job_id, f"pr:{pr.number}", candidate=strict)
        [integrate] = [row for row in shadow if row["phase"] == "integration"]
        assert integrate["unavailable"] and integrate["replayed_intent"] is None


def test_legacy_entry_replay_keeps_the_verdict_executor_allowlist(monkeypatch):
    monkeypatch.setattr(ContinuationPolicy, "decide", lambda *args: "revoke")
    pin = compatibility_policy()
    legacy = {"facts": {"origin": "verdict"}}
    assert replay_review_intent(pin, "entry", legacy) == ("revoke", True)
    legacy["facts"]["origin"] = "sweep"
    assert replay_review_intent(pin, "entry", legacy) == ("revoke", False)


@pytest.mark.parametrize("legacy", [False, True])
def test_shipped_readiness_does_not_read_the_running_turn_definition(tmp_path, monkeypatch, legacy):
    path = tmp_path / "stormfile/Stormfile"
    resolve_label = stormfile.resolve_label

    def legacy_label(label, *args, **kwargs):
        source = resolve_label(label, *args, **kwargs)
        if label in {"@firestorm//defs:minions.star", "//projects/firestorm/defs:minions.star"}:
            frozen = tmp_path / "minions.star"
            frozen.write_text(
                "".join(
                    line for line in source.read_text().splitlines(keepends=True) if '"verdicts_at_head":' not in line
                )
            )
            return frozen
        return source

    with monkeypatch.context() as build:
        if legacy:
            build.setattr(stormfile, "resolve_label", legacy_label)
        rig, watch = _merge_watch(tmp_path)
        stock = build_stormfile(path)
    pr = _merge_pull(31)
    forge = rig.forgejo
    forge.pulls[pr.number] = pr
    forge.review(pr.number, forge.login, "APPROVED", pr.head_sha)
    forge.refuse_merges = 1  # Keep the same exact-head PR open after the first write attempt.
    original = policy._review_chart()

    class ChangedTurn:
        definition = original.definition

        def call(self, symbol, *args):
            if symbol == "review_status":
                pytest.fail("readiness loaded the running status function")
            if symbol == "verdicts_at_head":
                return {}  # The new release no longer selects the approval.
            return original.call(symbol, *args)

    monkeypatch.setattr(policy, "_review_chart", ChangedTurn)
    assert rig.tick(0, service=watch)["sweep"]["error"] is None
    assert _state(rig, pr, READY) == "success"
    assert forge.merge_styles == ["squash"] and not forge.merged
    assert watch.bound.manifest_id == stock.manifest_id
    assert (watch.bound.review_continuation.verdicts.definition["override"] is None) == legacy
    entity = f"pr:{pr.number}"
    phase = "verdicts_at_head"
    receipts = replay_review_continuation(tmp_path, watch.job_id, entity)
    selections = [row for row in receipts if row["phase"] == phase]
    assert [row["facts"]["stage"] for row in selections] == ["sweep", "integration"]
    assert all(row["matches"] and row["recorded_intent"] == 0 for row in selections)

    # Install the same new selector explicitly. The candidate replay can compare
    # the selection, not borrow the old readiness and merge acknowledgments.
    (path.parent / "_selector.star").write_text("def select(reviews, head, equivalents):\n    return {}\n")
    path.write_text(
        path.read_text().replace(
            '    name = "cl-review",',
            '    name = "cl-review",\n    decisions = {"verdicts_at_head": storm.function(":_selector.star", "select")},',
        )
    )
    candidate = build_saved_fixture(path)
    writes = forge.status_posts[:], forge.merge_styles[:]
    shadow = replay_review_continuation(tmp_path, watch.job_id, entity, candidate=candidate)
    assert next(row for row in shadow if row["phase"] == phase)["replayed_intent"] is None
    assert next(row for row in shadow if row["phase"] == STATUS)["unavailable"]
    generalized = replay_bundle(candidate, tmp_path, since=NOW.isoformat())
    assert any(row["phase"] == phase for row in generalized["samples"]["outcome_changed"])
    assert (forge.status_posts, forge.merge_styles) == writes
    assert watch.bound.manifest_id == stock.manifest_id

    install(candidate, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    assert rig.tick(301, service=watch)["sweep"]["error"] is None
    assert watch.bound.manifest_id == candidate.manifest_id
    assert _state(rig, pr, READY) == "pending"
    # A caller carrying an earlier green status cannot bypass fresh selection.
    watch.work._maybe_auto_merge(pr, NOW + timedelta(seconds=302), ready="success")
    assert forge.merge_styles == ["squash"] and not forge.merged

    install(stock, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    forge.review(pr.number, "human", "REQUEST_CHANGES", pr.head_sha)
    rig.tick(602, service=watch)
    assert _state(rig, pr, READY) == "failure" and not forge.merged
    forge.dismiss_review(pr.number, 1001, reason="Objection withdrawn")
    rig.tick(903, service=watch)
    assert _state(rig, pr, READY) == "success"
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
