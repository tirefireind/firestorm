"""Repeat blockers are withheld at publication, not treated as another repair verdict."""

from __future__ import annotations

import io
import json
import math
from dataclasses import replace
from datetime import timedelta

import pytest
from test_watch_service import Rig, apply_standing_review, register_chat
from watch_rig import NOW, pull, sha

from firestorm.bundles.replay import replay_bundle
from firestorm.plugins import embeddings
from firestorm.plugins.agent import FEED_SOURCE_ALIASES
from firestorm.plugins.forgejo import ForgejoError
from firestorm.watch import finding_similarity as similarity
from firestorm.watch.review_publication import PUBLICATION, compatibility_policy
from firestorm.watch.review_publication import load as load_publication

REPO = "https://forge/o/r"
PR = 31
NEXT_HEAD = "2" * 40
PRIOR = "Concurrent finalization loses the pending update"
DISTINCT = "A missing owner is not reported to the caller"
CANDIDATE = "Finalizing at the same time drops the staged write"


def body(headline: str, path: str = "src/example.py") -> str:
    return f"- **P1** `{path}:44` — {headline} (`integration`)\n  The caller observes an incomplete result."


def test_extracts_blockers_without_review_boilerplate():
    findings = similarity.extract_findings(
        "2 blocking, 1 advisory.\n\n### Blocking P0/P1\n"
        "- **P0** `./src/api.py:12-18` — A write is lost (`integration`, `schema`)\n"
        "  Reproduce it via [the caller](src/client.py#L20-L25) or `src/api.py:42`.\n"
        "  - This evidence is part of the same finding.\n"
        "- [P1] `BUILD.bazel:3`: Missing dependency\n"
        "- **P2** `src/tidy.py:10` — Polish\n"
        "\n### Checks\n- **P1** Fake blocker in checks\n"
        "\n### Non-blocking P2/P3\n- **P0** Fake advisory\n"
        "\n<sub>- **P1** Fake signature</sub>"
    )
    assert findings == [
        similarity.Finding(
            "A write is lost",
            "Reproduce it via [the caller](src/client.py#L20-L25) or `src/api.py:42`.\n"
            "- This evidence is part of the same finding.",
            ("src/api.py", "src/client.py"),
        ),
        similarity.Finding("Missing dependency", "", ("BUILD.bazel",)),
    ]


@pytest.mark.parametrize(
    "footer",
    [
        "**Checks:**",
        "Checks:",
        "### Non-blocking P2/P3",
        "<sub>signature",
        "<!-- firestorm-workflow:run -->",
        "<!-- firestorm-critic:run -->",
    ],
)
def test_findings_stop_at_each_kind_of_footer(footer):
    [finding] = similarity.extract_findings(f"{body(PRIOR)}\n\n{footer}\n- **P1** Common boilerplate")
    assert finding.headline == PRIOR
    assert "boilerplate" not in finding.embedding_text


def configure(rig, monkeypatch, *, score=0.84, fail=False):
    rig.service.environ.update(FIRESTORM_EMBEDDING_URL="http://embeddings/v1/", FIRESTORM_EMBEDDING_API_KEY="test")
    inputs = []

    def fake(request, *, timeout):
        assert request.full_url == "http://embeddings/v1/embeddings"
        assert request.get_header("Authorization") == "Bearer test"
        assert timeout <= 3
        payload = json.loads(request.data)
        assert payload["model"] == "qwen3-embedding:latest"
        inputs.extend(payload["input"])
        if fail:
            raise TimeoutError
        vectors = {
            PRIOR: [1, 0, 0],
            DISTINCT: [0.65, math.sqrt(1 - 0.65**2), 0],
            CANDIDATE: [score, 0, math.sqrt(1 - score**2)],
        }
        return io.BytesIO(
            json.dumps(
                {
                    "data": [
                        {"index": i, "embedding": vectors[text.splitlines()[0]]}
                        for i, text in reversed(list(enumerate(payload["input"])))
                    ]
                }
            ).encode()
        )

    monkeypatch.setattr(embeddings, "urlopen", fake)
    return inputs


def submit_next(rig, tick, text, *, head=None):
    if head is not None:
        rig.forgejo.pulls[PR] = replace(rig.forgejo.pull(PR), head_sha=head)
    [activation] = rig.tick(tick)["sweep"]["dispatched"]
    rig.submit(activation, "request_changes", body=text)
    [verdict] = rig.tick(tick + 1)["collected"]
    return activation, verdict


def test_distinct_at_point65_on_same_file_posts_and_is_persisted(tmp_path, monkeypatch):
    rig = Rig(tmp_path, [pull(PR)])
    inputs = configure(rig, monkeypatch)
    submit_next(rig, 0, body(PRIOR))
    _, verdict = submit_next(rig, 400, body(DISTINCT) + "\n\nChecks:\n- Common boilerplate", head=NEXT_HEAD)
    assert verdict["state"] == "posted"
    assert [post["commit_id"] for post in rig.forgejo.posted] == [sha(PR), NEXT_HEAD]
    history = rig.dispatch.watches.prior_review_findings(REPO, PR, sha(PR), rig.service.work.finding_embeddings.space)
    [finding] = history  # The same head wasn't selected as prior history.
    assert (finding.head_sha, finding.finding.headline, finding.finding.files) == (
        NEXT_HEAD,
        DISTINCT,
        ("src/example.py",),
    )
    assert finding.vector[0] == 0.65
    assert inputs[-1] == f"{DISTINCT}\nThe caller observes an incomplete result."
    assert rig.web.list_consultations() == []


@pytest.mark.parametrize(("score", "path"), [(0.84, "src/other.py"), (0.77, "src/example.py")])
def test_repeat_is_not_posted_or_routed_and_escalates_once(tmp_path, monkeypatch, score, path):
    pr = pull(PR)
    rig = Rig(tmp_path, [pr])
    configure(rig, monkeypatch, score=score)
    register_chat(rig)
    rig.web.register_pr_ownership(REPO, pr, "change-team")
    submit_next(rig, 0, body(PRIOR))
    assert rig.web.q.repair_decision(repo=REPO, publication=f"pr:{PR}:review:1")

    # One near-duplicate withholds the whole verdict, including the new P0.
    other_blocker = f"- **P0** `src/owner.py:12` — {DISTINCT}\n  The caller loses an update without notification."
    withheld_body = f"{body(CANDIDATE, path)}\n{other_blocker}\n\n### Checks\n- Reproduced in the caller."
    activation, verdict = submit_next(rig, 400, withheld_body, head=NEXT_HEAD)
    assert verdict["state"] == "duplicate_finding"
    assert len(rig.forgejo.posted) == 1
    assert not rig.web.q.outstanding_pr_repairs(repo=REPO).fetchall()
    assert not rig.web.q.repair_decision(repo=REPO, publication=f"pr:{PR}:review:2")

    cases = rig.dispatch.watches
    events = cases.q.feed_dispatch_events(
        jobs=None,
        job_id="cl-review",
        kind="verdict",
        include_noop=0,
        node=f"pr:{PR}",
        since=None,
        limit=30,
        **FEED_SOURCE_ALIASES,
    )
    [event] = [event for event in events if event.source == "review_finding_oscillation"]
    detail = json.loads(event.detail)
    assert detail["similarity"] == pytest.approx(score)
    assert detail["shared_files"] == ([path] if score == 0.77 else [])
    assert (detail["candidate"]["headline"], detail["prior"]["headline"]) == (CANDIDATE, PRIOR)

    [consult] = rig.web.list_consultations(job_id="change-team")
    assert consult["state"] == "awaiting_owner"
    comparison, _, complete_review = consult["question"].partition("\n\n### Full withheld review\n\n")
    assert PRIOR in comparison and CANDIDATE in comparison
    assert complete_review == withheld_body
    assert "allow" in {option["id"] for option in consult["options"]}

    # Replay the exact delivery with embeddings offline: don't undo the rejection or duplicate the question.
    work = rig.service.work
    work.finding_embeddings = None
    assert (
        work._post(cases.case(activation), rig.web.pr_review_for_activation(activation), NOW)[1]["state"]
        == "duplicate_finding"
    )
    assert rig.web.list_consultations(job_id="change-team") == [consult]
    assert rig.tick(1000)["sweep"]["dispatched"] == []
    assert len(rig.forgejo.posted) == 1


def test_shared_file_is_required_at_point77(tmp_path, monkeypatch):
    rig = Rig(tmp_path, [pull(PR)])
    configure(rig, monkeypatch, score=0.77)
    submit_next(rig, 0, body(PRIOR))
    _, verdict = submit_next(rig, 400, body(CANDIDATE, "src/other.py"), head=NEXT_HEAD)
    assert verdict["state"] == "posted"
    assert not rig.web.list_consultations()


@pytest.mark.parametrize("configured", [False, True])
def test_embeddings_fail_open_and_record_text(tmp_path, monkeypatch, configured):
    rig = Rig(tmp_path, [pull(PR)])
    configure(rig, monkeypatch)
    submit_next(rig, 0, body(PRIOR))
    if configured:
        configure(rig, monkeypatch, fail=True)
    else:
        rig.service.work.finding_embeddings = None
    _, verdict = submit_next(rig, 400, body(CANDIDATE), head=NEXT_HEAD)
    assert verdict["state"] == "posted"
    assert len(rig.forgejo.posted) == 2
    assert rig.dispatch.watches.q.recorded_review_findings(repo=REPO, pr_number=PR, review_id=2)
    assert not rig.web.list_consultations()


def test_workflow_publication_checks_new_findings_and_recovers_already_posted_ones(tmp_path, monkeypatch):
    pr = pull(PR)
    rig = Rig(tmp_path, [pr])
    configure(rig, monkeypatch)
    rig.tick()
    work, cases = rig.service.work, rig.dispatch.watches

    def run_at(pull_request, run_id):
        with cases.db:
            cases.q.insert_review_run(
                id=run_id,
                watch_id="cl-review",
                pr=PR,
                head_sha=pull_request.head_sha,
                base_ref=pull_request.base_ref,
                base_sha=pull_request.base_sha,
                manifest_id="test",
                event_json="{}",
                rule_key=None,
                supersession_group=None,
            )
        return cases.q.review_run_by_id(id=run_id)

    def publish(run, text):
        current = rig.forgejo.pull(PR)
        work.workflows._post(
            run,
            current,
            {
                "result": {"verdict": "request_changes", "summary": "A blocker", "body": text},
                "publish": True,
                "max_body_chars": None,
            },
            NOW,
            sign=False,
            legacy=False,
            dry_run=False,
        )
        return cases.q.review_run_by_id(id=run.id).state

    first = run_at(pr, "first")
    # Forge accepted the first publication, but the dispatcher stopped before persisting the findings.
    rig.forgejo.post_review(
        PR, event="REQUEST_CHANGES", commit_id=pr.head_sha, body=body(PRIOR) + "\n\n<!-- firestorm-workflow:first -->"
    )
    assert publish(first, body(PRIOR)) == "posted"
    assert cases.q.recorded_review_findings(repo=REPO, pr_number=PR, review_id=1)
    current = rig.forgejo.pulls[PR] = replace(pr, head_sha=NEXT_HEAD)
    assert publish(run_at(current, "second"), body(CANDIDATE)) == "duplicate_finding"
    assert len(rig.forgejo.posted) == 1
    assert len(rig.web.list_consultations()) == 1


@pytest.mark.parametrize("receipt_state", ["live", "dismissed", "superseded"])
def test_ambiguous_critic_post_replays_the_original_ordered_effects(tmp_path, monkeypatch, receipt_state):
    pr = pull(PR)
    rig = Rig(tmp_path, [pr])
    apply_standing_review(
        tmp_path,
        publication_policy="""
load("//projects/firestorm/defs:review_publication.star", "review_publication")
def publication(phase, facts):
    if phase == "settle" and facts["receipt_live"]:
        return ["repair", "status", "answer"]
    return review_publication(phase, facts)
""",
    )
    [activation] = rig.tick()["sweep"]["dispatched"]
    old_pin = rig.service.bound.manifest_id
    rig.submit(activation)
    post, reviews = rig.forgejo.post_review, rig.forgejo.reviews
    lost = []

    def post_then_timeout(*args, **kw):
        lost.append(post(*args, **kw))
        raise ForgejoError("timeout awaiting POST acknowledgement")

    monkeypatch.setattr(rig.forgejo, "post_review", post_then_timeout)
    assert rig.tick(10)["collected"][0]["state"] == "running"
    [ack] = lost

    # Restart under an alternate settlement policy, with the same receipt recovery
    # plan. An empty (or unavailable) review read is not permission to retry.
    apply_standing_review(
        tmp_path,
        publication_policy="""
load("//projects/firestorm/defs:review_publication.star", "review_publication")
def publication(phase, facts):
    if phase == "settle":
        return []
    return review_publication(phase, facts)
""",
    )
    rig.service = rig.make_service("cl-review")

    def unavailable(_pr):
        raise ForgejoError("GET reviews unavailable", status=503)

    monkeypatch.setattr(rig.forgejo, "reviews", unavailable)
    assert rig.tick(20)["collected"][0]["state"] == "running"
    monkeypatch.setattr(rig.forgejo, "reviews", lambda _pr: [])
    assert rig.tick(25)["collected"][0]["state"] == "running"
    assert rig.service.bound.manifest_id != old_pin
    assert len(rig.forgejo.posted) == 1

    calls = []
    work = rig.service.work

    def observe(obj, name, effect):
        original = getattr(obj, name)

        def call(*args, **kw):
            calls.append(effect)
            return original(*args, **kw)

        monkeypatch.setattr(obj, name, call)

    observe(work.repairs, "route", "repair")
    observe(work, "_status_after_verdict", "status")
    observe(work, "_answer", "answer")
    native = [replace(ack, dismissed=receipt_state == "dismissed")]
    if receipt_state == "superseded":
        native.append(replace(ack, id=ack.id + 1, state="REQUEST_CHANGES", body="New manual objection"))
    monkeypatch.setattr(rig.forgejo, "reviews", lambda number: native if number == PR else reviews(number))
    # A marker observed at the deadline wins over the unresolved outcome.
    outcome = rig.tick(910)["collected"][0]
    assert (outcome["state"], outcome["review_id"]) == ("posted", ack.id)
    assert calls == (["repair", "status", "answer"] if receipt_state == "live" else ["answer"])
    assert len(rig.forgejo.posted) == 1

    trace = rig.dispatch.watches.q.latest_decision_trace(
        watch_id="cl-review",
        chart=PUBLICATION,
        entity_key=f"publication:{activation}",
        phase="settle",
    )
    facts = json.loads(trace.observation_json)["facts"]
    alternate = load_publication(tmp_path, rig.service.bound.manifest_id, "cl-review")
    assert trace.revision == old_pin and alternate.decide("settle", facts)[0] == []
    shadow = replay_bundle(rig.service.bound.bundle, tmp_path, since=(NOW + timedelta(seconds=910)).isoformat())
    [settlement] = [row for row in shadow["samples"]["outcome_changed"] if row["decision_slot"] == PUBLICATION and row["phase"] == "settle"]
    assert settlement["before"]["intent"] == calls and settlement["after"]["intent"] == []
    assert len(rig.forgejo.posted) == 1



def test_unconfirmed_critic_write_releases_its_slot_without_reposting(tmp_path, monkeypatch):
    # The legacy watch has no publication attr and uses the digest-checked policy.
    rig = Rig(tmp_path, [pull(PR)])
    [activation] = rig.tick()["sweep"]["dispatched"]
    rig.submit(activation)
    post, calls = rig.forgejo.post_review, []

    def fail_once(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise ForgejoError("proxy did not forward POST", status=503)
        return post(*args, **kwargs)

    monkeypatch.setattr(rig.forgejo, "post_review", fail_once)
    assert rig.tick(10)["collected"][0]["state"] == "running"
    assert rig.forgejo.reviews(PR) == []
    rig.service = rig.make_service("cl-review")
    assert rig.tick(905)["collected"][0]["state"] == "running"
    [outcome] = rig.tick(910)["collected"]
    assert outcome["state"] == "publication_unresolved"
    assert "could not be confirmed" in outcome["detail"]
    assert rig.cases()[activation]["state"] == "publication_unresolved"
    assert not rig.service.work.running()

    rig.tick(1200)
    assert calls == [1] and not rig.forgejo.posted
    assert len(rig.runners.launched) == 1


def test_policy_cannot_post_a_review_after_live_head_changes(tmp_path, monkeypatch):
    pr = pull(PR)
    rig = Rig(tmp_path, [pr])
    apply_standing_review(
        tmp_path,
        publication_policy="""
def publication(phase, facts):
    return {"action": "post"} if phase == "plan" else []
""",
    )
    [activation] = rig.tick()["sweep"]["dispatched"]
    rig.submit(activation)
    # The collector sees a valid result even without another discovery pass.
    rig.forgejo.pulls[PR] = replace(pr, head_sha=NEXT_HEAD)
    outcome = rig.tick(10)["collected"][0]
    assert outcome["state"] == "failed" and "exceeds the observed authority" in outcome["detail"]
    assert not rig.forgejo.posted


def test_pinned_policy_can_publish_an_observed_repeat(tmp_path, monkeypatch):
    rig = Rig(tmp_path, [pull(PR)])
    configure(rig, monkeypatch, score=0.84)
    apply_standing_review(
        tmp_path,
        publication_policy="""
load("//projects/firestorm/defs:review_publication.star", "review_publication")
def publication(phase, facts):
    result = review_publication(phase, facts)
    if phase == "plan" and result["action"] == "consult_repeat":
        return {"action": "post"}
    return result
""",
    )
    submit_next(rig, 0, body(PRIOR))
    activation, verdict = submit_next(rig, 400, body(CANDIDATE), head=NEXT_HEAD)
    assert verdict["state"] == "posted"
    assert len(rig.forgejo.posted) == 2 and not rig.web.list_consultations()
    trace = rig.dispatch.watches.q.latest_decision_trace(
        watch_id="cl-review",
        chart=PUBLICATION,
        entity_key=f"publication:{activation}",
        phase="plan",
    )
    facts = json.loads(trace.observation_json)["facts"]
    assert compatibility_policy().decide("plan", facts)[0] == {"action": "consult_repeat", "match": 0}
