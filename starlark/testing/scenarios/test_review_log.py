"""Review observation histories driven by shipped Starlark, with no forge or actors."""

import json

import pytest
from firestorm.testing.scenario_log import assert_effects, replay
from storm_modules.review import review_workflow
from storm_modules.review_counterfactual import quiet_override
from storm_modules.review_status import review_status
from storm_modules.review_turn import scope, verdicts_at_head

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import read, write
from firestorm.bundles.runtime import record

HEAD, NEW, OLD = (digit * 40 for digit in "abc")
CRITIC = "claude-reviewer"
POLICY = {"reviewer_login": CRITIC, "exclude_labels": ["stale: needs rework"], "max_age_seconds": 48 * 3600}
PR = {"number": 1209, "author": "claude", "head_sha": HEAD, "head_age_seconds": 300, "activity_seconds": 300}
APPROVED = "APPROVED"
CHANGES = "REQUEST_CHANGES"


def verdict(state, user=CRITIC, head=HEAD, index=0, dismissed=False):
    return {"state": state, "user": user, "commit_id": head, "index": index, "dismissed": dismissed}


@pytest.fixture
def open_chart(tmp_path):
    pin = write(scope.bundle, tmp_path / "pins")

    def reopen():
        bundle = read(pin)
        assert bundle.manifest_id == scope.bundle.manifest_id
        return applied_chart(
            bundle,
            {
                "kind": "machine_ref",
                "label": scope.label,
                "name": "review_turn",
            },
        )

    return reopen


def turns(chart, observations, policy=POLICY):
    # These are chart outputs, not effects already executed or observations fed back in.
    for pull in observations:
        result = chart.decide(PR | pull, policy)
        yield [(result["turn"], result["reason"], result["dispatch"], result.get("sha"))]


def turn(role, reason, *, offer=False, sha=None):
    return [(role, reason, offer, sha)]


OFFER = turn("reviewer", "ready for review", offer=True)
WAIT = turn("settling", "head changed recently")
WIP = turn("author", "WIP")


def projection(reviews, technical, ci, *, reviewable=True):
    actual = review_status(
        reviews, "claude", CRITIC, technical, "Technical review at current head", ci, None, reviewable
    )
    return [tuple(actual[field] for field in ("review", "ready", "reason", "index"))]


def assert_projection(reviews, technical, ci, expected, *, reviewable=True):
    assert_effects([projection(reviews, technical, ci, reviewable=reviewable)], [expected])


def test_quiet_boundary_and_immediate_counterfactual(open_chart, storm_flow):
    # Measured ages at t0 (183s), t0+116, and t0+117. Only the clock advances.
    observations = [{"head_age_seconds": 183 + elapsed, "activity_seconds": 0} for elapsed in (0, 116, 117)]
    chart = open_chart()
    assert_effects(turns(chart, observations), [WAIT, WAIT, OFFER])
    assert chart.trace(chart.decide(PR | observations[0], POLICY)).path == ("scope", "wait_hold", "wait_quiet")
    assert chart.trace(chart.decide(PR | observations[2], POLICY)).path == (
        "scope",
        "wait_hold",
        "wait_quiet",
        "review",
    )
    for offset in (1, 2):
        prefix = json.loads(json.dumps(observations[:offset]))
        assert_effects(turns(open_chart(), [*prefix, *observations[offset:]]), [WAIT, WAIT, OFFER])

    # Same t0 facts and chart, different policy argument; stop at the first changed turn.
    assert_effects(turns(open_chart(), observations[:1], POLICY | quiet_override), [OFFER])

    # From that changed turn, branch the simulated world: start a fresh review at t0.
    patch = {"from_sha": OLD, "to_sha": HEAD, "files": [{"path": "docs/a.md"}]}
    actor = {"kind": "actor_bundle", "name": "docs"}
    attrs = {"workflow_options": record(reviewers=[record(name="docs", actor=actor)])}
    log = [
        {"kind": "clock", "now": 1000},
        {"kind": "facts", "event": {"change": {"patch": patch}}},
        {"kind": "clock", "now": 1001},
        {"kind": "reply", "key": "docs", "result": {"state": "failed"}},
        {"kind": "clock", "now": 1002},
    ]
    assert_effects(
        replay(storm_flow(review_workflow), log, attrs=attrs),
        [
            [],
            [
                {
                    "kind": "actor",
                    "key": "docs",
                    "request": {
                        "actor": actor,
                        "deadline": 7200,
                        "retry": {"attempts": 2, "initial": 60, "cap": 300},
                        "inputs": {"patch": patch, "novelty": patch | {"full": True}, "instructions": ""},
                    },
                }
            ],
            [],
            [
                {
                    "kind": "publication",
                    "publish": False,
                    "max_body_chars": 59000,
                    "result": {
                        "schema_version": 1,
                        "verdict": "no_verdict",
                        "summary": "0 blocking, 0 advisory findings",
                        "body": (
                            "0 blocking, 0 advisory findings.\nRequired reports missing: docs.\n\n"
                            "Reviewer coverage:\n- docs: failed"
                        ),
                        "findings": [],
                        "checks": [],
                        "missing": ["docs"],
                        "coverage": [{"reviewer": "docs", "state": "failed", "limitations": []}],
                    },
                }
            ],
            [],
        ],
    )


@pytest.mark.parametrize("approver", ["joe", "arrdem"], ids=["external-bot", "human-owner"])
def test_external_approval_does_not_substitute_for_the_critics_current_verdict(open_chart, approver):
    approval = verdict(APPROVED, approver)
    complaint = verdict(CHANGES, index=1)
    late_approval = verdict(APPROVED, approver, index=2)
    history = [[approval], [approval, complaint], [approval, complaint, late_approval]]
    assert_effects(
        turns(open_chart(), [{"reviews": reviews} for reviews in history]),
        [OFFER, *([turn("author", "changes requested at head", sha=HEAD)] * 2)],
    )
    # Before the complaint, green CI and an external approval cannot make the
    # technical review green. The next turn uses the native verdict even if
    # the published projection has not caught up yet (the #1084 incident).
    assert_projection(
        [approval], "pending", "success", [("pending", "pending", "Technical review at current head", None)]
    )
    assert_projection(
        history[-1],
        "failure",
        "success",
        [("failure", "failure", "Technical review at current head", None)],
    )


def test_05_comment_dismissal_and_stale_critic_request_are_distinct(open_chart):
    old_critic = verdict(CHANGES, head=OLD)
    old_owner = verdict(CHANGES, "arrdem", OLD, index=1)
    approval = verdict(APPROVED, index=2)
    comment = verdict("COMMENT", "arrdem", index=3)
    histories = [
        [old_critic],
        [old_critic, approval],
        [old_critic, old_owner, approval, comment],
        [old_critic, old_owner | {"dismissed": True}, approval, comment],
        [verdict("COMMENT"), verdict(APPROVED, dismissed=True)],
    ]
    assert_effects(
        turns(open_chart(), [{"reviews": reviews} for reviews in histories]),
        [
            turn("reviewer", "ready for review", offer=True, sha=OLD),
            turn("director", "approved at head", sha=HEAD),
            turn("author", "Changes requested by @arrdem", sha=HEAD),
            turn("director", "approved at head", sha=HEAD),
            OFFER,
        ],
    )


def test_10_head_moves_while_review_is_in_flight(open_chart):
    running = {"state": "running", "attempt": 1}
    history = [
        {},
        {"cases": [running]},
        {"head_sha": NEW, "head_age_seconds": 0, "activity_seconds": 0},
        {"head_sha": NEW, "head_age_seconds": 299, "activity_seconds": 0, "reviews": [verdict(APPROVED)]},
        {"head_sha": NEW, "reviews": [verdict(APPROVED)]},
    ]
    assert_effects(
        turns(open_chart(), history),
        [
            OFFER,
            turn("reviewer", "review in flight"),
            WAIT,
            turn("settling", "head changed recently", sha=HEAD),
            turn("reviewer", "ready for review", offer=True, sha=HEAD),
        ],
    )
    assert CRITIC not in verdicts_at_head([verdict(APPROVED)], NEW, [])


def test_20_draft_wip_mid_review_and_after_approval(open_chart):
    approval = verdict(APPROVED)
    running = {"state": "running", "attempt": 1}
    assert_effects(
        turns(
            open_chart(),
            [
                {"draft": True},
                {},
                {"cases": [running]},
                {"draft": True, "cases": [running]},
                {"reviews": [approval]},
                {"title": "wip: pause", "reviews": [approval]},
            ],
        ),
        [WIP, OFFER, turn("reviewer", "review in flight"), WIP, turn("director", "approved at head", sha=HEAD), WIP],
    )
    assert_projection(
        [approval],
        "success",
        "success",
        [
            ("success", "pending", "Pull request must be open and non-draft", None),
        ],
        reviewable=False,
    )
