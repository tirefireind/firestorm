"""Delivery histories at the pinned policy boundary, with explicit host receipts."""

import pytest
from firestorm.testing.scenario_log import assert_effects
from storm_modules.catch_up import assess as topic_catch_up
from storm_modules.delivery_counterfactual import invalid_readiness, mend_first
from storm_modules.review_continuation import review_continuation
from storm_modules.supervision import restack_intake

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.follow import SupervisorFollow
from firestorm.bundles.manifest import read, write
from firestorm.watch.review_continuation import ContinuationPolicy, StatusPolicy

CRITIC = "claude-reviewer"
REPO = "arrdem/source"
WORKING = "arrdem/sv-andromalius-97a5-review-logic"
OLD, NEW, OLD_BASE, CONFLICT_BASE = (digit * 40 for digit in "abcd")
GREEN = ["success", "Technical review, acceptance (if present), and repository CI passed"]
BASE_CONFLICT = ["pending", "Pull request conflicts with its base"]


def ref(fn, *, machine=None):
    return {"kind": "machine_ref" if machine else "function", "label": fn.label, "name": machine or fn.name}


@pytest.fixture
def pin(tmp_path):
    # The trampoline and function bindings reopen saved layers, not the checkout.
    return lambda entry: read(write(entry.bundle, tmp_path / "pins"))


@pytest.fixture
def continuation(pin):
    return ContinuationPolicy(pin(review_continuation), ref(review_continuation))


@pytest.fixture
def supervisor(pin):
    def bind(entry=restack_intake, *, export="follow", legacy_pin=False):
        bundle = pin(entry)
        decisions = {} if legacy_pin else {"follow": {"kind": "graph_ref", "label": entry.label, "name": export}}
        policy = SupervisorFollow(bundle, {"decisions": decisions}, None, bundle.manifest_id)
        return lambda stage, **facts: policy.decide({"stage": stage, **facts})[0].outcome()

    return bind


def review(head, *, user=CRITIC, state="APPROVED", index=0):
    return {"user": user, "state": state, "commit_id": head, "dismissed": False, "index": index}


def integration_route(continuation, gate, *, approval=True, ci="success", integration=True, protected=False):
    route = continuation.decide(
        "route", {"ready": gate[0], "origin": "sweep", "integration": integration, "protected": protected}
    )
    effects = [route] if route != "wait" else []
    if route == "integration":
        action = continuation.decide(
            "integration", {"exact": True, "admitted": True, "approval": approval, "ready": gate[0], "ci": ci}
        )
        if action == "merge":
            effects.append(action)
    return effects


def observation(follow, *, merged=False, open=False):
    return follow("observe", selected=True, legacy_refresh=False, merged=merged, open=open, automatic=True, mend=True)[
        "effects"
    ]


def notice(follow, state, head, *, previous=None, landed_here=False):
    return follow(
        "notice",
        state=state,
        landed_here=landed_here,
        previous=previous,
        head=head,
        mergeable=True,
        verdicts=[],
        ci="",
        managed=False,
        follow_orphan=False,
        orphan_restack=False,
    )


def test_1182_continuation_veto_until_owner_approval_and_confirmed_receipt(continuation, supervisor):
    # Unlike the supervisor's working-branch squash, this is the review
    # continuation. Green CI alone does not clear a human veto on an older head.
    initial = [review(OLD)]
    vetoed = [*initial, review(OLD, user="arrdem", state="REQUEST_CHANGES", index=1)]
    commented = [*vetoed, review(OLD, user="arrdem", state="COMMENT", index=2)]
    refreshed = [*commented, review(NEW, index=3)]
    cleared = [*refreshed, review(NEW, user="arrdem", index=4)]
    history = [
        (initial, "success", False),
        (vetoed, "success", True),
        (commented, "success", True),
        (commented, "pending", False),  # head changed; new technical review has not completed
        (refreshed, "success", True),
        (cleared, "success", True),
    ]
    effects = []
    for reviews, technical, acknowledged in history:
        projection = continuation.status.decide(
            {"inputs": [reviews, "claude", CRITIC, technical, "Technical review", "success", None, True]}
        )
        gate = continuation.decide(
            "ready",
            {"projection": projection, "mergeable": True, "review_ack": acknowledged, "acceptance_ack": True},
        )
        effects.append([gate, *integration_route(continuation, gate)])
    veto = [["failure", "Changes requested by @arrdem"]]
    assert_effects(
        effects,
        [
            [["pending", "Technical review status not published"]],
            veto,
            veto,
            veto,
            veto,
            [GREEN, "integration", "merge"],
        ],
    )

    # An intent to merge cannot reconcile. Supply separate executor receipts.
    receipts = [
        {"outcome": outcome, "route": "integration", "origin": "sweep"} for outcome in ("unconfirmed", "merged")
    ]
    assert_effects([[continuation.decide("receipt", row)] for row in receipts], [["wait"], ["reconcile"]])
    follow = supervisor()
    merged = notice(follow, "merged", NEW, landed_here=True)
    repeated = notice(follow, "merged", NEW, landed_here=True, previous=merged["result"]["signature"])
    assert_effects([merged["effects"], repeated["effects"]], [["close_tasks", "record_signature", "notify"], []])


def test_1186_override_with_incompatible_evidence_is_refused(pin, continuation):
    policy = StatusPolicy(pin(invalid_readiness), ref(invalid_readiness))
    inputs = [[review(OLD)], "claude", CRITIC, "success", "Technical review", "success", None, True]
    assert continuation.status.decide({"inputs": inputs})["ready"] == "success"
    with pytest.raises(ValueError, match="invalid review status evidence"):
        policy.decide({"inputs": inputs})
    inputs[0].append(review(OLD, user="arrdem", state="REQUEST_CHANGES", index=1))
    assert_effects(
        [[policy.decide({"inputs": inputs})]],
        [
            [
                {
                    "review": "failure",
                    "description": "Changes requested by @arrdem",
                    "ready": "failure",
                    "reason": "Changes requested by @arrdem",
                    "index": 1,
                    "mandatory": True,
                }
            ]
        ],
    )


def test_07_base_only_trunk_advance_revokes_ready(continuation):
    # Status acknowledgments and the head are unchanged; only live evidence
    # for the new trunk tip changes. No integration fallback on a protected ref.
    def row(base, mergeable):
        result = continuation.decide(
            "ready",
            {
                "pr": 1206,
                "head_sha": OLD,
                "base_ref": "trunk",
                "base_sha": base,
                "mergeable": mergeable,
                "projection": {"ready": GREEN[0], "reason": GREEN[1]},
                "review_ack": True,
                "acceptance_ack": True,
            },
        )
        return [result, *integration_route(continuation, result, protected=True)]

    assert_effects(
        [row(OLD_BASE, True), row(CONFLICT_BASE, False)], [[GREEN, "protected"], [BASE_CONFLICT, "protected"]]
    )


@pytest.fixture
def catch_up(pin):
    chart = applied_chart(pin(topic_catch_up), ref(topic_catch_up, machine="catch_up_v2"))
    job = "sv-andromalius-97a5"
    topic = f"arrdem/{job}-49-topic"
    facts = {
        "pr": 1207,
        "job": job,
        "catch_up_jobs": [job],
        "automatic": True,
        "minions": ["mend", "rebase"],
        "repo": REPO,
        "login": "claude",
        "author": "claude",
        "trusted_ref": "trunk",
        "branch_prefix": f"arrdem/{job}-",
        "head_ref": topic,
        "head_repo": REPO,
        "base_repo": REPO,
        "base_ref": "trunk",
        "state": "open",
        "mergeable": True,
        "head_sha": OLD,
        "base_sha": CONFLICT_BASE,
        "merge_base": OLD_BASE,
        "tasks": [{"pr": 1207, "span": 49, "base": "trunk", "state": "open"}],
        "branch_task_span": 49,
        "owner": {"job": job, "state": "open", "head": topic, "base": "trunk"},
        "reviews": [review(OLD)],
        "checks": [{"context": "Repository CI", "status": "failure"}],
    }
    return lambda **delta: chart.decide(facts | delta)


def test_09_rewritten_base_restarts_restack_once(supervisor):
    follow = supervisor()
    facts = {
        "pr": 1212,
        "head_sha": OLD,
        "base_sha": OLD_BASE,
        "eligible": True,
        "enabled": True,
        "automatic": True,
        "requested": False,
        "lane": "managed",
        "conflict": False,
        "rewritten": False,
        "tracked": None,
    }
    new_base = facts | {"base_sha": CONFLICT_BASE, "rewritten": True}
    fetched = {"requested": False, "contains_base": False, "rewritten": True, "clean": True}
    assert_effects(
        [
            follow("intake", **facts)["effects"],
            follow("intake", **new_base)["effects"],
            follow("fetched", **fetched)["effects"],
            follow("prepared", lane="managed", conflicts=[], resolver_available=True)["effects"],
            # The executor's published/contained observation is at the new pair.
            follow("intake", **(new_base | {"tracked": "published"}))["effects"],
            follow("fetched", **(fetched | {"contains_base": True}))["effects"],
        ],
        [[], ["offer_restack"], ["prepare"], ["publish"], [], ["current"]],
    )


def test_11_external_parent_merge_and_plain_close_are_distinct(supervisor):
    follow = supervisor()
    merged = notice(follow, "merged", OLD)
    closed = notice(follow, "closed", NEW)
    # Terminal observation requests cleanup independently of the deduplicated notice.
    assert_effects(
        [
            observation(follow, open=True),
            observation(follow, merged=True),
            merged["effects"],
            notice(follow, "merged", OLD, previous=merged["result"]["signature"])["effects"],
            observation(follow),
            closed["effects"],
            notice(follow, "closed", NEW, previous=closed["result"]["signature"])["effects"],
        ],
        [
            ["link", "release_hold"],
            ["record_merge", "retarget", "link", "close_tasks"],
            ["close_tasks", "record_signature", "notify"],
            [],
            ["close_tasks"],
            ["record_signature", "notify"],
            [],
        ],
    )

    # Older pins do not request cleanup at the observation boundary.
    legacy = supervisor(legacy_pin=True)
    assert_effects(
        [observation(legacy, merged=True), observation(legacy)],
        [["record_merge", "retarget", "link"], []],
    )


def test_12_conflict_plus_change_request_orders_follow_up(supervisor):
    facts = {"admitted": True, "requested": False, "needs": ["rebase", "changes_requested"]}
    default, combined = supervisor(), supervisor(mend_first, export="combined_follow")
    assert_effects(
        [default("follow_up", **facts)["effects"], combined("follow_up", **facts)["effects"]], [["restack"], ["mend"]]
    )
    # The current attempt stays in the rebase lane; after a successful publish
    # with the conflict cleared, the remaining review finding goes to mend.
    assert_effects(
        [
            default("follow_up", admitted=False, requested=False, needs=["rebase"])["effects"],
            default("follow_up", admitted=False, requested=False, needs=["changes_requested"])["effects"],
        ],
        [[], ["mend"]],
    )


def test_22_midflight_human_hold_defers_publication(catch_up, supervisor):
    follow = supervisor()
    hold = {"enabled": True, "labelled": True, "owned_pull": False, "working": False, "rebasing": False}
    assert_effects(
        [
            [catch_up(phase="settled")["action"]],
            [catch_up(phase="publication", labels=["hold"])["action"]],
            follow("hold", **hold)["effects"],
            [catch_up(phase="publication")["action"]],
        ],
        [["rebase"], ["follow"], [], ["publish"]],
    )


def test_24_trunk_working_and_unmanaged_targets_choose_different_lanes(catch_up, continuation, supervisor):
    follow = supervisor()
    landing = {
        "mode": "auto",
        "open": True,
        "mergeable": True,
        "held": False,
        "restacking": False,
        "approved": True,
        "ci": "success",
        "legacy": False,
        "automatic": False,
        "mend": True,
    }

    def row(base, *, owned, known, protected):
        selected = follow("scope", owned_base=owned, owned_head=False, task_branch=False, assigned=False, known=known)
        opts = {"base_ref": base}
        return [
            selected["result"],
            catch_up(**opts)["action"],
            *follow("landing", **(landing | {"owned_base": owned}))["effects"],
            *integration_route(continuation, GREEN, integration=False, protected=protected),
        ]

    assert_effects(
        [
            row("trunk", owned=False, known=True, protected=True),
            row(WORKING, owned=True, known=True, protected=False),
            row("arrdem/unmanaged", owned=False, known=False, protected=False),
        ],
        [[True, "observe", "protected"], [True, "follow", "land"], [False, "follow"]],
    )
    assert_effects([follow("landing", **(landing | {"owned_base": True, "mode": "director"}))["effects"]], [[]])
