"""Review observation histories driven by shipped Starlark, with no forge or actors."""

import json
from types import SimpleNamespace

import pytest
from firestorm.testing.scenario_log import assert_effects, replay
from storm_modules.review_counterfactual import quiet_override
from storm_modules.review_status import review_status
from storm_modules.review_turn import scope, verdicts_at_head

from firestorm.bundles.binding import applied_chart
from firestorm.bundles.manifest import build_stormfile, digest, read, write
from firestorm.plugins.agent import actor_bundle, model_ref
from firestorm.watch.review_workflow import ReviewWorkflow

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
                "kind": "graph_ref",
                "label": scope.label,
                "name": "review_turn",
            },
        )

    return reopen


DOCS_PROMPT = "Review documentation."


@pytest.fixture
def open_panel_plan(tmp_path):
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text("""
load("@firestorm//defs:review_panel.star", "review_lens", "review_panel")

repo = storm.repo(name = "widget", forge = "https://forge.example", repo = "example/widget",
                  clone = "ssh://git@forge.example/example/widget.git")
identity = storm.identity(login = "claude-reviewer", token = storm.env_secret("REVIEWER_TOKEN"))
docs = storm.actor(name = "docs", role = "critic", model = storm.model("openai/gpt-6.2-sol"),
                   template = storm.prompt("docs.md.j2"))
panel = review_panel(name = "docs-review", repo = repo, identity = identity, lenses = [
    review_lens("docs", "Check the prose.", docs, paths = ["docs/**"]),
    review_lens("links", "Check the links.", docs, paths = ["docs/**"]),
])
storm.apply([storm.flowset(name = "reviews", flows = [panel])])
""")
    prompt = tmp_path / "docs.md.j2"
    prompt.write_text(DOCS_PROMPT)
    bundle = build_stormfile(stormfile)
    write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
    stormfile.unlink()
    prompt.unlink()

    def reopen():
        review = SimpleNamespace(
            service=SimpleNamespace(instance_root=tmp_path), config=SimpleNamespace(id="docs-review")
        )
        binding = ReviewWorkflow(review)._load(bundle.manifest_id)
        assert binding.implementation == {
            "kind": "graph_ref",
            "label": "@firestorm//defs:review_panel.star",
            "name": "panel_workflow",
        }

        def evaluate(event, _attrs, replies, *, resources=None):
            return binding.plan(event, replies)

        return evaluate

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


def test_quiet_boundary_and_immediate_counterfactual(open_chart, open_panel_plan):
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
    actor = actor_bundle(
        "docs",
        "critic",
        model_ref("openai/gpt-6.2-sol"),
        {"kind": "prompt", "path": "docs.md.j2", "digest": digest(DOCS_PROMPT)},
    )
    log = [
        {"kind": "clock", "now": 1000},
        {"kind": "facts", "event": {"change": {"patch": patch}}},
        {"kind": "clock", "now": 1001},
        {"kind": "reply", "key": "docs", "result": {"state": "failed"}},
        {"kind": "clock", "now": 1002},
        {"kind": "reply", "key": "links", "result": {"state": "failed"}},
        {"kind": "clock", "now": 1003},
    ]
    summary = "0 blocking, 0 advisory, 0 unverified; 2 required lens reports missing"
    expected = [
        [],
        [
            {
                "kind": "actor",
                "key": key,
                "request": {
                    "actor": actor,
                    "deadline": 7200,
                    "retry": {"attempts": 2, "initial": 60, "cap": 300},
                    "inputs": {
                        "patch": patch,
                        "novelty": patch | {"full": True},
                        "instructions": instructions,
                    },
                },
            }
            for key, instructions in [("docs", "Check the prose."), ("links", "Check the links.")]
        ],
        [],
        [],
        [],
        [
            {
                "kind": "publication",
                "publish": False,
                "max_body_chars": 59000,
                "result": {
                    "verdict": "no_verdict",
                    "summary": summary,
                    "body": (
                        f"{summary}.\n\n"
                        "**Required lens reports missing:** `docs`, `links`. This review does not have complete coverage.\n"
                        "No verdict was posted. The watch can retry this head once coverage is restored.\n\n"
                        "Lens coverage: `docs` (failed), `links` (failed)"
                    ),
                    "findings": [],
                    "missing": ["docs", "links"],
                },
            },
        ],
        [],
    ]
    assert_effects(replay(open_panel_plan(), log, attrs={}), expected)

    # Restart after the offers, after a partial reply, and after terminal settlement.
    # Only input rows survive; no saved plan or effect is fed back into the evaluator.
    for cut in (2, 4, 6):
        prefix = json.loads(json.dumps(log[:cut]))
        assert_effects(replay(open_panel_plan(), [*prefix, *log[cut:]], attrs={}), expected)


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
