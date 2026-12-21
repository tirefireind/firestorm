"""Pinned policy, deterministic coverage, and the authenticated review intake seam."""

from __future__ import annotations

import asyncio
import sqlite3
import subprocess
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse

from firestorm.app import Runtime
from firestorm.bundles.manifest import BundleError, build_stormfile, bundle_loader, read, write
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store
from firestorm.watch.cases import WatchStore
from firestorm.watch.review_refinement import coverage_facts, refinement_pin
from firestorm.watch.web import watch_routes

DRAFT = "- **P1** `app.py:1` First blocking issue"
FINAL = DRAFT + "\n- **P1** `peer.py:1` Second blocking issue"
JOB = "review"
NOW = datetime(2026, 12, 17, tzinfo=UTC)
STORMFILE = """
load("@firestorm//defs:minions.star", "review_minion")
repo = git_repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
identity = forge_identity(login = "reviewer", token = env_secret("REVIEWER_TOKEN"))
critic = actor_bundle(name = "critic", role = "critic", model = ModelRef("openai/gpt-6.1-sol"),
                      template = PromptRef("prompts/critic.md.j2"))
one = review_minion(name = "review", repo = repo, critic = critic, identity = identity)
off = review_minion(name = "off", repo = repo, critic = critic, identity = identity, refinement_max_passes = 0)
two = review_minion(name = "two", repo = repo, critic = critic, identity = identity, refinement_max_passes = 2)
custom = review_minion(name = "custom", repo = repo, critic = critic, identity = identity,
                      decisions = {"on_review_draft": storm.graph_ref(":threshold.star", "custom")})
broken = review_minion(name = "broken", repo = repo, critic = critic, identity = identity,
                      decisions = {"on_review_draft": storm.graph_ref(":threshold.star", "broken")})
apply([flowset(name = "reviews", flows = [one, off, two, custom, broken])])
"""


@pytest.fixture(scope="module")
def pinned(tmp_path_factory):
    root = tmp_path_factory.mktemp("review-policy")
    (root / "threshold.star").write_text("""
load("@firestorm//defs:review_refinement.star", "refine")

def _custom(facts, max_passes):
    return refine(facts, max_passes, approval_lines = 50)

def _broken(facts, max_passes):
    fail("broken policy")

_args = [storm.provider("dict"), storm.provider("int")]
_result = storm.provider("dict", nullable = True)
custom = storm.rule(name = "custom", arguments = _args, graph = {"run": storm.node(_custom, _result)})
broken = storm.rule(name = "broken", arguments = _args, graph = {"run": storm.node(_broken, _result)})
""")
    stormfile = root / "Stormfile"
    stormfile.write_text(STORMFILE)
    bundle = read(write(build_stormfile(stormfile), root / "bundle"))
    # The loaded interaction must not consult the live Stormfile or its module.
    (root / "threshold.star").unlink()
    targets = {target["name"]: target for target in bundle.manifest["flowsets"][0]["flows"]}
    return bundle, targets


@pytest.mark.parametrize(
    ("target", "verdict", "lines", "file_count", "read", "cited", "passes", "mode"),
    [
        ("review", "request_changes", 20, 2, [], ["1.py"], 0, "uncovered_components"),
        ("off", "request_changes", 20, 2, [], ["1.py"], 0, None),
        ("review", "request_changes", 20, 2, [], ["1.py"], 1, None),
        ("two", "request_changes", 20, 2, [], ["1.py"], 1, "uncovered_components"),
        ("two", "request_changes", 20, 2, [], ["1.py"], 2, None),
        ("review", "request_changes", 41, 1, [], ["1.py"], 0, "unexamined_paths"),
        ("review", "request_changes", 40, 1, [], [], 0, None),
        ("review", "request_changes", 1, 2, ["1.py", "2.py"], ["1.py", "2.py"], 0, "unexamined_paths"),
        ("review", "approve", 119, 1, [], [], 0, None),
        ("review", "approve", 120, 1, ["1.py"], [], 0, "unread_coverage"),
        ("review", "approve", 60, 1, [], [], 0, None),
        ("custom", "approve", 60, 1, [], [], 0, "unread_coverage"),
        ("review", "approve", 10, 2, [], [], 0, "unread_coverage"),
        ("review", "approve", 10, 2, ["1.py"], [], 0, None),
        ("two", "approve", 120, 2, [], [], 1, None),
        ("review", "no_verdict", 200, 10, [], [], 0, None),
        ("review", "request_changes", 4, 12, [], [], 0, "uncovered_components"),
        ("two", "request_changes", 4, 12, [f"{i}.py" for i in range(1, 9)], [], 1, "uncovered_components"),
    ],
)
def test_pinned_policy(pinned, target, verdict, lines, file_count, read, cited, passes, mode):
    bundle, targets = pinned
    settings = targets[target]
    files = [
        {"path": f"{i}.py", "additions": lines, "deletions": 0, "is_test": False} for i in range(1, file_count + 1)
    ]
    facts = {
        "changed_files": [*files, {"path": "test_app.py", "additions": 1000, "deletions": 100, "is_test": True}],
        "read_files": read,
        "cited_files": cited,
        "draft_verdict": verdict,
        "draft_blocking_count": len(cited),
        "prior_passes": passes,
    }
    graph = RuleGraph(settings["decisions"]["on_review_draft"], bundle_loader(bundle))
    decision, path = graph.evaluate([facts, settings["attr"]["refinement_max_passes"]], [])
    assert path == ["run"]
    assert not graph.analysis.effects
    expected_files = (
        []
        if mode == "unexamined_paths"
        else [f"{i}.py" for i in range(1, file_count + 1) if f"{i}.py" not in (read if verdict == "approve" else cited)]
    )
    if verdict == "request_changes" and passes:
        expected_files.sort(key=lambda path: path in read)
    expected_files = expected_files[:8]
    assert decision == (None if mode is None else {"mode": mode, "files": expected_files})


@pytest.mark.parametrize("limit", [-1, 3])
def test_out_of_range_pass_limit_is_rejected(tmp_path, limit):
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(STORMFILE.replace("refinement_max_passes = 0", f"refinement_max_passes = {limit}"))
    with pytest.raises(BundleError, match="refinement_max_passes"):
        build_stormfile(stormfile)


def git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        ["git", "-c", "user.name=Test", "-c", "user.email=test@example.com", *args], cwd=repo, text=True
    ).strip()


@pytest.fixture
def patch(tmp_path):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    git(checkout, "init", "-q")
    (checkout / "app.py").write_text("old = 1\n")
    (checkout / "old name.py").write_text("unchanged = 1\n")
    git(checkout, "add", ".")
    git(checkout, "commit", "-qm", "base")
    base = git(checkout, "rev-parse", "HEAD")
    (checkout / "app.py").write_text("new = 1\nnext_value = 2\n")
    (checkout / "peer.py").write_text("peer = 1\n")
    (checkout / "tests").mkdir()
    (checkout / "tests" / "helpers.py").write_text("setup = 1\n" * 200)
    git(checkout, "mv", "old name.py", "new\tname.py")
    git(checkout, "add", ".")
    git(checkout, "commit", "-qm", "head")
    head = git(checkout, "rev-parse", "HEAD")
    # The checkout's mutable worktree does not determine the diff counts.
    (checkout / "app.py").write_text("not the pinned patch\n" * 1000)
    return checkout, base, head


def test_coverage_from_pinned_git_objects_and_review_protocol(patch):
    checkout, base, head = patch
    facts = coverage_facts(
        checkout,
        base,
        head,
        [str(checkout / "peer.py"), "@./app.py", "./app.py", "../other.py", "/x.py", None],
        "request_changes",
        FINAL + "\n- **P2** `noise.py:3` Advisory\n```md\n- **P1** `fake.py:1`\n```",
        1,
        git_dir=checkout,
    )
    assert facts == {
        "changed_files": [
            {"path": "app.py", "additions": 2, "deletions": 1, "is_test": False},
            {"path": "new\tname.py", "additions": 0, "deletions": 0, "is_test": False},
            {"path": "peer.py", "additions": 1, "deletions": 0, "is_test": False},
            {"path": "tests/helpers.py", "additions": 200, "deletions": 0, "is_test": True},
        ],
        "read_files": ["app.py", "peer.py"],
        "cited_files": ["app.py", "peer.py"],
        "draft_verdict": "request_changes",
        "draft_blocking_count": 2,
        "prior_passes": 1,
    }


@pytest.fixture
def bridge(tmp_path, pinned, patch):
    bundle, targets = pinned
    checkout, base, head = patch
    write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
    driver_path = tmp_path / "dispatch.sqlite3"
    store = Store(tmp_path / "state.sqlite3")
    with closing(store.db), closing(sqlite3.connect(driver_path)) as dispatch_db:
        yield _bridge(store, driver_path, WatchStore(dispatch_db), bundle, targets, checkout, base, head)


def _bridge(store, driver_path, dispatch, bundle, targets, checkout, base, head):
    store.register_bundle_job(JOB, "Review", "forgejo:o/r", project="o/r", forge="https://forge")
    emitted = []

    def activate(activation_id="critic", target="review", *, old=False, merge_base=base, future=None):
        store.register_activation(
            activation_id=activation_id, job_id=JOB, role="critic", task_ref=f"pr:7@{head}", tasking="Review #7"
        )
        settings = {"attr": {}} if old else targets[target]
        dispatch.start_case(
            activation_id=activation_id,
            watch_id=JOB,
            pr=7,
            head_sha=head,
            base_ref="trunk",
            base_sha=base,
            patch_base_sha=merge_base,
            attempt=dispatch.next_attempt(JOB, 7, head),
            slot=0,
            now=NOW,
            graph_revision=0,
            actor_profile_revision=0,
            actor={"manifest_id": bundle.manifest_id, **refinement_pin(settings, checkout, checkout)},
            prompt="Review",
            future=future,
        )

    def agent_session(request, activation_id, operation):
        assert operation == "review_result"
        if request.headers.get("authorization") != f"Bearer {activation_id}":
            return None, JSONResponse({"error": "wrong token"}, status_code=401)
        return store.session(activation_id), None

    async def emit(activation_id, kind, **payload):
        emitted.append(kind)
        store.append(activation_id, JOB, kind, payload)

    runtime = Runtime.__new__(Runtime)
    runtime.store, runtime.driver_path, runtime.emit = store, driver_path, emit
    runtime.runner_root = driver_path.parent / "activations"
    runtime.journal_stamps = {}
    app = Starlette(routes=watch_routes(lambda: runtime, agent_session, None))

    def submit(command, verdict="request_changes", body=DRAFT, activation_id="critic", **overrides):
        async def request():
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://console") as client:
                return await client.post(
                    "/api/agent/pr-review",
                    headers={"Authorization": f"Bearer {activation_id}"},
                    json={
                        "idempotency_key": command,
                        "activation_id": activation_id,
                        "pr": 7,
                        "head_sha": head,
                        "verdict": verdict,
                        "body": body,
                        "summary": "Checked the patch.",
                        "checks": [],
                        **overrides,
                    },
                )

        response = asyncio.run(request())
        return response.status_code, response.json()

    return SimpleNamespace(store=store, submit=submit, activate=activate, emitted=emitted, runtime=runtime)


def test_warm_draft_and_final_are_distinct_and_command_retries_are_idempotent(bridge):
    bridge.activate()
    status, draft = bridge.submit("draft")
    assert status == 200
    assert draft["status"] == "refinement_requested" and not draft["duplicate"]
    requested = draft["refinement"]
    assert (requested["pass_index"], requested["mode"], requested["files"]) == (
        0,
        "uncovered_components",
        ["new\tname.py", "peer.py"],
    )
    for text in ("peer.py", "same P0/P1", "Do not promote P2/P3", "unchanged", "firestorm_submit_review"):
        assert text in requested["instruction"]
    assert bridge.store.pr_review_for_activation("critic") is None
    assert bridge.emitted == []
    assert bridge.submit("draft") == (200, {**draft, "duplicate": True})
    assert bridge.submit("draft", body=FINAL)[0] == 409
    assert bridge.submit("final", body=FINAL, head_sha="a" * 40)[0] == 409
    status, final = bridge.submit("final", body=FINAL)
    assert status == 200 and final["verdict"] == "request_changes" and not final["duplicate"]
    assert bridge.submit("final", body=FINAL) == (200, {**final, "duplicate": True})
    assert bridge.submit("draft") == (200, {**draft, "duplicate": True})
    assert bridge.submit("new", body=FINAL)[0] == 409
    assert bridge.store.pr_review_for_activation("critic")["body"] == FINAL
    [row] = bridge.store.wq.review_refinements_for_activation(activation_id="critic").fetchall()
    assert (row.draft_body, row.draft_blocking_count, row.final_blocking_count) == (DRAFT, 1, 2)
    assert (row.draft_verdict, row.final_verdict, row.verdict_changed) == ("request_changes", "request_changes", 0)
    assert row.created_at and row.completed_at
    events = bridge.store.events("critic")
    assert [event["type"] for event in events] == [
        "review_refinement_requested",
        "review_refinement_completed",
        "pr_review_recorded",
    ]
    assert (events[1]["pass_index"], events[1]["final_blocking_count"]) == (0, 2)
    assert bridge.emitted == ["pr_review_recorded"]


def test_two_passes_use_distinct_keys_and_complete_with_the_same_final(bridge):
    bridge.activate(target="two")
    for index, body in enumerate((DRAFT, FINAL)):
        status, result = bridge.submit(f"draft-{index}", body=body)
        assert status == 200 and result["refinement"]["pass_index"] == index
        assert bridge.store.pr_review_for_activation("critic") is None
    status, final = bridge.submit("final", verdict="approve", body="The draft claims did not reproduce.")
    assert status == 200 and final["verdict"] == "approve"
    rows = bridge.store.wq.review_refinements_for_activation(activation_id="critic").fetchall()
    assert [
        (row.pass_index, row.draft_blocking_count, row.final_blocking_count, row.verdict_changed) for row in rows
    ] == [
        (0, 1, 0, 1),
        (1, 2, 0, 1),
    ]


def test_only_this_activations_structured_read_events_count(bridge):
    bridge.activate()
    bridge.activate(activation_id="other")
    for session, kind, tool, path in [
        ("critic", "tool_execution_start", "read", "./app.py"),
        ("critic", "tool_execution_start", "bash", "peer.py"),
        ("critic", "tool_execution_end", "read", "new\tname.py"),
        ("other", "tool_execution_start", "read", "peer.py"),
    ]:
        bridge.store.append(session, JOB, kind, {"toolName": tool, "args": {"path": path}})
    status, result = bridge.submit("approve", verdict="approve", body="Looks good.")
    assert status == 200 and result["refinement"]["mode"] == "unread_coverage"
    assert result["refinement"]["files"] == ["new\tname.py", "peer.py"]


@pytest.mark.parametrize("journal_name", ["events.jsonl", "lifecycle.jsonl"])
def test_draft_replays_read_receipts_before_refining_an_active_turn(bridge, journal_name):
    bridge.activate()
    root = bridge.runtime.runner_root / "critic"
    host = RunnerHost(
        activation_id="critic",
        cwd=root,
        session_dir=root / "pi-session",
        journal_path=root / journal_name,
        control_socket=root / "control.sock",
        events_socket=root / "events.sock",
    )
    paths = ["./app.py", "new\tname.py", "peer.py"]
    for i, path in enumerate(paths):
        asyncio.run(
            host._on_pi_event(
                {
                    "type": "tool_execution_start",
                    "toolName": "read",
                    "toolCallId": str(i),
                    "args": {"path": path, "offset": 17},
                }
            )
        )
    assert bridge.store.session("critic")["runner_cursor"] == 0
    status, result = bridge.submit("approve", verdict="approve", body="Looks good.")
    assert status == 200 and result["verdict"] == "approve" and "refinement" not in result
    assert bridge.store.session("critic")["runner_cursor"] == len(paths)
    if journal_name == "lifecycle.jsonl":
        assert [event["read_path"] for event in host.journal.read_after(0)] == paths
        assert all("args" not in event for event in host.journal.read_after(0))


@pytest.mark.parametrize(
    "reason", ["old_bundle", "off", "invalid_coverage", "broken_policy", "structured", "no_verdict"]
)
def test_intake_accepts_normally_without_eligible_refinement(bridge, reason, caplog):
    bridge.activate(
        target={"off": "off", "broken_policy": "broken"}.get(reason, "review"),
        old=reason == "old_bundle",
        future=("run", "lens", "pinned") if reason == "structured" else None,
        **({"merge_base": "f" * 40} if reason == "invalid_coverage" else {}),
    )
    fields = {"report": {"schema_version": 1, "findings": []}} if reason == "structured" else {}
    status, verdict = bridge.submit(
        "one", verdict="no_verdict" if reason in {"structured", "no_verdict"} else "request_changes", **fields
    )
    assert status == 200 and "refinement" not in verdict
    assert bridge.store.pr_review_for_activation("critic") is not None
    assert bridge.emitted == ["pr_review_recorded"]
    assert ("accepting verdict normally" in caplog.text) == (reason in {"invalid_coverage", "broken_policy"})
