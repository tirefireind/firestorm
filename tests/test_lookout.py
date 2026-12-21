"""Another agent can ask Firestorm what it has been doing, and ask it to look again."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import add_job, review_graph, review_source, seed_graph_job
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as console_app
from firestorm import lookout as lookout_module
from firestorm.driver.scheduler import DispatchStore
from firestorm.lookout import Lookout
from firestorm.mcp import build_control_server
from firestorm.plugins.chit import Ticket
from firestorm.plugins.forgejo import ForgejoError, Review, parse_pull
from firestorm.store import Store
from firestorm.watch import commands

NOW = datetime(2026, 11, 22, 22, 40, tzinfo=timezone.utc)
OLD, HEAD = "8" * 40, "2" * 40
FIRST, SECOND = "cr6160-1212-8888888888-1", "cr6160-1212-2222222222-1"


def event(store: Store, session_id: str, sequence: int, kind: str, **fields) -> None:
    store.append_runner_event(session_id, {"activation_id": session_id, "sequence": sequence, "type": kind, **fields})


@pytest.fixture
def console(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("FIRESTORM_REVIEWER_TOKEN", raising=False)
    web = Store(tmp_path / "web.sqlite3")
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    review = review_source(
        forge="https://git.tirefireind.us",
        repo="contact-light/source",
        clone="ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    )
    seed_graph_job(web, "cl-review", "Contact Light review", "forgejo:contact-light/source", review_graph(review))
    add_job(web, "pr1089", "PR 1089", "tattle:pr1089", dispatch_managed=True)
    cases = dispatch.watches
    cases.ensure("cl-review")
    # 1212: changes requested this morning, reworked under a hold, now being reviewed again.
    for activation, head, started in ((FIRST, OLD, NOW - timedelta(hours=12)), (SECOND, HEAD, NOW)):
        cases.start_case(
            activation_id=activation,
            watch_id="cl-review",
            pr=1212,
            head_sha=head,
            base_ref="trunk",
            base_sha="f" * 40,
            attempt=1,
            slot=0,
            now=started,
            graph_revision=3 if head == HEAD else 1,
            actor_profile_revision=2 if head == HEAD else 1,
            actor={"provider": "openai", "model": "gpt-6.1-sol", "thinking": "high", "budget": {}},
            prompt="You are an independent reviewer.",
        )
        web.register_activation(
            activation_id=activation,
            job_id="cl-review",
            role="critic",
            task_ref=f"pr:1212@{head}",
            tasking="Review #1212: fix(sim): small rotations",
        )
    web.record_pr_review(
        command_id="call-1",
        activation_id=FIRST,
        pr=1212,
        head_sha=OLD,
        verdict="request_changes",
        body="Blocking: small aim errors oscillate.",
        summary="Request changes: oscillation.",
        checks=["bazel test //packages/sim/..."],
        ci_unrelated=["//packages/game:test_halden_ship"],
    )
    cases.finish_case(
        FIRST,
        "posted",
        now=NOW - timedelta(hours=12, minutes=-4),
        verdict="request_changes",
        review_id=3197,
        review_url="https://forge/pulls/1212#issuecomment-1",
        detail="Request changes: oscillation.",
    )
    web.set_session_status(FIRST, "archived")
    cases.replace_observations(
        "cl-review",
        [
            {"pr": 1204, "title": "WIP: wire: bounds", "head_sha": "4" * 40, "turn": "author", "reason": "WIP"},
            {
                "pr": 1212,
                "title": "fix(sim): small rotations",
                "head_sha": HEAD,
                "turn": "reviewer",
                "reason": "review started in slot 0",
            },
            {
                "pr": 1215,
                "title": "fix(physics): clamps",
                "head_sha": "5" * 40,
                "turn": "author",
                "reason": "held: labelled wip",
            },
            {
                "pr": 900,
                "title": "old",
                "head_sha": "9" * 40,
                "turn": "out_of_scope",
                "reason": "no activity in the last 72h",
            },
        ],
        NOW,
    )
    cases.record_sweep("cl-review", reason="interval", error=None, now=NOW)
    # What the first reviewer was told, said and did.
    event(web, FIRST, 1, "activation_prompt", role="user", message="You are an independent reviewer. " + "x" * 5000)
    event(web, FIRST, 2, "message_end", message={"role": "system", "content": "", "sections": {"preamble": "p" * 9000}})
    event(
        web,
        FIRST,
        3,
        "message_end",
        message={
            "role": "assistant",
            "provider": "openai",
            "model": "gpt-6.1-sol",
            "responseId": "r1",
            "stopReason": "toolUse",
            "content": [
                {"type": "text", "text": "Reading the diff."},
                {"type": "toolCall", "id": "c1", "name": "bash", "arguments": {"command": "git diff a b"}},
            ],
            "usage": {
                "input": 1000,
                "output": 50,
                "cacheRead": 4000,
                "cacheWrite": 0,
                "totalTokens": 5050,
                "cost": {"total": 0.02},
            },
        },
    )
    event(
        web,
        FIRST,
        4,
        "tool_execution_end",
        toolName="bash",
        toolCallId="c1",
        isError=False,
        result={"content": [{"type": "text", "text": "diff --git " + "y" * 400000}]},
    )
    event(
        web,
        FIRST,
        5,
        "tool_execution_end",
        toolName="bash",
        toolCallId="c2",
        isError=True,
        result={"content": [{"type": "text", "text": "bazel: no such target"}]},
    )
    event(web, FIRST, 6, "agent_settled", aborted=False)

    runtime = SimpleNamespace(store=web, driver_path=tmp_path / "dispatch.sqlite3")
    lookout = Lookout(lambda: runtime)

    @asynccontextmanager
    async def lifespan(_app):
        async with lookout.running():
            yield

    with TestClient(Starlette(routes=[Route("/mcp", lookout)], lifespan=lifespan)) as client:
        yield SimpleNamespace(client=client, web=web, cases=cases, lookout=lookout)


def rpc(client, method: str, params: dict | None = None, headers: dict | None = None) -> dict:
    response = client.post(
        "/mcp",
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params or {}},
        headers={
            "Accept": "application/json, text/event-stream",
            "Content-Type": "application/json",
            **(headers or {}),
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


def tool(client, name: str, headers: dict | None = None, **arguments):
    """A tool's result, or `{"error": text}` when it refused."""
    result = rpc(client, "tools/call", {"name": name, "arguments": arguments}, headers)["result"]
    if result.get("isError"):
        return {"error": result["content"][0]["text"]}
    structured = result.get("structuredContent")
    if structured is None:
        return json.loads(result["content"][0]["text"])
    return structured["result"] if set(structured) == {"result"} else structured


def test_it_introduces_itself_and_offers_the_read_tools_and_sweep_request(console) -> None:
    hello = rpc(
        console.client,
        "initialize",
        {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "test", "version": "0"}},
    )["result"]
    assert hello["serverInfo"]["name"] == "firestorm" and "trigger_sweep" in hello["instructions"]
    tools = {entry["name"]: entry for entry in rpc(console.client, "tools/list")["result"]["tools"]}
    assert set(tools) == {
        "overview",
        "storm",
        "conversations",
        "watch",
        "pull_request",
        "flake_span",
        "sessions",
        "session",
        "transcript",
        "consultations",
        "consultation",
        "efficacy",
        "agent_audit",
        "trigger_sweep",
    }
    # The request context is the server's business, not an argument a caller supplies.
    assert set(tools["trigger_sweep"]["inputSchema"]["properties"]) == {"watch_id", "reason", "retry"}


def test_overview_orients_a_newcomer_in_one_call(console) -> None:
    jobs = {job["id"]: job for job in tool(console.client, "overview")["jobs"]}
    assert jobs["pr1089"] == {
        "id": "pr1089",
        "title": "PR 1089",
        "mailbox": {"actors": [], "critical_paths": []},
        "tracker": "tattle:pr1089",
        "project": None,
        "project_forge": None,
        "state": "running",
        "sessions": 0,
        "running": 0,
    }
    review = jobs["cl-review"]
    assert review["project"] == "contact-light/source"
    assert review["project_forge"] == "https://git.tirefireind.us"
    assert (review["sessions"], review["running"]) == (2, 1)
    assert review["watch"]["last_sweep_reason"] == "interval" and review["watch"]["last_error"] is None
    assert review["watch"]["pull_requests_by_turn"] == {"author": 2, "reviewer": 1, "out_of_scope": 1}
    assert review["watch"]["reviews_running"] == [{"pr": 1212, "session_id": SECOND}]


def test_watch_lists_whose_turn_it_is_and_hides_the_backlog_unless_asked(console) -> None:
    status = tool(console.client, "watch", watch_id="cl-review")
    assert [(pull["pr"], pull["turn"], pull["reason"]) for pull in status["pull_requests"]] == [
        (1204, "author", "WIP"),
        (1212, "reviewer", "review started in slot 0"),
        (1215, "author", "held: labelled wip"),
    ]
    assert status["out_of_scope"] == 1
    assert [review["session_id"] for review in status["reviews"]] == [SECOND, FIRST]  # newest first
    everything = tool(console.client, "watch", watch_id="cl-review", include_out_of_scope=True, reviews=1)
    assert len(everything["pull_requests"]) == 4 and len(everything["reviews"]) == 1
    assert "no such watch: pr1089" in tool(console.client, "watch", watch_id="pr1089")["error"]


def test_pull_request_answers_why_it_has_not_been_reviewed(console) -> None:
    held = tool(console.client, "pull_request", watch_id="cl-review", number=1215)
    assert held["turn"]["turn"] == "author" and held["turn"]["reason"] == "held: labelled wip"
    assert held["reviews"] == [] and held["as_of"] == NOW.isoformat()
    reworked = tool(console.client, "pull_request", watch_id="cl-review", number=1212)
    assert reworked["turn"]["reason"] == "review started in slot 0"
    assert [
        (review["head_sha"], review["state"], review["verdict"], review["session_id"]) for review in reworked["reviews"]
    ] == [(OLD, "posted", "request_changes", FIRST), (HEAD, "running", None, SECOND)]
    assert reworked["reviews"][0]["review_url"] == "https://forge/pulls/1212#issuecomment-1"
    # Closed, or opened since the last sweep: no turn, and that is the answer.
    assert tool(console.client, "pull_request", watch_id="cl-review", number=77) == {
        "pr": 77,
        "as_of": NOW.isoformat(),
        "turn": None,
        "reviews": [],
    }


def test_pull_request_reads_live_forge_details_and_repository_scoped_restack(console, monkeypatch) -> None:
    request = parse_pull(
        {
            "number": 1212,
            "title": "Move state",
            "body": "x" * 12_100,
            "mergeable": False,
            "head": {"sha": HEAD, "ref": "arrdem/task"},
            "base": {"sha": "a" * 40, "ref": "arrdem/working"},
            "labels": [{"name": "hold"}],
        }
    )
    reviews = [
        Review(1, "critic", "REQUEST_CHANGES", OLD, True, "y" * 4_100, NOW, ""),
        Review(2, "critic", "APPROVED", HEAD, False, "Looks good.", NOW, ""),
    ]
    statuses = [{"context": f"test/{n}", "status": "success", "target_url": ""} for n in range(35)]

    class Forge:
        def __init__(self, host, repo, token, **_options):
            assert (host, repo, token) == ("https://git.tirefireind.us", "contact-light/source", "fixture-token")

        def pull(self, number):
            assert number == 1212
            return request

        def ci(self, sha):
            assert sha == HEAD
            return "success", statuses

        def reviews(self, number):
            assert number == 1212
            return reviews

    monkeypatch.setenv("FIRESTORM_REVIEWER_TOKEN", "fixture-token")
    monkeypatch.setattr(lookout_module, "Forgejo", Forge, raising=False)
    commands.create_supervisor(
        console.web,
        name="owner",
        title="Owner",
        goal="Own the state",
        project={
            "name": "contact-light/source",
            "forge": "https://git.tirefireind.us",
            "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
            "trusted_ref": "trunk",
        },
    )
    commands.create_supervisor(
        console.web,
        name="other",
        title="Other",
        goal="Other repository",
        project={
            "name": "contact-light/source",
            "forge": "https://other-forge",
            "clone": "ssh://other-forge/contact-light/source.git",
        },
    )
    for job, minute in (("sv-owner", 1), ("sv-other", 2)):
        console.cases.q.remember_rebase(
            watch_id=job,
            pr=1212,
            span=1,
            head_sha=HEAD,
            base_sha=request.base_sha,
            updated_at=(NOW + timedelta(minutes=minute)).isoformat(),
        )
    key = dict(watch_id="sv-owner", pr=1212, head_sha=HEAD, base_sha=request.base_sha)
    console.cases.q.finish_rebase(
        **key,
        state="published",
        detail="Restacked",
        activation_id=None,
        updated_at=(NOW + timedelta(minutes=1)).isoformat(),
    )
    console.cases.q.record_rebase_publication(
        **key, new_head_sha="b" * 40, patch_equivalent=1, repo_key="https://git.tirefireind.us/contact-light/source"
    )
    console.cases.db.commit()
    data = tool(console.client, "pull_request", watch_id="cl-review", number=1212)
    assert data["turn"]["reason"] == "review started in slot 0" and len(data["reviews"]) == 2
    assert data["body"] == "x" * 12_000 and data["title"] == "Move state"
    assert (data["state"], data["mergeable"], data["wip"], data["labels"]) == ("open", False, False, ["hold"])
    assert (data["head_ref"], data["head_sha"], data["base_ref"], data["base_sha"]) == (
        request.head_ref,
        HEAD,
        request.base_ref,
        request.base_sha,
    )
    assert data["ci"] == {"state": "success", "contexts": statuses[:32]}
    assert data["forge_reviews"][0] == {
        "id": 1,
        "user": "critic",
        "state": "REQUEST_CHANGES",
        "commit_id": OLD,
        "dismissed": True,
        "at_head": False,
        "body": "y" * 4_000,
    }
    assert data["forge_reviews"][1]["at_head"] and data["forge_reviews"][1]["body"] == "Looks good."
    assert data["rebase"]["state"] == "published" and data["rebase"]["new_head_sha"] == "b" * 40
    assert data["rebase"]["patch_equivalent"] is True
    apex = build_control_server(console.lookout.runtime(), repository="https://git.tirefireind.us/contact-light/source")
    observed = asyncio.run(apex._tool_manager.call_tool("pull_inspect", {"job_id": "sv-owner", "number": 1212}))
    assert observed["observations"] == [{"watch": "cl-review", **data}]

    def offline(*_arguments):
        raise ForgejoError("fixture offline")

    monkeypatch.setattr(Forge, "pull", offline)
    degraded = tool(console.client, "pull_request", watch_id="cl-review", number=1212)
    assert degraded["reviews"] == data["reviews"] and degraded["rebase"] == data["rebase"]
    assert "body" not in degraded and "ci" not in degraded


def test_pull_request_uses_the_consoles_reader_only_for_its_configured_repository(console) -> None:
    runtime = console.lookout.runtime()
    pr = parse_pull({"number": 1212, "body": "From the console's Forgejo reader."})
    reader = SimpleNamespace(
        base_url="https://git.tirefireind.us",
        repo="contact-light/source",
        pull=lambda _number: pr,
        ci=lambda _sha: ("none", []),
        reviews=lambda _number: [],
    )
    runtime.ci_diagnostics = SimpleNamespace(forge=reader)
    assert tool(console.client, "pull_request", watch_id="cl-review", number=1212)["body"] == pr.body
    reader.base_url = "https://a-different-forge"
    assert "body" not in tool(console.client, "pull_request", watch_id="cl-review", number=1212)


def test_sessions_and_session_show_who_is_running_and_what_a_reviewer_handed_in(console) -> None:
    running = tool(console.client, "sessions", job_id="cl-review")
    assert [(row["session_id"], row["role"], row["status"]) for row in running] == [(SECOND, "critic", "running")]
    assert {row["session_id"] for row in tool(console.client, "sessions", job_id="cl-review", status="all")} == {
        FIRST,
        SECOND,
    }
    assert "no such job" in tool(console.client, "sessions", job_id="nope")["error"]
    assert "status is running" in tool(console.client, "sessions", job_id="cl-review", status="dead")["error"]
    first = tool(console.client, "session", session_id=FIRST)
    assert (first["role"], first["status"], first["task_ref"]) == ("critic", "archived", f"pr:1212@{OLD}")
    assert first["result"] == {
        "state": "request_changes",
        "summary": "Request changes: oscillation.",
        "detail": {"pr": 1212, "head_sha": OLD},
    }
    assert first["review"]["body"] == "Blocking: small aim errors oscillate."
    assert first["review"]["ci_unrelated"] == ["//packages/game:test_halden_ship"]
    assert first["spent"] == {
        "calls": 1,
        "input": 1000,
        "cached": 4000,
        "output": 50,
        "cost_usd": 0.02,
        "model": "gpt-6.1-sol",
        "peak_context": first["spent"]["peak_context"],
    }
    second = tool(console.client, "session", session_id=SECOND)
    assert (second["result"], second["review"], second["spent"]["calls"]) == (None, None, 0)
    # Which workflow revision, prompt revision and model started each review.
    assert [row["launched_with"] for row in (first, second)] == [
        {
            "graph_revision": revision,
            "persona_revision": persona,
            "actor": {"provider": "openai", "model": "gpt-6.1-sol", "thinking": "high"},
        }
        for revision, persona in ((1, 1), (3, 2))
    ]
    assert "no such session" in tool(console.client, "session", session_id="nope")["error"]


def test_transcript_is_a_bounded_readable_account_that_can_be_paged(console) -> None:
    page = tool(console.client, "transcript", session_id=FIRST, limit=3, max_chars=200)
    assert [item["kind"] for item in page["items"]] == ["activation_prompt", "agent", "tool_result"]
    assert (page["more"], page["next_after"]) == (True, page["items"][-1]["seq"])
    prompt, agent, output = page["items"]
    assert prompt["text"].startswith("You are an independent reviewer.") and "more characters]" in prompt["text"]
    assert len(prompt["text"]) < 260
    # The system preamble is not part of the account; the agent's words and calls are.
    assert agent["text"] == "Reading the diff."
    assert agent["tool_calls"] == [{"tool": "bash", "arguments": '{"command": "git diff a b"}'}]
    # A 400 kB tool result comes back as its first 200 characters, cut before it left the database.
    assert output["tool"] == "bash" and output["failed"] is False and len(output["output"]) < 260
    rest = tool(console.client, "transcript", session_id=FIRST, after=page["next_after"])
    assert [(item["kind"], item.get("failed")) for item in rest["items"]] == [
        ("tool_result", True),
        ("agent_settled", None),
    ]
    assert rest["items"][0]["output"] == "bazel: no such target" and rest["more"] is False
    assert tool(console.client, "transcript", session_id=SECOND)["items"] == []


MENDER, CLOCK = "mn3f2a-14-ffffffffff-1", "//tools/wall_clock:repository_wall_clock_gate"


@pytest.fixture
def mending(console):
    """A mending job beside the review job: one span repaired and in review, one in flight."""
    add_job(console.web, "cl-mend", "Mend", "midden:contact-light/source")
    mends = console.cases.mends
    console.cases.ensure("cl-mend")
    packet = dict(
        graph_revision=2,
        actor_profile_revision=1,
        prompt="You are repairing one test.",
        actor={"provider": "openai", "model": "gpt-6.1-sol", "thinking": "high", "budget": {}},
    )
    for activation, number, label, started in (
        (MENDER, 14, CLOCK, NOW - timedelta(hours=3)),
        ("mn3f2a-41-ffffffffff-1", 41, "//packages/clients/player/game:test_dock_jitter", NOW),
    ):
        mends.start_case(
            activation_id=activation,
            watch_id="cl-mend",
            span=number,
            label=label,
            branch=f"arrdem/flake-{number}-x",
            trunk_sha="f" * 40,
            attempt=1,
            slot=0,
            now=started,
            **packet,
        )
        console.web.register_activation(
            activation_id=activation,
            job_id="cl-mend",
            role="mender",
            task_ref=f"span:{number}@{'f' * 40}",
            tasking=f"Repair {label}",
        )
    console.web.record_repair(
        command_id="call-m",
        activation_id=MENDER,
        span=14,
        outcome="pull_request",
        pr=1301,
        summary="The gate read the clock before the suite armed it.",
        root_cause="An ordering dependency on a sibling test.",
        evidence=["bazel test //tools/wall_clock:all --runs_per_test=20 -> 20 passed"],
    )
    mends.finish_case(
        MENDER,
        "opened",
        now=NOW - timedelta(hours=1),
        pr=1301,
        pr_url="https://forge/pulls/1301",
        detail="The gate read the clock before the suite armed it.",
    )
    console.web.set_session_status(MENDER, "archived")
    mends.replace_observations(
        "cl-mend",
        [
            {
                "span": 14,
                "label": CLOCK,
                "open_sha": "6" * 40,
                "turn": "review",
                "reason": "repair pull request #1301 is open",
            },
            {
                "span": 41,
                "label": "//packages/clients/player/game:test_dock_jitter",
                "open_sha": "4" * 40,
                "turn": "mender",
                "reason": "repair started in slot 0",
            },
            {
                "span": 52,
                "label": "//packages/sim:eva_roll_timing_test",
                "open_sha": "5" * 40,
                "turn": "out_of_scope",
                "reason": "midden cannot tell whether this span is in effect",
            },
        ],
        NOW,
    )
    console.cases.record_sweep("cl-mend", reason="interval", error=None, now=NOW)
    return console


def test_a_mending_watch_is_read_the_same_way_in_its_own_terms(mending) -> None:
    jobs = {job["id"]: job for job in tool(mending.client, "overview")["jobs"]}
    assert jobs["cl-mend"]["tracker"] == "midden:contact-light/source"
    assert jobs["cl-mend"]["watch"] == {
        "last_sweep_at": NOW.isoformat(),
        "last_sweep_reason": "interval",
        "last_error": None,
        "flake_spans_by_turn": {"review": 1, "mender": 1, "out_of_scope": 1},
        "repairs_running": [
            {
                "span": 41,
                "label": "//packages/clients/player/game:test_dock_jitter",
                "session_id": "mn3f2a-41-ffffffffff-1",
            }
        ],
    }
    # The review job beside it still speaks of pull requests.
    assert "pull_requests_by_turn" in jobs["cl-review"]["watch"]
    status = tool(mending.client, "watch", watch_id="cl-mend")
    assert [(item["span"], item["turn"], item["reason"]) for item in status["flake_spans"]] == [
        (14, "review", "repair pull request #1301 is open"),
        (41, "mender", "repair started in slot 0"),
    ]
    assert status["out_of_scope"] == 1
    assert [(repair["span"], repair["state"], repair["pr"]) for repair in status["repairs"]] == [
        (41, "running", None),
        (14, "opened", 1301),
    ]
    one = tool(mending.client, "flake_span", watch_id="cl-mend", span=14)
    assert one["turn"] == {
        "label": CLOCK,
        "open_sha": "6" * 40,
        "turn": "review",
        "reason": "repair pull request #1301 is open",
        "since": NOW.isoformat(),
    }
    assert [
        (repair["state"], repair["pr_url"], repair["branch"], repair["session_id"]) for repair in one["repairs"]
    ] == [("opened", "https://forge/pulls/1301", "arrdem/flake-14-x", MENDER)]
    assert (one["repairs"][0]["kind"], one["repairs"][0]["continues_session"]) == ("repair", None)
    # A span that has closed since: no turn, and that is the answer.
    assert tool(mending.client, "flake_span", watch_id="cl-mend", span=9) == {
        "span": 9,
        "as_of": NOW.isoformat(),
        "turn": None,
        "repairs": [],
    }
    session = tool(mending.client, "session", session_id=MENDER)
    assert (session["role"], session["review"], session["result"]["state"]) == ("mender", None, "pull_request")
    assert (session["repair"]["pr"], session["repair"]["root_cause"]) == (
        1301,
        "An ordering dependency on a sibling test.",
    )
    assert session["launched_with"]["graph_revision"] == 2
    # A retry names flake spans here, as it names pull requests for a review watch.
    tool(mending.client, "trigger_sweep", watch_id="cl-mend", reason="burn-in reopened it", retry=[14])
    assert mending.web.take_watch_triggers("cl-mend")[0]["retry"] == [14]


def test_a_frontier_watch_reads_chits_tickets_in_chits_order(console) -> None:
    add_job(console.web, "cl-deliver", "Deliver", "chit:contact-light/source")
    console.cases.ensure("cl-deliver")
    console.cases.replace_tickets(
        "cl-deliver",
        [
            Ticket(
                id="M0-f3a1c",
                title="Terrain contact is shared",
                milestone="M0",
                kind="work",
                status="impl",
                turn="ready",
                reason="impl; unblocks 2; netcode",
                unblocks=2,
            ),
            Ticket(
                id="BUG-0145",
                title="Retire the turret sidecar",
                milestone="triage",
                kind="bug",
                status="open",
                turn="ready",
                reason="open; combat",
                unblocks=0,
            ),
            Ticket(
                id="M0-149",
                title="Navigation S1",
                milestone="M0",
                kind="work",
                status="open",
                turn="held",
                reason="held by claude: overlaps M0-050",
                unblocks=0,
            ),
        ],
        "7" * 40,
        NOW,
    )
    console.cases.record_sweep("cl-deliver", reason="interval", error=None, now=NOW)
    jobs = {job["id"]: job for job in tool(console.client, "overview")["jobs"]}
    assert jobs["cl-deliver"]["tracker"] == "chit:contact-light/source"
    assert jobs["cl-deliver"]["watch"] == {
        "last_sweep_at": NOW.isoformat(),
        "last_sweep_reason": "interval",
        "last_error": None,
        "tickets_by_turn": {"ready": 2, "held": 1},
        "tree_sha": "7" * 40,
    }
    status = tool(console.client, "watch", watch_id="cl-deliver")
    assert status["tree_sha"] == "7" * 40
    assert [(item["rank"], item["ticket"], item["turn"], item["status"]) for item in status["tickets"]] == [
        (1, "M0-f3a1c", "ready", "impl"),
        (2, "BUG-0145", "ready", "open"),
        (3, "M0-149", "held", "open"),
    ]
    assert status["tickets"][2]["reason"] == "held by claude: overlaps M0-050"
    assert set(status["tickets"][0]) == {
        "rank",
        "ticket",
        "title",
        "milestone",
        "kind",
        "status",
        "turn",
        "reason",
        "unblocks",
        "since",
    }


def test_trigger_sweep_asks_the_dispatcher_and_says_who_asked(console) -> None:
    asked = tool(
        console.client,
        "trigger_sweep",
        headers={"X-Auth-Username": "arrdem"},
        watch_id="cl-review",
        reason="removed the wip label on #1215",
    )
    assert asked["requested"] is True and asked["coalesced"] is False
    # An equivalent request from the same caller can share the pending trigger.
    again = tool(
        console.client, "trigger_sweep", headers={"X-Auth-Username": "arrdem"}, watch_id="cl-review", reason="again"
    )
    assert again["coalesced"] is True
    [pending] = console.web.take_watch_triggers("cl-review")
    assert (pending["source"], pending["reason"], pending["retry"]) == (
        "mcp:arrdem",
        "removed the wip label on #1215",
        [],
    )
    # No proxy in front: the LAN. And a retry is carried through.
    tool(console.client, "trigger_sweep", watch_id="cl-review", reason="CI logs are readable now", retry=[1211, 1215])
    [retry] = console.web.take_watch_triggers("cl-review")
    assert (retry["source"], retry["retry"]) == ("mcp:lan", [1211, 1215])
    # A campaign is not a watch, and a header cannot smuggle a longer story into the record.
    assert "no such watch" in tool(console.client, "trigger_sweep", watch_id="pr1089", reason="x")["error"]
    tool(
        console.client,
        "trigger_sweep",
        headers={"X-Auth-Username": "mal lory; drop\ttable"},
        watch_id="cl-review",
        reason="x",
    )
    assert console.web.take_watch_triggers("cl-review")[0]["source"] == "mcp:mallorydroptable"
    assert console.cases.status("cl-review")["watch"]["last_sweep_reason"] == "interval"  # asked, not done


def test_the_endpoint_refuses_until_the_console_is_up_and_survives_a_restart(tmp_path: Path) -> None:
    web = Store(tmp_path / "web.sqlite3")
    lookout = Lookout(lambda: SimpleNamespace(store=web, driver_path=tmp_path / "dispatch.sqlite3"))

    @asynccontextmanager
    async def lifespan(_app):
        async with lookout.running():
            yield

    app = Starlette(routes=[Route("/mcp", lookout)], lifespan=lifespan)
    sent = []

    async def cold() -> None:
        async def receive():
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message):
            sent.append(message)

        await lookout(
            {"type": "http", "method": "POST", "path": "/mcp", "headers": [], "query_string": b""}, receive, send
        )

    asyncio.run(cold())
    assert sent[0]["status"] == 503
    # The console's lifespan runs once per start; the endpoint has to come back each time.
    for _start in range(2):
        with TestClient(app) as client:
            assert tool(client, "overview") == {"jobs": [], "conversations": [], "admission": None}
    assert lookout.inner is None


def test_the_console_serves_it_at_mcp() -> None:

    route = next(route for route in console_app.app.routes if getattr(route, "path", None) == "/mcp")
    assert route.app is console_app.lookout
