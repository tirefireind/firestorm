"""Beside a conversation, a drawer shows what the agent's job holds (its repository, readable paths,
minions, tokens, goal and subgoals) and its live tattle ledgers, and the director slips an item onto
a ledger from there without leaving the chat."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path

import pytest
from job_fixtures import add_job
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.driver.scheduler import DispatchStore
from firestorm.watch import commands
from firestorm.watch.config import AssignmentOccupancy


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path / "instance"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    commands.create_supervisor(
        runtime.store,
        name="drawer",
        title="Drawer",
        goal="Retire the walker owners.",
        mode="summit",
        project={"name": "o/r", "forge": "https://forge", "clone": "ssh://forge/o/r.git", "trusted_ref": "trunk"},
    )
    commands.set_job_subgoals(runtime.store, "sv-drawer", ["Merge partial migrations."], note="test")
    plan = tmp_path / "instance" / "ledgers" / "sv-drawer" / "plan.jsonl"
    plan.parent.mkdir(parents=True)
    plan.write_text(
        "".join(
            json.dumps({"v": 1, "ts": f"2026-11-29T12:0{n}:00.000Z", "by": by, **line}) + "\n"
            for n, (by, line) in enumerate(
                [
                    (
                        "head:sv-drawer",
                        {"event": "queued", "item": "walker-owner", "depends": [], "done": "WalkerOwner leaves Godot."},
                    ),
                    (
                        "head:sv-drawer",
                        {
                            "event": "queued",
                            "item": "walker-reader",
                            "depends": ["walker-owner"],
                            "done": "The reader follows.",
                        },
                    ),
                    ("mender-7", {"event": "claimed", "item": "walker-owner"}),
                ]
            )
        )
    )
    client = TestClient(
        Starlette(
            routes=[
                route
                for route in app_module.app.routes
                if isinstance(route, Route)
                and (
                    route.path.startswith("/api/jobs/{job_id}/")
                    or route.endpoint in (app_module.activation_view, app_module.console_job_drawer)
                )
            ]
        )
    )
    yield app_module, runtime, client
    runtime.store.db.close()


def test_the_drawer_shows_the_jobs_resources_goal_and_live_ledgers(console) -> None:
    _app, _runtime, client = console
    drawer = client.get("/api/jobs/sv-drawer/drawer").json()
    assert set(drawer) == {
        "job",
        "assignment",
        "resources",
        "goal",
        "subgoals",
        "ledgers",
        "goal_loop",
        "focus_ledgers",
    }
    assert drawer["assignment"] is None
    assert drawer["goal"] == "Retire the walker owners." and drawer["subgoals"] == ["Merge partial migrations."]
    resources = drawer["resources"]
    assert set(resources) == {"repo", "trusted_ref", "minions", "readable", "slots", "tokens", "limits", "usage"}
    assert resources["repo"] == "o/r" and resources["minions"] == [] and resources["tokens"] == 4
    [plan] = drawer["ledgers"]
    assert plan["name"] == "plan"
    items = {item["id"]: item for item in plan["items"]}
    assert (items["walker-owner"]["status"], items["walker-owner"]["holder"]) == ("claimed", "mender-7")
    assert (items["walker-reader"]["status"], items["walker-reader"]["unmet"]) == ("waiting", ["walker-owner"])
    for prefix in ("", "/api"):
        assert client.get(f"{prefix}/jobs/sv-nobody/drawer").status_code == 404


def test_console_drawer_projects_capacity_from_the_usage_snapshot(console, monkeypatch: pytest.MonkeyPatch) -> None:
    app, runtime, client = console
    url = "/jobs/sv-drawer/drawer"
    unavailable = client.get(url).json()
    resources = unavailable["resources"]
    assert resources["usage"] is None
    buckets = [("implementer", "implementer"), ("finisher", "finisher"), ("supervisor", "prime")]
    assert unavailable["display"]["allocation"] == {
        "limit": 4,
        "used": None,
        "buckets": [{"label": label, "limit": resources["limits"][key], "used": None} for key, label in buckets],
    }

    dispatch = DispatchStore(runtime.driver_path)
    dispatch.db.close()
    idle = client.get(url).json()
    assert idle["resources"]["usage"] == dict.fromkeys((key for key, _ in buckets), 0)
    assert idle["display"]["allocation"] == {
        "limit": 4,
        "used": 0,
        "buckets": [{**row, "used": 0} for row in unavailable["display"]["allocation"]["buckets"]],
    }

    usage = {"implementer": 2, "finisher": 1, "supervisor": 0}
    monkeypatch.setattr(app, "read_assignment_occupancy", lambda _path, _job: AssignmentOccupancy(usage))
    busy = client.get(url).json()["display"]["allocation"]
    assert busy == {
        "limit": 4,
        "used": 3,
        "buckets": [{"label": label, "limit": resources["limits"][key], "used": usage[key]} for key, label in buckets],
    }


def test_drawer_renderer_formats_the_server_total_and_rows() -> None:
    script = Path(__file__).with_name("job_drawer.mjs")
    template = script.parent.parent / "src" / "firestorm" / "templates" / "job.html"
    subprocess.run([os.environ["TATTLE_NODE"], str(script), str(template)], check=True)


@pytest.mark.parametrize(("session_class", "label"), [("supervisor", "prime"), ("legacy-API", "legacy-API")])
def test_activation_and_drawer_project_actor_label(console, session_class: str, label: str) -> None:
    _app, runtime, client = console
    with runtime.store.q.transaction(mode="IMMEDIATE") as tx:
        tx.register_session(
            id="old-session",
            job_id="sv-drawer",
            session_class=session_class,
            status="archived",
            daemon="Old session",
            task_ref="",
            tasking="",
        )
    direct = client.get("/jobs/sv-drawer/activations/old-session")
    assert direct.status_code == 200 and f"<h1>{label} · old-session</h1>" in direct.text
    url, query = "/jobs/sv-drawer/drawer", {"session": "old-session"}
    drawer = client.get(url, params=query).json()
    assert drawer.pop("display")["actor_label"] == label
    assert drawer == client.get(f"/api{url}", params=query).json()
    assert set(drawer["assignment"]) == {"session_id", "task_ref", "actor_config", "prompt", "result", "usage"}
    assert runtime.store.console_session("old-session")["session_class"] == session_class


def test_the_drawer_serves_the_selected_activations_launch_packet(console) -> None:
    _app, runtime, client = console
    job, session, head = "sv-drawer", "review-1", "a" * 40
    actor = {"provider": "openai", "model": "gpt-6.2-sol", "thinking": "high", "budget": {}}
    prompt = "Review the change.\n\nTreat <markup> as text."
    dispatch = DispatchStore(runtime.driver_path)
    try:
        dispatch.watches.ensure(job)
        dispatch.watches.start_case(
            activation_id=session,
            watch_id=job,
            pr=42,
            head_sha=head,
            base_ref="trunk",
            base_sha="b" * 40,
            attempt=1,
            slot=0,
            now=datetime.now(timezone.utc),
            graph_revision=3,
            actor_profile_revision=2,
            actor=actor,
            prompt=prompt,
        )
    finally:
        dispatch.db.close()
    runtime.store.register_activation(
        activation_id=session, job_id=job, role="critic", task_ref=f"pr:42@{head}", tasking="Review PR #42"
    )
    runtime.store.record_pr_review(
        command_id="review-verdict",
        activation_id=session,
        pr=42,
        head_sha=head,
        verdict="approve",
        body="The change passes.",
        summary="Checks passed.",
        checks=[],
    )
    # Pi can report the same response twice; observed usage should only count it once.
    for sequence in (1, 2):
        runtime.store.append_runner_event(
            session,
            {
                "activation_id": session,
                "sequence": sequence,
                "type": "message_end",
                "message": {
                    "role": "assistant",
                    "responseId": "response-1",
                    "usage": {"input": 300, "output": 45, "totalTokens": 345, "cost": {"total": 0.0123}},
                },
            },
        )
    runtime.store.set_session_status(session, "archived")

    drawer = client.get(f"/api/jobs/{job}/drawer", params={"session": session})
    assert drawer.status_code == 200
    assignment = drawer.json()["assignment"]
    assert assignment["session_id"] == session and assignment["task_ref"] == f"pr:42@{head}"
    assert assignment["actor_config"] == actor and assignment["prompt"] == prompt
    assert assignment["result"]["state"] == "approve" and assignment["result"]["summary"] == "Checks passed."
    assert (assignment["usage"]["total_tokens"], assignment["usage"]["cost_usd"]) == (345, 0.0123)
    assert drawer.json()["ledgers"][0]["name"] == "plan"
    projected = client.get(f"/jobs/{job}/drawer", params={"session": session}).json()
    assert projected.pop("display")["actor_label"] == "critic"
    assert projected == drawer.json()

    direct = client.get(f"/jobs/{job}/activations/{session}?show_prompt=1")
    assert direct.status_code == 200 and 'id="assignment"' in direct.text
    assert "Policy revision 3" in direct.text and "Actor profile revision 2" in direct.text
    assert "<details open>" in direct.text and "Treat &lt;markup&gt; as text." in direct.text


def test_the_drawer_never_serves_another_jobs_launch_packet(console) -> None:
    _app, runtime, client = console
    add_job(runtime.store, "other", "Other job", "tattle:other")
    for job, session in (("sv-drawer", "local-runner"), ("other", "other-runner")):
        runtime.store.register_activation(
            activation_id=session, job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Implement"
        )
    for prefix in ("", "/api"):
        for session in ("other-runner", "missing-runner"):
            response = client.get(f"{prefix}/jobs/sv-drawer/drawer", params={"session": session})
            assert response.status_code == 404 and response.json() == {"error": "Activation not found"}
    local = client.get("/api/jobs/sv-drawer/drawer", params={"session": "local-runner"}).json()["assignment"]
    assert local["task_ref"] == "goal:sv-drawer"
    assert local["prompt"] is None and local["actor_config"] is None and local["result"] is None


def test_the_director_slips_an_item_onto_a_ledger_from_the_drawer(console, tmp_path: Path) -> None:
    _app, _runtime, client = console
    slipped = client.post(
        "/api/jobs/sv-drawer/ledgers/plan/items",
        json={
            "item": "walker-combat",
            "done": "Combat reads the native owner.",
            "depends": ["walker-owner"],
            "note": "From the director.",
        },
    )
    assert slipped.status_code == 200
    last = json.loads((tmp_path / "instance" / "ledgers" / "sv-drawer" / "plan.jsonl").read_text().splitlines()[-1])
    assert {key: last[key] for key in ("event", "item", "depends", "by")} == {
        "event": "queued",
        "item": "walker-combat",
        "depends": ["walker-owner"],
        "by": "director",
    }
    items = {item["id"]: item for item in slipped.json()["ledger"]["items"]}
    assert items["walker-combat"]["status"] == "waiting"
    for body, ledger in (
        ({"item": "Bad Slug", "done": "x"}, "plan"),
        ({"item": "ok", "done": ""}, "plan"),
        ({"item": "ok", "done": "x"}, "..%2Fescape"),
    ):
        assert client.post(f"/api/jobs/sv-drawer/ledgers/{ledger}/items", json=body).status_code in (404, 409)
    assert not (tmp_path / "instance" / "ledgers" / "escape.jsonl").exists()


def _job_with_open_session(app, runtime) -> str:
    runtime.store.register_activation(
        activation_id="drawer-render", job_id="sv-drawer", role="supervisor", task_ref="goal:sv-drawer", tasking="Demo"
    )
    return asyncio.run(
        app.job_view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/jobs/sv-drawer",
                    "query_string": b"session=drawer-render",
                    "headers": [],
                    "path_params": {"job_id": "sv-drawer"},
                }
            )
        )
    ).body.decode()


def test_the_drawer_is_hidden_or_a_popover_over_the_whole_conversation(console, monkeypatch) -> None:
    """Hidden until asked for; then a half-width popover over the conversation, from its right edge at its
    full height, with a cape that dismisses it. There is no third, narrower state."""
    app, runtime, _client = console
    graph = {"manifest_id": "applied-drawer", "rule": "prime", "nodes": {"prime": {"label": "Prime"}}, "edges": []}
    monkeypatch.setattr(app, "_self_graph", lambda job_id: graph)
    page = _job_with_open_session(app, runtime)
    # The conversation holds sections of its own; it ends where the page's main pane does.
    conversation = page.split('<section class="conversation"')[1].split("</main>")[0]
    assert re.match(r'[^>]*data-drawer="hidden"', conversation)
    chat = conversation.split('id="chat-pane"')[1].split('<aside id="drawer"')[0]
    assert 'id="drawer-toggle"' in chat
    # The overlay is a sibling of the chat pane so it can cover the whole conversation.
    drawer = conversation.split('<aside id="drawer"', 1)[1].split("</aside>", 1)[0]
    assert '<section id="session-pane"' in chat
    assert re.search(r'</script>\s*</div>\s*<div class="drawer-cape"', chat)
    assert 'id="drawer-close"' in drawer and 'id="slip-form"' in drawer
    assert 'id="drawer-assignment"' in drawer.split('id="drawer-body"')[1]
    assert 'id="drawer-expand"' not in page and "data-drawer=peek" not in page
    assert 'id="graph-node-inspector"' not in page
    assert page.count('id="drawer"') == 1
    assert 'data-graph-node="prime" aria-expanded="false" aria-controls="drawer"' in conversation
    assert 'data-drawer-view="resources" hidden' in drawer
    assert 'data-drawer-view="node" hidden' in drawer and "data-node-events" in drawer


def test_the_drawer_ranks_open_work_and_leaves_landed_work_out(console, tmp_path: Path) -> None:
    """Landed work is counted, not listed; open work comes most actionable first, and started work says
    it can be resumed."""
    _app, _runtime, client = console
    plan = tmp_path / "instance" / "ledgers" / "sv-drawer" / "plan.jsonl"
    with plan.open("a") as out:
        for n, (by, line) in enumerate(
            [
                ("head:sv-drawer", {"event": "queued", "item": "landed", "depends": [], "done": "Long done."}),
                ("mender-1", {"event": "claimed", "item": "landed"}),
                ("mender-1", {"event": "integrated", "item": "landed", "sha": "a" * 40}),
                ("head:sv-drawer", {"event": "queued", "item": "reopened", "depends": [], "done": "Again."}),
                ("mender-2", {"event": "claimed", "item": "reopened"}),
                ("mender-2", {"event": "checkpoint", "item": "reopened", "sha": "b" * 40}),
                ("head:sv-drawer", {"event": "integrated", "item": "reopened", "sha": "b" * 40}),
                ("head:sv-drawer", {"event": "queued", "item": "reopened", "depends": [], "done": "Again, properly."}),
                ("head:sv-drawer", {"event": "queued", "item": "dropped", "depends": [], "done": "Obsolete."}),
                ("head:sv-drawer", {"event": "discarded", "item": "dropped", "note": "the design moved on"}),
            ]
        ):
            out.write(json.dumps({"v": 1, "ts": f"2026-11-29T13:0{n}:00.000Z", "by": by, **line}) + "\n")
    [ledger] = client.get("/api/jobs/sv-drawer/drawer").json()["ledgers"]
    assert (ledger["integrated"], ledger["discarded"]) == (1, 1)
    ids = [item["id"] for item in ledger["items"]]
    assert "landed" not in ids and "dropped" not in ids and ids[0] == "reopened"
    scores = [item["score"] for item in ledger["items"]]
    assert scores == sorted(scores, reverse=True)
    assert ledger["items"][0]["resumable"] is True


def test_the_drawer_is_called_details_and_closes_like_the_conversation(console) -> None:
    """The drawer is called Details. Opening it, and closing the chat, are the chat's controls in the gear,
    not a bar over the chat; the drawer's head is as tall as the chat's title it lies over."""
    app, runtime, _client = console
    page = _job_with_open_session(app, runtime)
    assert "Resources &amp; ledgers" not in page and "Resources & ledgers" not in page
    assert (
        '<button id="drawer-toggle" type="button" aria-expanded="false" aria-controls="drawer">Details</button>' in page
    )
    controls_start = (
        '<div class="chat-controls" data-page-control data-gear-order="20" role="group" aria-label="This chat">'
    )
    controls = page.split(controls_start, 1)
    controls = controls[1].split("</div>", 1)[0]
    assert 'id="drawer-toggle"' in controls
    end_start = '<div class="chat-end" data-page-control data-gear-order="90" role="group" aria-label="Close chat">'
    end = page.split(end_start, 1)
    assert '<button id="close-chat" class="chat-close gear-danger" type="button">Close chat</button>' in end[1]
    assert 'class="chat-actions"' not in page
    assert '<h3 id="drawer-title" tabindex="-1">Details</h3>' in page
    assert '<button id="drawer-close" class="pane-close" type="button" aria-label="Close details">X</button>' in page
    # One rule styles both; the drawer's head takes the height of the controls it lies over.
    layout = (Path(app.__file__).parent / "static" / "layout.css").read_text()
    assert ".drawer-modes button{" not in page
    # The stylesheet is linked by path with a content-hash query for cache busting; the path is what counts.
    assert re.search(r'href="/app/layout\.css(\?v=[0-9a-f]+)?"', page) and ".pane-close {" in layout
    assert 'src="/app/drawer.js" defer' in page
    drawer_script = (Path(app.__file__).parent / "static" / "drawer.js").read_text()
    assert "matchHead" in drawer_script


def test_the_current_storm_title_and_its_agent_expander_are_separate_controls(console) -> None:
    """On a job's page its sidebar entry is unfolded with its agents; clicking it folds them away instead of
    reloading the same page, and clicking it again unfolds them."""
    app, _runtime, _client = console
    page = asyncio.run(
        app.job_view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/jobs/sv-drawer",
                    "query_string": b"",
                    "headers": [],
                    "path_params": {"job_id": "sv-drawer"},
                }
            )
        )
    ).body.decode()
    entry = page.split('data-flow-id="sv-drawer"', 1)[1].split('<div class="sidebar-children"', 1)[0]
    link, controls = entry.split("</a>", 1)
    assert '<a href="/jobs/sv-drawer" aria-current="page">' in link
    assert 'class="sidebar-expander"' in controls
    assert 'aria-expanded="true" aria-controls="agents-sv-drawer"' in controls


def test_the_sidebar_hides_inactive_flows_until_asked(console) -> None:
    app, runtime, _client = console
    commands.create_supervisor(
        runtime.store,
        name="quiet",
        title="A quiet prime",
        goal="Nothing doing.",
        mode="summit",
        project={"name": "o/r", "forge": "https://forge", "clone": "ssh://forge/o/r.git", "trusted_ref": "trunk"},
    )
    page = asyncio.run(
        app.job_view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/jobs/sv-drawer",
                    "query_string": b"",
                    "headers": [],
                    "path_params": {"job_id": "sv-drawer"},
                }
            )
        )
    ).body.decode()
    quiet = page.split('data-flow-id="sv-quiet"')[0].rsplit("<li", 1)[1]
    assert "inactive" in quiet
    assert 'class="sidebar-inactive-toggle"' in page and "Show 1 inactive" in page
    assert (
        'activity-idle" data-connected="false" title="Goals · No live agents">No live agents</span>'
        in page.split('data-flow-id="sv-quiet"')[1].split("</li>")[0]
    )


def test_every_storm_has_its_lifecycle_controls_and_archives_only_when_nothing_runs(console) -> None:
    """Play and Pause were a legacy campaign's only. Every storm has Play or Pause, Stop storm and Archive storm
    (each destructive one asking first), from its page and, for archiving, from its sidebar entry; archiving
    is offered only while nothing runs."""
    app, runtime, client = console

    def page() -> str:
        return asyncio.run(
            app.job_view(
                Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "scheme": "http",
                        "path": "/jobs/sv-drawer",
                        "query_string": b"",
                        "headers": [],
                        "path_params": {"job_id": "sv-drawer"},
                    }
                )
            )
        ).body.decode()

    controls = page().split('class="storm-controls"')[1].split("</div>")[0]
    assert 'data-lifecycle="pause"' in controls and "Ⅱ Pause" in controls
    # Stopping and archiving are their own group, sunk to the bottom of the gear.
    danger = page().split('class="storm-controls storm-danger"')[1].split("</div>")[0]
    assert 'data-gear-order="80"' in danger and "data-lifecycle" not in controls.split("Ⅱ Pause")[1]
    assert 'data-lifecycle="stop"' in danger and 'data-confirm="Stop storm Drawer?' in danger
    assert 'data-lifecycle="archive"' in danger and "disabled" not in danger.split('data-lifecycle="archive"')[1]
    assert 'class="sidebar-archive" data-flow-id="sv-drawer"' in page()
    lifecycle = TestClient(
        Starlette(
            routes=[
                route
                for route in app.app.routes
                if isinstance(route, Route) and route.path == "/api/jobs/{job_id}/lifecycle"
            ]
        )
    )
    assert lifecycle.post("/api/jobs/sv-drawer/lifecycle", json={"action": "pause"}).json()["state"] == "paused"
    assert "▶ Play" in page().split('class="storm-controls"')[1]
    assert lifecycle.post("/api/jobs/sv-drawer/lifecycle", json={"action": "bogus"}).status_code == 409
    assert lifecycle.post("/api/jobs/sv-drawer/lifecycle", json={"action": "archive"}).json()["state"] == "archived"
    archived = page()
    assert "Archive storm</button>" in archived and "Already archived" in archived
    assert 'class="sidebar-archive" data-flow-id="sv-drawer"' not in archived
    masthead = archived.split('<header class="masthead pane-head">', 1)[1].split("</header>", 1)[0]
    assert ">Overview</a>" in masthead and "Storm graph" not in masthead
