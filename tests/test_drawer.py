"""Beside a conversation, a drawer shows what the agent's job holds (its repository, readable paths,
minions, tokens, goal and subgoals) and its live tattle ledgers, and the director slips an item onto
a ledger from there without leaving the chat."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.watch import commands


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path / "instance"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    commands.create_supervisor(
        runtime.store, name="drawer", title="Drawer", goal="Retire the walker owners.", mode="summit"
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
                if isinstance(route, Route) and route.path.startswith("/api/jobs/{job_id}/")
            ]
        )
    )
    yield app_module, runtime, client
    runtime.store.db.close()


def test_the_drawer_shows_the_jobs_resources_goal_and_live_ledgers(console) -> None:
    _app, _runtime, client = console
    drawer = client.get("/api/jobs/sv-drawer/drawer").json()
    assert drawer["goal"] == "Retire the walker owners." and drawer["subgoals"] == ["Merge partial migrations."]
    resources = drawer["resources"]
    assert resources["repo"] == "contact-light/source" and resources["minions"] == [] and resources["tokens"] == 4
    [plan] = drawer["ledgers"]
    assert plan["name"] == "plan"
    items = {item["id"]: item for item in plan["items"]}
    assert (items["walker-owner"]["status"], items["walker-owner"]["holder"]) == ("claimed", "mender-7")
    assert (items["walker-reader"]["status"], items["walker-reader"]["unmet"]) == ("waiting", ["walker-owner"])
    assert client.get("/api/jobs/sv-nobody/drawer").status_code == 404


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


def test_the_drawer_is_hidden_or_a_popover_over_the_whole_conversation(console) -> None:
    """Hidden until asked for; then a half-width popover over the conversation, from its right edge at its
    full height, with a cape that dismisses it. There is no third, narrower state."""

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
    # The conversation holds sections of its own; it ends where the page's main pane does.
    conversation = page.split('<section class="conversation"')[1].split("</main>")[0]
    assert re.match(r'[^>]*data-drawer="hidden"', conversation)
    chat = conversation.split('id="chat-pane"')[1].split('<aside id="drawer"')[0]
    assert 'id="drawer-toggle"' in chat
    # The drawer and its cape are the conversation's own, not the chat frame's: they span all of it.
    drawer = conversation.split('<aside id="drawer"')[1]
    assert 'class="drawer-cape"' in conversation.split('<aside id="drawer"')[0].split('id="chat-frame"')[1]
    assert 'id="drawer-close"' in drawer and 'id="slip-form"' in drawer
    assert 'id="drawer-expand"' not in page and "data-drawer=peek" not in page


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
    """The drawer's head lies over the conversation's controls: it is called Details, and its close button
    is the conversation's own, an X styled the same, in a head as tall as the controls it covers."""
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
    assert "Resources &amp; ledgers" not in page and "Resources & ledgers" not in page
    assert (
        '<button id="drawer-toggle" type="button" aria-expanded="false" aria-controls="drawer">Details</button>' in page
    )
    assert '<button id="close-chat" class="pane-close" type="button" aria-label="Close conversation">X</button>' in page
    assert "<h3>Details</h3>" in page
    assert '<button id="drawer-close" class="pane-close" type="button" aria-label="Close details">X</button>' in page
    # One rule styles both; the drawer's head takes the height of the controls it lies over.
    layout = (Path(app.__file__).parent / "static" / "layout.css").read_text()
    assert ".drawer-modes button{" not in page
    assert 'href="/app/layout.css"' in page and ".pane-close {" in layout
    assert "matchHead" in page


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
    commands.create_supervisor(runtime.store, name="quiet", title="A quiet prime", goal="Nothing doing.", mode="summit")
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
        '<span class="activity activity-idle">idle</span>' in page.split('data-flow-id="sv-quiet"')[1].split("</li>")[0]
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
    assert 'data-lifecycle="stop"' in controls and 'data-confirm="Stop storm Drawer?' in controls
    assert 'data-lifecycle="archive"' in controls and "disabled" not in controls.split('data-lifecycle="archive"')[1]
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
    # The console says storm.
    assert "Storm graph" in archived and "Workflow graph" not in archived and "All jobs" not in archived
