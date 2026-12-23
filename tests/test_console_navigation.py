"""Console navigation, session resolution, project registration, and consultation endpoints."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
from contextlib import closing
from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import quote, urlencode

import pytest
from job_fixtures import add_job, seed_graph_job
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm import flow_page
from firestorm.app import Runtime
from firestorm.archive import archived_work
from firestorm.chat_models import PiModelCatalog
from firestorm.driver.scheduler import DispatchStore
from firestorm.events_view import EventFilters, read_events
from firestorm.flow_page import working_refs
from firestorm.lookout import build_lookout
from firestorm.mailbox_host import MailboxHost
from firestorm.navigation import navigation
from firestorm.projects import forge_of
from firestorm.runtime.attachments import INLINE_TEXT_BYTES, MAX_BATCH_BYTES, MAX_REQUEST_BYTES
from firestorm.runtime.boot_identity import write_birth_marker
from firestorm.runtime.journal import EventJournal
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import HISTORY_SCAN_CAP, Store
from firestorm.watch import commands, cross_storm
from firestorm.watch.audit import WORKSPACE, ResourceAudit
from firestorm.watch.commands import create_agent, create_supervisor, job_settings
from firestorm.watch.config import TEXT_ONLY_MODE
from firestorm.workflow import SavedGraph

DETAILS = {
    "decision_needed": "Choose the adapter scope.",
    "understanding": "The public contract is unsettled.",
    "unresolved_reason": "Standing instructions do not define it.",
    "options": [
        {"id": "private", "label": "Keep private", "consequence": "No migration.", "recommended": True},
        {"id": "public", "label": "Make public", "consequence": "Migrate consumers."},
    ],
}

ORIGIN = "ssh://forgejo@git.tirefireind.us/arrdem/source.git"


def _get(view, path: str, query: dict[str, str], **path_params: str):
    return asyncio.run(
        view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": path,
                    "query_string": urlencode(query).encode(),
                    "headers": [],
                    "path_params": path_params,
                }
            )
        )
    )


def _post(view, path: str, body: dict, **path_params: str):
    payload = json.dumps(body).encode()

    async def receive():
        return {"type": "http.request", "body": payload, "more_body": False}

    return asyncio.run(
        view(
            Request(
                {
                    "type": "http",
                    "method": "POST",
                    "scheme": "http",
                    "path": path,
                    "query_string": b"",
                    "headers": [(b"content-type", b"application/json")],
                    "path_params": path_params,
                },
                receive,
            )
        )
    )


def _initial_events(page) -> list[dict]:
    body = page.body.decode()
    return json.loads(body.split('<script id="initial-events" type="application/json">', 1)[1].split("</script>", 1)[0])


def _assert_inline_session(page: str, session: str) -> None:
    assert "<iframe" not in page and "postMessage" not in page
    assert f'data-session-id="{session}"' in page
    for element_id in ("events", "composer", "tools-mode", "reply", "attachment-files", "context-ring", "live-state"):
        assert len(re.findall(rf'<[^>]+\sid="{element_id}"', page)) == 1
    assert f'data-slash-url="/api/commands?session_id={session}"' in page
    assert 'src="/app/slash_complete.js?v=' in page
    assert f"/ws/sessions/{session}?after=" in page


def _checkout(root: Path, origin: str | None = ORIGIN, default: str | None = "trunk") -> Path:
    root.mkdir(parents=True)
    git = ["git", "-C", str(root)]
    subprocess.run([*git, "init", "--quiet", "--initial-branch=scratch"], check=True)
    if origin:
        subprocess.run([*git, "remote", "add", "origin", origin], check=True)
    if default:
        subprocess.run([*git, "symbolic-ref", "refs/remotes/origin/HEAD", f"refs/remotes/origin/{default}"], check=True)
    return root.resolve()


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = Runtime()
    add_job(runtime.store, "demo-job", "Demo Job", "goal:contact-light/source")
    runtime.store.register_activation(
        activation_id="buer-001", job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking="Demo"
    )
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    question = asyncio.run(
        runtime.question(
            "demo-job", "Adapter contract", "Should it stay private?", details=DETAILS, idempotency_key="navigation"
        )
    )
    yield app_module, runtime, question
    runtime.store.db.close()


def test_home_lists_pending_questions_across_projects_under_the_prompt(console, tmp_path: Path) -> None:
    app, runtime, storm_question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "my_repo")))
    made = create_agent(store, task="Try the adapter", mode="implementer")
    owner = made["job_id"]
    session = "draft-runner"
    store.register_activation(
        activation_id=session, job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Try the adapter"
    )
    question = asyncio.run(
        runtime.question(owner, "Choose the <adapter>", "Which one?", details=DETAILS, session_id=session)
    )

    # Opening or dismissing a notification is not the same as answering its question.
    for notice in store.needs_attention():
        store.mark_notification_read(notice["id"])
    assert store.needs_attention() == []
    page = _get(app.index, "/", {"project": "arrdem/source"}).body.decode()
    start = page.index('<form class="composer-box new-composer drop-zone" id="composer">')
    section = page.index('<section class="pending-questions"')
    questions = page[section : page.index("</section>", section)]
    assert page.index("</form>", start) < section
    assert "data-slash-url=" not in page
    assert 'src="/app/slash_complete.js' not in page
    assert f'href="{made["url"]}?session={session}&amp;question={question}"' in questions
    assert f'href="/jobs/demo-job?session=buer-001&amp;question={storm_question}"' in questions
    assert "Choose the &lt;adapter&gt;" in questions and "Adapter contract" in questions
    # On a phone the questions are the page: the stage says so, each card names who asks and how long
    # it has waited, and the composer folds behind New session.
    assert '<section class="composer-stage has-waiting">' in page
    assert "2 agents are waiting on you" in questions
    assert questions.count('class="waiting-card"') == 2
    assert "Try the adapter · implementer" in questions
    assert "Demo Job · prime" in questions
    pending_rows = store.console_pending_questions()
    assert [(row["consultation_id"], row["session_class"]) for row in pending_rows] == [
        (question, "implementer"),
        (storm_question, "supervisor"),
    ]
    assert set(pending_rows[0]) == {
        "consultation_id",
        "job_id",
        "session_id",
        "title",
        "project",
        "job_title",
        "session_class",
        "decision_needed",
        "asked_at",
        "url",
    }
    assert "asked 1m ago" in questions
    assert '<button type="button" class="composer-reveal" aria-expanded="false">New session</button>' in questions

    for pending in (question, storm_question):
        response = _post(
            app.consultation_ignore,
            f"/api/consultations/{pending}/ignore",
            {"expected_revision": 1, "note": "No longer needed."},
            consultation_id=pending,
        )
        assert response.status_code == 200
    assert b"pending-questions-heading" not in _get(app.index, "/", {}).body


def _mailbox_control_request(page, action: str, note: str) -> dict:
    script = Path(__file__).with_name("mailbox_incident_controls.mjs")
    result = subprocess.run(
        [os.environ["FIRESTORM_TEST_NODE"], str(script), action, note],
        input=page.content,
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode()
    return json.loads(result.stdout)


@pytest.mark.parametrize("answer", ["reply", "option", "ignore"])
@pytest.mark.parametrize("historical_session", [False, True])
def test_mailbox_incident_resolves_without_runner_outbox(console, tmp_path, answer, historical_session):
    app, runtime, _ = console
    store = runtime.store
    add_job(store, "incident-job", "Mailbox incident", "goal:contact-light/source")
    if historical_session:
        store.register_activation(
            activation_id="gone", job_id="incident-job", role="supervisor", task_ref="goal", tasking="work"
        )
        store.set_session_status("gone", "archived")
    message_id = "deploy/123"
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    try:
        mailbox = dispatch.watches.mailbox
        mailbox.configure("incident-job", {})
        mailbox.configure("demo-job", {})
        mailbox.send("incident-job", "demo-job", {"message": "Deploy"}, id=message_id, ttl_seconds=1, now=0)
        asyncio.run(MailboxHost(mailbox, store, tmp_path).run_once(now=1))
        failed = mailbox.get(message_id)
        assert failed["state"] == "dead_lettered"
    finally:
        dispatch.db.close()

    assert store.job("incident-job")["state"] == "needs_owner"
    notice = next(n for n in store.needs_attention() if n["job_id"] == "incident-job")
    cid = notice["consultation_id"]
    client = TestClient(app.app, base_url="http://127.0.0.1:8765")
    page = client.get(notice["url"])
    assert page.status_code == 200 and "host-owned incident" in page.text
    assert re.fullmatch(r"[a-zA-Z0-9_-]+", cid)
    assert message_id in page.text
    assert json.loads(store.consultation_by_id(cid)["evidence_refs"]) == [f"actor_message:{message_id}"]
    assert store.mailbox_consultation(failed) == cid

    note = "Recorded and understood."
    api_url = f"/api/consultations/{quote(cid, safe='')}"
    assert client.get(api_url).json()["state"] == "awaiting_owner"
    url = f"{api_url}/{'ignore' if answer == 'ignore' else 'reply'}"
    if answer == "reply":
        body = {"expected_revision": 1, "idempotency_key": "incident-answer", "message": note}
    else:
        request = _mailbox_control_request(page, answer, note)
        assert request["url"] == url
        body = request["body"]
        assert body["expected_revision"] == 1
        if answer == "ignore":
            assert body["note"] == note
        else:
            assert body["option_id"] == "acknowledge"
            assert body["message"] == note and body["idempotency_key"]

    response = client.post(url, json=body)
    assert response.status_code == 200, response.text
    if answer != "ignore":
        repeated = client.post(url, json=body)
        assert repeated.status_code == 200 and repeated.json()["duplicate"]
        assert store.q.reply(idempotency_key=body["idempotency_key"]) is None
    assert store.consultation_by_id(cid)["state"] == ("ignored" if answer == "ignore" else "applied")
    assert store.job("incident-job")["state"] == "running"
    assert store.q.reply(idempotency_key=f"ignore:{cid}") is None
    assert not store.unread_question_notification(cid, 1)
    assert any(row["role"] == "owner" for row in store.consultation_messages(cid))


def test_legacy_slash_mailbox_incident_can_be_dismissed(console) -> None:
    app, runtime, _ = console
    store = runtime.store
    add_job(store, "incident-job", "Mailbox incident", "goal:contact-light/source")
    failed = {
        "id": "deploy/123#retry?",
        "from_actor": "incident-job",
        "to_actor": "demo-job",
        "correlation_id": "failure",
        "dead_letter_reason": "TTL expired",
    }
    # A deployment may already have committed this old-format ID before upgrading.
    cid = f"mailbox:{failed['id']}"
    with store.q.transaction(mode="IMMEDIATE") as tx:
        tx.open_consultation(
            id=cid,
            job_id="incident-job",
            session_id="",
            state="awaiting_owner",
            revision=1,
            title="Actor mailbox delivery failed",
            question=f"Message {failed['id']} failed",
            decision_needed="Dismiss the incident",
            understanding="Sender recovery failed",
            options="[]",
            unresolved_reason="No runner",
            evidence_refs=json.dumps([f"actor_message:{failed['id']}"]),
            blocked_scope="mailbox:failure",
            independent_work="[]",
            affected_assignments="[]",
        )
        tx.notify_owner_of_question(id=cid, consultation_id=cid, revision=1)
        tx.job_needs_owner(job_id="incident-job")
    assert store.mailbox_consultation(failed) == cid
    notice = next(n for n in store.needs_attention() if n["job_id"] == "incident-job")
    client = TestClient(app.app)
    settings = client.get("/jobs/incident-job/settings")
    assert settings.status_code == 200 and f'href="{notice["url"]}"' in settings.text
    page = client.get(notice["url"])
    assert page.status_code == 200
    request = _mailbox_control_request(page, "ignore", "Old incident resolved.")
    assert request["url"] == f"/api/consultations/{quote(cid, safe='')}/ignore"
    ignored = client.post(request["url"], json=request["body"])
    assert ignored.status_code == 200 and ignored.json()["question_state"] == "ignored"
    assert store.job("incident-job")["state"] == "running"
    assert not store.unread_question_notification(cid, 1)


def test_job_page_surfaces_directed_mailbox_pressure(console, tmp_path) -> None:
    app, runtime, _ = console
    runtime.driver_path = tmp_path / "dispatch.sqlite3"
    dispatch = DispatchStore(runtime.driver_path)
    try:
        mailbox = dispatch.watches.mailbox
        mailbox.configure("demo-job", {"max_queue_depth": 1})
        mailbox.configure("director", {})
        mailbox.send("director", "demo-job", {"message": "one"}, id="one", now=0)
        mailbox.send("director", "demo-job", {"message": "two"}, id="two", now=1)
        page = _get(app.job_view, "/jobs/demo-job", {}, job_id="demo-job")
        assert page.status_code == 200
        text = page.body.decode()
        assert "Directed actor mailboxes" in text
        assert "Correlation critical paths" in text
        assert "Parked inbound / outbound" in text
        assert "demo-job" in text and "1 / 0" in text
    finally:
        dispatch.db.close()


def test_session_and_consultation_links_redirect_to_the_job_pane(console) -> None:
    app, _runtime, question = console
    for page, expected in (
        (
            _get(app.session_view, "/sessions/buer-001", {"question": question}, session_id="buer-001"),
            f"/jobs/demo-job?{urlencode({'session': 'buer-001', 'question': question})}",
        ),
        (
            _get(app.session_view, "/sessions/buer-001", {}, session_id="buer-001"),
            "/jobs/demo-job?session=buer-001",
        ),
        (
            _get(app.consultation_view, f"/consultations/{question}", {}, consultation_id=question),
            f"/jobs/demo-job?{urlencode({'session': 'buer-001', 'question': question})}",
        ),
        (
            _get(app.session_view, "/sessions/buer-001", {"event": "7"}, session_id="buer-001"),
            "/jobs/demo-job?session=buer-001&event=7",
        ),
    ):
        assert page.status_code == 303 and page.headers["location"] == expected

    legacy = _get(app.session_view, "/sessions/buer-001", {"embed": "1", "question": question}, session_id="buer-001")
    assert legacy.status_code == 200 and f'"id": "{question}"'.encode() in legacy.body
    _assert_inline_session(legacy.body.decode(), "buer-001")

    # The canonical destination renders the same transcript and the JSON API still pages its events.
    page = _get(app.job_view, "/jobs/demo-job", {"session": "buer-001", "question": question}, job_id="demo-job")
    events = _get(app.session_events, "/api/sessions/buer-001/events", {}, session_id="buer-001")
    assert events.status_code == 200
    assert _initial_events(page) == _initial_events(legacy)
    assert any(event.get("consultation_id") == question for event in json.loads(events.body)["items"])


def test_archived_session_events_page_forward_from_cursor(console):
    app, runtime, _ = console
    store = runtime.store
    store.register_activation(
        activation_id="worker", job_id="demo-job", role="implementer", task_ref="test", tasking="Test worker"
    )
    saved = store.append("worker", "demo-job", "message_end", {"message": "Already rendered"})
    suffix = []
    for n in range(85):
        # Global event sequences can have gaps in an individual session.
        store.append("buer-001", "demo-job", "agent_settled", {})
        suffix.append(store.append("worker", "demo-job", "message_end", {"message": str(n)}))
    store.set_session_status("worker", "archived")

    def events(**query):
        return _get(app.session_events, "/api/sessions/worker/events", query, session_id="worker")

    first = events(after=str(saved["seq"]))
    assert first.status_code == 200
    page = json.loads(first.body)
    assert page == {"items": suffix[:80], "has_more": True}
    assert json.loads(events(after=str(page["items"][-1]["seq"])).body) == {"items": suffix[80:], "has_more": False}
    assert json.loads(events(after=str(suffix[-1]["seq"])).body) == {"items": [], "has_more": False}
    assert json.loads(events(after="0").body)["items"][0] == saved
    for query in ({"after": "-1"}, {"after": "abc"}, {"after": str(2**63)}, {"before": "1", "after": "0"}):
        assert events(**query).status_code == 400


@pytest.mark.parametrize(
    ("route", "tab", "body_marker"),
    [
        ("/jobs/{job_id}", "Overview", 'id="overview"'),
        ("/jobs/{job_id}", "Prime", 'id="chat-title"'),
        ("/events", "Events", "Event stream"),
        ("/jobs/{job_id}/effectiveness", "Effectiveness", "Spend by role"),
        ("/jobs/{job_id}/settings", "Settings", 'class="settings-links"'),
        ("/jobs/{job_id}/workflow", None, 'aria-label="Storm graph"'),
    ],
)
def test_storm_pages_share_the_shell_and_tabs(console, route, tab, body_marker) -> None:
    app, runtime, _question = console
    routes = {entry.path: entry.endpoint for entry in app.app.routes if hasattr(entry, "endpoint")}
    job_id = "demo-job"
    runtime.store.register_activation(
        activation_id="worker-001", job_id=job_id, role="mender", task_ref="span:1", tasking="Fix the adapter"
    )
    asyncio.run(
        runtime.question(
            job_id, "Adapter tests", "Which fixture?", details=DETAILS, session_id="worker-001",
            idempotency_key="worker-question",
        )
    )
    query = {"job_id": job_id} if tab == "Events" else {"session": "buer-001"} if tab == "Prime" else {}
    response = _get(routes[route], route.format(job_id=job_id), query, job_id=job_id)
    assert response.status_code == 200
    page = response.body.decode()
    assert '<body class="shell">' in page and '<aside class="sidebar"' in page
    assert re.search(r'href="/app/shell\.css\?v=[0-9a-f]{12}"', page)
    assert '<h1 class="masthead-title">Demo Job</h1>' in page
    assert 'class="masthead-brand"' not in page
    assert body_marker in page

    tabs = page.split('<nav class="masthead-nav storm-tabs"', 1)[1].split("</nav>", 1)[0]
    # The prime (buer-001) is a tab, linked by its agent where it has one (`head:<job>`, which
    # outlives a restart), else by its session as here.
    assert re.findall(r'<a href="([^"]+)"[^>]*>([^<]+)</a>', tabs) == [
        ("/jobs/demo-job", "Overview"),
        ("/jobs/demo-job?session=buer-001", "Prime"),
        ("/events?job_id=demo-job", "Events"),
        ("/jobs/demo-job/effectiveness", "Effectiveness"),
        ("/jobs/demo-job/settings", "Settings"),
    ]
    assert "·" not in tabs
    assert re.findall(r'aria-current="page">([^<]+)', tabs) == ([tab] if tab else [])
    sidebar = page.split('<aside class="sidebar"', 1)[1].split("</aside>", 1)[0]
    assert f'data-refresh="/api/sidebar?job={job_id}"' in sidebar
    assert f'href="/jobs/{job_id}" aria-current="page"' in sidebar
    # Every tab, the open storm included, draws its agents as the sidebar's own one-line rows: its prime
    # first, then its workers.
    assert 'id="active-list"' not in sidebar
    assert re.findall(rf'href="/jobs/{job_id}\?session=([\w-]+)"', sidebar)[:2] == ["buer-001", "worker-001"]
    # A worker that asked carries its own needs-you count, as the storm row carries the storm's.
    row = sidebar.split(f'href="/jobs/{job_id}?session=worker-001"', 1)[1].split("</a>", 1)[0]
    assert '<span class="agent-summary">Fix the adapter</span><span class="flow-attention" title="Needs you">1</span>' in row


@pytest.mark.parametrize(
    ("path", "current", "body_marker"),
    [
        ("/scoreboard", "Scoreboard", "Open pull requests"),
        ("/projects", "Projects", "Add a project"),
        ("/jobs", "Storms", "Job instances"),
        ("/events", "Events", "Event stream"),
        ("/archive", "Archive", "Search ended storms and chats"),
        ("/tanks", "Rooms", "Start a room"),
        ("/instance", "Instance", "Admission queue"),
    ],
)
def test_global_pages_share_the_sidebar_footer(console, path, current, body_marker) -> None:
    app, _runtime, _question = console
    view = next(route.endpoint for route in app.app.routes if route.path == path)
    response = _get(view, path, {})
    assert response.status_code == 200
    page = response.body.decode()
    assert '<body class="shell">' in page and '<aside class="sidebar"' in page
    assert 'class="masthead-brand"' not in page
    assert body_marker in page
    footer = page.split('<nav class="sidebar-foot-nav"', 1)[1].split("</nav>", 1)[0]
    assert re.findall(r'<a href="([^"]+)"[^>]*>([^<]+)</a>', footer) == [
        ("/scoreboard", "Scoreboard"),
        ("/projects", "Projects"),
        ("/jobs", "Storms"),
        ("/events", "Events"),
        ("/archive", "Archive"),
        ("/public/fishtank", "Fish tank"),
        ("/tanks", "Rooms"),
        ("/instance", "Instance"),
    ]
    assert re.findall(r'aria-current="page">([^<]+)', footer) == [current]


def test_storm_renders_the_session_inline_with_its_controls_for_the_gear(console) -> None:
    app, _runtime, _question = console
    page = _get(app.job_view, "/jobs/demo-job", {"session": "buer-001"}, job_id="demo-job").body.decode()
    header = page.split('<div class="chat-head">', 1)[1].split('<p id="close-chat-status"', 1)[0]
    # The chat's title alone over the log; its controls are gear sections: Details and the tool calls near the top,
    # Close chat last, far from the tap that opened the gear.
    controls_start = '<div class="chat-controls" data-page-control data-gear-order="20"'
    first = header.split(controls_start, 1)[1].split("</div>", 1)[0]
    assert 'aria-controls="drawer">Details</button>' in first and "close-chat" not in first
    end = header.split('<div class="chat-end" data-page-control data-gear-order="90"', 1)[1].split("</div>", 1)[0]
    assert '<button id="close-chat" class="chat-close gear-danger" type="button">Close chat</button>' in end
    tools_start = '<div class="chat-tools" data-page-control data-gear-order="20" data-gear-title="Tool calls">'
    tools = header.split(tools_start, 1)[1]
    assert re.findall(r'data-mode="(\w+)" aria-pressed="(\w+)">', tools.split("</div>", 1)[0]) == [
        ("hidden", "false"), ("count", "true"), ("shown", "false"),
    ]
    assert "<select" not in tools.split("</div>", 1)[0]
    assert "assignment-link" not in page and ">Assignment</a>" not in header
    _assert_inline_session(page, "buer-001")
    overview = _get(app.job_view, "/jobs/demo-job", {}, job_id="demo-job").body
    assert b'<div id="overview" class="overview">' in overview
    assert b'id="session-pane"' not in overview and b"<iframe" not in overview


@pytest.mark.parametrize(
    ("name", "browser_mime", "stored_mime"),
    [
        ("Notes.MD", "", "text/markdown"),
        ("Notes.MD", "application/octet-stream", "text/markdown"),
        ("Notes.MD", "text/markdown", "text/markdown"),
        ("notes.yaml", "application/yaml", "text/plain"),
    ],
)
def test_text_upload_is_downloadable_from_the_transcript(console, name: str, browser_mime: str, stored_mime: str) -> None:
    app, runtime, _question = console
    content = "# Scratch notes\nA UTF-8 example: café\n".encode()
    path = "/api/sessions/buer-001/messages"
    response = _post(
        app.send_message,
        path,
        {
            "message": "",
            "idempotency_key": "notes",
            "attachments": [{"name": name, "mime_type": browser_mime, "data": base64.b64encode(content).decode()}],
        },
        session_id="buer-001",
    )
    assert response.status_code == 200
    page = _get(app.session_view, "/sessions/buer-001", {"embed": "1"}, session_id="buer-001")
    assert b'accept="image/png,image/jpeg,image/webp,image/gif,.txt,' in page.body
    assert b".csv,.md,.markdown" in page.body
    assert b"link.download=item.name" in page.body
    turn = next(event for event in _initial_events(page) if event["type"] == "message_end")
    (attachment,) = turn["attachments"]
    assert turn["message"] == "" and attachment["name"] == name
    assert attachment["mime_type"] == stored_mime and attachment["id"].endswith(Path(name).suffix.lower())
    row = runtime.store.artifact(attachment["id"])
    assert Path(row["path"]).read_bytes() == content
    assert b"Scratch notes" not in page.body
    download = _get(app.artifact, attachment["url"], {}, artifact_id=attachment["id"])
    assert download.headers["content-type"].startswith(stored_mime)
    assert download.headers["content-disposition"] == "attachment"
    assert Path(download.path).read_bytes() == content


@pytest.mark.parametrize(
    ("content", "error"),
    [(b"invalid\xff", "valid UTF-8"), (b"binary\x00", "not binary data"), (b"x" * ((16 << 20) + 1), "16 MiB")],
)
def test_bad_text_uploads_are_rejected_without_saving_an_artifact(console, content: bytes, error: str) -> None:
    app, runtime, _question = console
    response = _post(
        app.send_message,
        "/api/sessions/buer-001/messages",
        {
            "message": "Read this",
            "idempotency_key": "bad-notes",
            "attachments": [
                {"name": "notes.md", "mime_type": "text/markdown", "data": base64.b64encode(content).decode()}
            ],
        },
        session_id="buer-001",
    )
    assert response.status_code == 409 and error in json.loads(response.body)["error"]
    assert not any(runtime.store.artifact_root.iterdir())



def _viewer_session(console, tmp_path: Path) -> tuple[Any, Any, Path]:
    """A session whose runner started in a working directory with a few files, and a secret just outside it."""
    app, runtime, _question = console
    work = tmp_path / "work"
    (work / "src").mkdir(parents=True)
    (work / "notes.md").write_text("# Plan\n\n- split the shard\n")
    (work / "src" / "app.py").write_text("def route():\n    return 1\n")
    (work / "big.log").write_bytes(b"E   assert response.status == 200\n" * 40000)
    (work / "shot.png").write_bytes(b"\x89PNG\r\n\x1a\nimage")
    (work / "blob.bin").write_bytes(b"\x00\x01\x02binary")
    (tmp_path / "secret.txt").write_text("not the session's")
    (work / "escape").symlink_to(tmp_path / "secret.txt")
    runtime.store.register_activation(
        activation_id="viewer-001", job_id="demo-job", role="implementer", task_ref="goal:demo-job", tasking="Read"
    )
    runtime.store.append("viewer-001", "demo-job", "runner_started", {"cwd": str(work)})
    return app, runtime, work


def test_the_file_viewer_reads_what_the_agent_named_from_its_working_directory(console, tmp_path: Path) -> None:
    app, _runtime, work = _viewer_session(console, tmp_path)

    def view(path: str):
        return _get(app.session_file, "/api/sessions/viewer-001/files", {"path": path}, session_id="viewer-001")

    def shown(path: str) -> dict:
        return json.loads(view(path).body)

    assert shown("notes.md") | {"url": None} == {
        "path": "notes.md",
        "name": "notes.md",
        "size": 26,
        "kind": "markdown",
        "language": None,
        "text": "# Plan\n\n- split the shard\n",
        "truncated": False,
        "url": None,
    }
    assert shown("notes.md")["url"] == "/api/sessions/viewer-001/files/raw?path=notes.md"
    assert (shown("src/app.py")["kind"], shown("src/app.py")["language"]) == ("code", "python")
    absolute = shown(str(work / "src" / "app.py"))
    assert absolute["text"] == "def route():\n    return 1\n", "an absolute path inside it too"
    big = shown("big.log")
    assert big["truncated"] is True and len(big["text"].encode()) <= 1 << 20 and big["size"] == 34 * 40000
    assert shown("shot.png")["kind"] == "image"
    assert shown("blob.bin")["kind"] == "binary"
    assert shown("src")["kind"] == "directory" and shown("src")["entries"] == ["app.py"]
    assert shown(".")["entries"][:1] == ["src/"], "directories first"
    # Nothing past the session's own files: not by "../", not by an absolute path, not through a link.
    for outside in ("../secret.txt", str(tmp_path / "secret.txt"), "escape", "missing.md", ""):
        response = view(outside)
        assert response.status_code == 404, outside
        assert "secret" not in response.body.decode().replace("secret.txt", "")


def test_the_file_viewer_serves_files_so_they_cannot_run_as_pages(console, tmp_path: Path) -> None:
    app, _runtime, _work = _viewer_session(console, tmp_path)

    def raw(path: str):
        return _get(app.session_file_raw, "/api/sessions/viewer-001/files/raw", {"path": path}, session_id="viewer-001")

    image = raw("shot.png")
    assert image.headers["content-type"] == "image/png" and image.headers["content-disposition"] == "inline"
    text = raw("notes.md")
    assert text.headers["content-type"] == "application/octet-stream"
    assert text.headers["content-disposition"] == "attachment"
    for response in (image, text):
        assert response.headers["x-content-type-options"] == "nosniff"
        assert response.headers["content-security-policy"].startswith("sandbox")
    assert raw("../secret.txt").status_code == 404


def test_the_file_viewer_opens_an_attachment_only_in_its_own_session(console, tmp_path: Path) -> None:
    app, runtime, _work = _viewer_session(console, tmp_path)
    notes = b"Scratch notes for the shard\n"
    upload = {"name": "notes.md", "mime_type": "", "data": base64.b64encode(notes).decode()}
    (saved,) = runtime._save_uploads("viewer-001", [upload])

    def view(session: str, artifact: str):
        query = {"artifact": artifact}
        return _get(app.session_file, f"/api/sessions/{session}/files", query, session_id=session)

    opened = json.loads(view("viewer-001", saved["id"]).body)
    assert (opened["kind"], opened["path"], opened["text"]) == ("markdown", "notes.md", notes.decode())
    assert view("buer-001", saved["id"]).status_code == 404, "another session's attachment"
    assert view("viewer-001", "0" * 64 + ".md").status_code == 404

@pytest.mark.parametrize("canonical", [False, True], ids=["same-path", "canonical"])
def test_the_file_viewer_reads_a_review_slot_only_while_the_ledger_shows_it_held(
    console, tmp_path: Path, canonical: bool
) -> None:
    """A review slot is checked out afresh for the next review before that review's runner is seen: the last review's
    transcript must not show the new copy, at any point after it let the slot go."""
    app, runtime, _question = console
    slot = tmp_path / "checkout" / "slots" / "0"
    slot.mkdir(parents=True)
    (slot / "notes.md").write_text("# Review A's notes\n")
    outside = slot.parent / "outside.md"
    outside.write_text("outside the slot")
    (slot / "outside-link.md").symlink_to(outside)
    runtime.driver_path = tmp_path / "dispatch.sqlite3"
    ledger = ResourceAudit(DispatchStore(runtime.driver_path).watches, "demo-job")
    now = datetime.now(UTC)
    for activation_id in ("review-a", "review-b"):
        runtime.store.register_activation(
            activation_id=activation_id, job_id="demo-job", role="implementer", task_ref="pr:7@abc", tasking="Review"
        )
    ledger.record("review-a", WORKSPACE, str(slot), "acquire", now)
    start = {"cwd": str(slot), **({"pi_cwd": "/workspace"} if canonical else {})}
    runtime.store.append("review-a", "demo-job", "runner_started", start)

    def view(session: str, path: str, route: Any = None):
        route = route or app.session_file
        url = f"/api/sessions/{session}/files" + ("/raw" if route is app.session_file_raw else "")
        return _get(route, url, {"path": path}, session_id=session)

    paths = ["notes.md", str(slot / "notes.md")]
    if canonical:
        paths += ["/workspace/notes.md", "//workspace/notes.md"]
    for path in paths:
        assert json.loads(view("review-a", path).body)["text"] == "# Review A's notes\n", "while it holds the slot"
        assert view("review-a", path, app.session_file_raw).status_code == 200
    for route in (app.session_file, app.session_file_raw):
        assert view("review-a", "outside-link.md", route).status_code == 404
        if canonical:
            assert view("review-a", "/workspace/outside-link.md", route).status_code == 404
            assert view("review-a", "/workspace/../outside.md", route).status_code == 404
    # Production order: A stops and lets the slot go, B's head is checked out, and only then is B's runner seen.
    ledger.record("review-a", WORKSPACE, str(slot), "release", now)
    (slot / "notes.md").write_text("# Review B's notes\n")
    for route in (app.session_file, app.session_file_raw):
        for path in paths:
            refused = view("review-a", path, route)
            assert refused.status_code == 404, (route.__name__, path)
            assert b"Review B" not in refused.body
    ledger.record("review-b", WORKSPACE, str(slot), "acquire", now)
    runtime.store.append("review-b", "demo-job", "runner_started", start)
    for path in paths:
        assert json.loads(view("review-b", path).body)["text"] == "# Review B's notes\n"
        assert view("review-a", path).status_code == 404


def test_the_file_viewer_keeps_a_chats_worktree_until_another_storm_starts_there(console, tmp_path: Path) -> None:
    """A chat that wakes starts a new session in its own worktree: its earlier messages' files still open."""
    app, runtime, work = _viewer_session(console, tmp_path)

    def view(session: str, path: str):
        return _get(app.session_file, f"/api/sessions/{session}/files", {"path": path}, session_id=session)

    runtime.store.register_activation(
        activation_id="viewer-002", job_id="demo-job", role="implementer", task_ref="goal:demo-job", tasking="Woken"
    )
    runtime.store.append("viewer-002", "demo-job", "runner_started", {"cwd": str(work)})
    assert view("viewer-001", "notes.md").status_code == 200, "the same chat, woken"
    runtime.store.register_activation(
        activation_id="stranger-001", job_id="other-job", role="implementer", task_ref="goal:other-job", tasking="X"
    )
    runtime.store.append("stranger-001", "other-job", "runner_started", {"cwd": str(work)})
    (work / "notes.md").write_text("# Another storm's notes\n")
    for path in ("notes.md", str(work / "notes.md")):
        refused = view("viewer-001", path)
        assert refused.status_code == 404 and b"Another storm" not in refused.body, path


def test_the_file_viewer_reads_relative_paths_from_pis_own_directory(console, tmp_path: Path) -> None:
    """A read-only sandbox runs Pi in a private directory, with the checkout mounted beside it."""
    app, runtime, _question = console
    checkout, private = tmp_path / "checkout", tmp_path / "control-cwd"
    for directory, text in ((checkout, "the checkout's"), (private, "Pi's own")):
        directory.mkdir()
        (directory / "notes.md").write_text(text)
    runtime.store.register_activation(
        activation_id="viewer-003", job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking="Read"
    )
    runtime.store.append("viewer-003", "demo-job", "runner_started", {"cwd": str(checkout), "pi_cwd": str(private)})

    def shown(path: str) -> dict:
        query = {"path": path}
        return json.loads(_get(app.session_file, "/api/sessions/viewer-003/files", query, session_id="viewer-003").body)

    assert shown("notes.md")["text"] == "Pi's own"
    assert shown(str(checkout / "notes.md"))["text"] == "the checkout's", "the checkout it reads is a root too"


def test_the_file_viewer_opens_attachments_a_session_received(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rows are keyed by content and name their first uploader: delivery, not that row, says who may open one."""
    app, runtime, _work = _viewer_session(console, tmp_path)
    for activation_id, job_id in (("second-001", "demo-job"), ("third-001", "other-job"), ("fourth-001", "other-job")):
        runtime.store.register_activation(
            activation_id=activation_id, job_id=job_id, role="implementer", task_ref=f"goal:{job_id}", tasking="Chat"
        )

    def view(session: str, artifact: str):
        query = {"artifact": artifact}
        return _get(app.session_file, f"/api/sessions/{session}/files", query, session_id=session)

    # A landing page records its opening attachments under the chat. Two chats opened with the same brief: one artifact
    # row (the first chat's), two deliveries. Neither delivery is a session message or a journaled event.
    runtime.store.add_project(path=str(_checkout(tmp_path / "brief_repo", default="trunk")))
    monkeypatch.setattr(runtime.pi_models, "available", _async_value([{"provider": "openai", "model": "gpt-6.2-sol"}]))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    brief = {"name": "brief.md", "mime_type": "", "data": base64.b64encode(b"brief").decode()}
    chats = []
    for task in ("Read the brief", "Read it too"):
        made = _post(
            routes["/api/agents"], "/api/agents", {"task": task, "project": "arrdem/source", "attachments": [brief]}
        )
        assert made.status_code == 200, made.body
        chats.append(json.loads(made.body)["job_id"])
    (opening,) = job_settings(runtime.store, chats[1]).attachments
    assert runtime.store.artifact(opening["id"])["session_id"] == chats[0], "one row, the first chat's"
    for index, job_id in enumerate(chats):
        runtime.store.register_activation(
            activation_id=f"opened-{index}",
            job_id=job_id,
            role="implementer",
            task_ref=f"goal:{job_id}",
            tasking="Chat",
        )
    assert view("opened-0", opening["id"]).status_code == 200
    assert view("opened-1", opening["id"]).status_code == 200, "the second chat opened with it too"
    assert view("third-001", opening["id"]).status_code == 404, "a chat that never received it"

    # The same file attached again elsewhere: one row, its first uploader's.
    notes = {"name": "notes.md", "mime_type": "", "data": base64.b64encode(b"shared notes").decode()}
    (first,) = runtime._save_uploads("viewer-001", [notes])
    (again,) = runtime._save_uploads("third-001", [notes])
    assert first["id"] == again["id"] and runtime.store.artifact(first["id"])["session_id"] == "viewer-001"
    sent = {"message": "look", "status": "queued", "attachments": json.dumps([again])}
    runtime.store.q.insert_session_message(idempotency_key="k-third", session_id="third-001", **sent)
    turn = {"message": {"role": "user", "content": "look"}, "attachments": [again]}
    runtime.store.append("second-001", "demo-job", "message_end", turn)
    assert view("viewer-001", first["id"]).status_code == 200, "its uploader"
    assert view("third-001", first["id"]).status_code == 200, "sent it in a message"
    assert view("second-001", first["id"]).status_code == 200, "received it in a turn"
    assert view("fourth-001", first["id"]).status_code == 404, "never received it"


def test_a_text_file_of_megabytes_is_a_legitimate_upload(console) -> None:
    """A log of several MiB, over the old 512 KiB cap and up to 16 MiB, is saved as an attachment like any other."""
    app, runtime, _question = console
    log = b"E   assert response.status == 200\n" * ((3 << 20) // 34)
    (saved,) = runtime._save_uploads(
        "buer-001", [{"name": "ci.log", "mime_type": "", "data": base64.b64encode(log).decode()}]
    )
    assert saved["size"] == len(log) and saved["mime_type"] == "text/plain"
    assert (runtime.store.artifact_root / saved["id"]).read_bytes() == log


def _batch(*sizes: int, start: int = 0) -> list[dict[str, str]]:
    """Text files of these sizes, as the composer sends them: base64, in the message's JSON."""
    return [
        {"name": f"part{i}.log", "mime_type": "", "data": base64.b64encode(bytes([97 + i]) * size).decode()}
        for i, size in enumerate(sizes, start)
    ]


def test_a_text_only_chat_is_refused_text_it_could_not_read_before_anything_is_queued(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Text over INLINE_TEXT_BYTES reaches the agent as a file to read, and a text-only chat has no tool to read one."""
    app, runtime, _question = console
    runtime.store.add_project(path=str(_checkout(tmp_path / "text_only_repo", default="trunk")))
    monkeypatch.setattr(runtime.pi_models, "available", _async_value([{"provider": "openai", "model": "gpt-6.2-sol"}]))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    big, small = _batch(INLINE_TEXT_BYTES + 1), _batch(10 << 10, start=1)
    unreadable = f"text over {INLINE_TEXT_BYTES >> 10} KiB is given to the agent as a file to read"

    def start(attachments: list[dict[str, str]]):
        body = {"task": "Summarize", "mode": TEXT_ONLY_MODE, "project": "arrdem/source", "attachments": attachments}
        return _post(routes["/api/agents"], "/api/agents", body)

    jobs = {job["id"] for job in runtime.store.jobs(include_conversations=True)}
    refused = start(big)
    assert refused.status_code == 409 and unreadable in json.loads(refused.body)["error"]
    assert {job["id"] for job in runtime.store.jobs(include_conversations=True)} == jobs, "no chat registered"
    assert not any(runtime.store.artifact_root.glob("*.log")), "and no file kept"
    opened = start(small)
    assert opened.status_code == 200, opened.body
    job_id = json.loads(opened.body)["job_id"]

    runtime.store.register_activation(
        activation_id="text-only-001", job_id=job_id, role="implementer", task_ref=f"goal:{job_id}", tasking="Chat"
    )

    def send(key: str, attachments: list[dict[str, str]]):
        body = {"message": "and this", "idempotency_key": key, "attachments": attachments}
        return _post(app.send_message, "/api/sessions/text-only-001/messages", body, session_id="text-only-001")

    followed = send("big", big)
    assert followed.status_code == 409 and unreadable in json.loads(followed.body)["error"]
    assert runtime.store.q.session_message(idempotency_key="big") is None, "not queued"
    assert send("small", small).status_code == 200


def test_a_full_batch_of_files_fits_both_upload_routes_and_the_ingress(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What the composer accepts (16 MiB of files together: session_tool_count.mjs holds its picker to it) both routes
    take. (The ingress's own limit, 32m, is above MAX_REQUEST_BYTES; that is checked by hand, not here.)"""
    app, runtime, _question = console
    wire = 4 * -(-MAX_BATCH_BYTES // 3) + (64 << 10)  # base64, and room for the message and the JSON around it
    assert MAX_BATCH_BYTES == 16 << 20 and wire <= MAX_REQUEST_BYTES

    full, over = _batch(8 << 20, 8 << 20), _batch(8 << 20, (8 << 20) + 1, start=2)
    sent = _post(
        app.send_message,
        "/api/sessions/buer-001/messages",
        {"message": "both logs", "idempotency_key": "full", "attachments": full},
        session_id="buer-001",
    )
    assert sent.status_code == 200, sent.body
    refused = _post(
        app.send_message,
        "/api/sessions/buer-001/messages",
        {"message": "too much", "idempotency_key": "over", "attachments": over},
        session_id="buer-001",
    )
    assert (refused.status_code, json.loads(refused.body)["error"]) == (
        409,
        "one message's attachments must be at most 16 MiB together",
    )
    kept = {path.name for path in runtime.store.artifact_root.iterdir()}
    assert not any(name.startswith(hashlib.sha256(b"c" * (8 << 20)).hexdigest()) for name in kept), "none of it kept"

    runtime.store.add_project(path=str(_checkout(tmp_path / "batch_repo", default="trunk")))
    monkeypatch.setattr(runtime.pi_models, "available", _async_value([{"provider": "openai", "model": "gpt-6.2-sol"}]))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    opened = _post(
        routes["/api/agents"], "/api/agents", {"task": "Read both", "project": "arrdem/source", "attachments": full}
    )
    assert opened.status_code == 200, opened.body
    assert len(job_settings(runtime.store, json.loads(opened.body)["job_id"]).attachments) == 2
    body = {"task": "Too much", "project": "arrdem/source", "attachments": over}
    assert _post(routes["/api/agents"], "/api/agents", body).status_code == 409

def test_event_and_question_links_point_read_old_entries_and_ignore_foreign_events(console) -> None:
    app, runtime, question = console
    asked = [
        event["seq"]
        for event in runtime.store.console_events_page("buer-001")["items"]
        if event.get("type") == "consultation" and event.get("consultation_id") == question
    ][0]
    asyncio.run(runtime.emit("buer-001", "delivery", status="linked"))
    linked = runtime.store.console_events_page("buer-001", limit=1)["items"][-1]["seq"]
    for _ in range(90):
        asyncio.run(runtime.emit("buer-001", "delivery", status="received"))

    newest = _initial_events(_get(app.session_view, "/sessions/buer-001", {"embed": "1"}, session_id="buer-001"))
    assert linked not in {event["seq"] for event in newest}
    for query, target in (
        ({"embed": "1", "event": str(linked)}, linked),
        ({"embed": "1", "question": question}, asked),
    ):
        page = _get(app.session_view, "/sessions/buer-001", query, session_id="buer-001")
        assert _initial_events(page)[-1]["seq"] == target and f"focusEvent={target};".encode() in page.body

    runtime.store.register_activation(
        activation_id="stolas-001", job_id="demo-job", role="mender", task_ref="span:1", tasking="Other"
    )
    asyncio.run(runtime.emit("stolas-001", "delivery", status="elsewhere"))
    other = runtime.store.console_events_page("stolas-001", limit=1)["items"][-1]["seq"]
    page = _get(app.session_view, "/sessions/buer-001", {"embed": "1", "event": str(other)}, session_id="buer-001")
    assert b"focusEvent=null;" in page.body and other not in {event["seq"] for event in _initial_events(page)}


def _history_deltas(store: Store, count: int) -> int:
    payload = json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "x"}})
    with store.db:
        for _ in range(count):
            seq = store.q.insert_event(job_id="demo-job", session_id="buer-001", kind="message_update", body=payload)
    return seq


def test_transcript_history_crosses_streamed_deltas_in_one_request(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    earlier = store.append("buer-001", "demo-job", "message_end", {"message": {"role": "user", "content": "Earlier"}})
    _history_deltas(store, 1_601)
    newer = store.append("buer-001", "demo-job", "message_end", {"message": {"role": "assistant", "content": "Newer"}})
    for _ in range(30):
        # These aren't streaming deltas, but appendEvent still discards them.
        store.append("buer-001", "demo-job", "message_start", {"message": {"role": "assistant"}})
    latest = _history_deltas(store, 800)

    with TestClient(Starlette(routes=app.app.routes)) as client:
        path = "/api/sessions/buer-001/events"
        response = client.get(path, params={"before": newer["seq"]})
        assert response.status_code == 200
        previous = response.json()
        assert previous["items"][-1] == earlier
        assert previous["next_before"] is None
        assert previous["has_earlier"] is False

        initial = client.get(path).json()
        assert initial["latest_seq"] == latest
        assert [item["seq"] for item in initial["items"][-2:]] == [earlier["seq"], newer["seq"]]

    page = _get(app.session_view, "/sessions/buer-001", {"embed": "1"}, session_id="buer-001")
    assert _initial_events(page) == initial["items"]
    assert b"let oldest=null" in page.body



def _pending_sends(page: str) -> list[dict]:
    """The director's messages a page draws as pending when it opens (session_pane.html's queued_sends)."""
    return json.loads(re.search(r"for\(const queued of (\[.*?\])\)\{", page).group(1))

def test_delivery_progress_is_a_ghosted_message_not_a_log_row(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.register_activation(
        activation_id="noted", job_id="demo-job", role="implementer", task_ref="goal:demo-job", tasking="Notes"
    )
    for status in ("queued", "sending", "saved", "accepted", "observed", "rejected", "uncertain"):
        store.append("noted", "demo-job", "delivery", {"status": status, "detail": status})
    shown = [event["status"] for event in store.console_events_page("noted")["items"]]
    assert shown == ["rejected", "uncertain"]

    store.q.insert_session_message(
        idempotency_key="held", session_id="noted", message="later", status="queued", attachments="[]"
    )
    store.db.commit()
    page = _get(app.session_view, "/sessions/noted", {"embed": "1"}, session_id="noted").body.decode()
    # Re-ghosted by its own key, so Pi's copy settles it even if it has no text to match.
    assert _pending_sends(page) == [{"key": "held", "text": "later", "status": "queued"}]


def test_transcript_history_cursors_preserve_every_displayable_event(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    # Use a separate session to get an exact ledger of entries, with foreign sequence gaps.
    store.register_activation(
        activation_id="paged", job_id="demo-job", role="implementer", task_ref="goal:demo-job", tasking="Pages"
    )
    store.append("paged", "demo-job", "tool_execution_update", {})
    expected = []
    examples = (
        ("message_end", {"message": {"role": "assistant", "content": [{"type": "toolCall", "name": "read"}]}}),
        ("consultation", {"state": "expired"}),
        ("lead_disposition", {"summary": "Reviewed"}),
        ("delivery", {"status": "delivered"}),
        ("firestorm_notice", {"message": "An update"}),
        ("budget_limit_reached", {}),
        ("budget_policy_replaced", {}),
        ("tool_execution_start", {"toolCallId": "call", "toolName": "read"}),
        ("tool_execution_end", {"toolCallId": "call", "result": "x" * 70_000}),
    )
    for kind, payload in examples * 8:
        expected.append(store.append("paged", "demo-job", kind, payload)["seq"])
        store.append("paged", "demo-job", "firestorm_notice_echo", {})
        store.append("paged", "demo-job", "message_end", {"message": {"role": "assistant", "content": []}})
        store.append(
            "paged",
            "demo-job",
            "message_end",
            {"message": {"role": "custom", "customType": "firestorm_notice", "content": "echo"}},
        )
        store.append("buer-001", "demo-job", "delivery", {})

    with TestClient(Starlette(routes=app.app.routes)) as client:
        path = "/api/sessions/paged/events"
        before = expected[-1] + 20
        seen = []
        for size in (25, 25, 22):
            response = client.get(path, params={"before": before})
            assert response.status_code == 200
            page = response.json()
            assert len(page["items"]) == size
            assert page["has_earlier"] == (size == 25)
            assert {item["type"] for item in page["items"]} >= {"message_end", "large_event", "tool_execution_start"}
            seqs = [item["seq"] for item in page["items"]]
            assert seqs == sorted(seqs) and seqs[-1] < before
            if page["has_earlier"]:
                assert 0 < page["next_before"] < seqs[0]
            else:
                assert page["next_before"] is None
            seen[:0] = seqs
            before = page["next_before"]

    assert seen == expected


def test_transcript_history_scan_cap_returns_an_advancing_cursor_even_for_an_empty_window(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    earlier = store.append("buer-001", "demo-job", "message_end", {"message": {"role": "user", "content": "Earlier"}})
    cap_end = _history_deltas(store, HISTORY_SCAN_CAP)
    path = "/api/sessions/buer-001/events"
    with TestClient(Starlette(routes=app.app.routes)) as client:
        page = client.get(path).json()
        assert page == {"items": [], "has_earlier": True, "next_before": earlier["seq"] + 1, "latest_seq": cap_end}
        prior = client.get(path, params={"before": page["next_before"]}).json()
        assert prior["items"][-1] == earlier
        assert prior["has_earlier"] is False

    initial = _get(app.session_view, "/sessions/buer-001", {"embed": "1"}, session_id="buer-001")
    assert _initial_events(initial) == []
    assert f"let oldest={page['next_before']}".encode() in initial.body


def test_agent_name_resolution_opens_newest_activation_or_the_one_holding_event(console) -> None:
    app, runtime, _question = console

    def named(activation_id: str, started: str) -> int:
        runtime.store.register_activation(
            activation_id=activation_id, job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking="Coord"
        )
        runtime.store.db.execute("UPDATE agent_session SET started_at=? WHERE id=?", (started, activation_id))
        runtime.store.db.commit()
        runtime.store.append_runner_event(
            activation_id,
            {
                "activation_id": activation_id,
                "sequence": 1,
                "type": "agent_named",
                "name": "head:demo-job",
                "source": "firestorm",
                "agent_id": "head:demo-job",
            },
        )
        return runtime.store.console_events_page(activation_id, limit=1)["items"][-1]["seq"]

    older = named("sv-a-9", "2026-11-28 20:00:00")
    named("sv-a-10", "2026-11-28 21:00:00")
    assert runtime.store.resolve_session("demo-job", "head:demo-job") == "sv-a-10"
    assert runtime.store.resolve_session("demo-job", "head:demo-job", event=older) == "sv-a-9"
    assert runtime.store.resolve_session("demo-job", "sv-a-9") == "sv-a-9"
    assert runtime.store.resolve_session("demo-job", "nobody") is None
    page = _get(app.job_view, "/jobs/demo-job", {"session": "head:demo-job", "event": str(older)}, job_id="demo-job")
    assert b'data-session-id="sv-a-9"' in page.body
    assert _initial_events(page)[-1]["seq"] == older
    assert b'id="fork-storm"' in page.body
    assert b'/fork`' in page.body


def test_working_refs_and_navigation_activity_summary() -> None:
    tracked = {
        "tracked": [
            {"ref": "arrdem/goal-work", "state": "tracked"},
            {"ref": "trunk", "state": "tracked"},
            {"ref": "arrdem/old", "state": "untracked"},
        ]
    }
    assert working_refs(tracked, ["trunk"]) == (["arrdem/goal-work"], ["trunk"])
    assert working_refs({"tracked": [{"ref": "trunk", "state": "tracked"}]}, ["trunk"]) == (["trunk"], [])

    store = SimpleNamespace(
        jobs=lambda: [
            {"id": "sv-live", "title": "Live", "tracker": "goal:o/r", "state": "running"},
            {"id": "sv-asks", "title": "Asks", "tracker": "goal:o/r", "state": "running"},
            {"id": "sv-idle", "title": "Idle", "tracker": "goal:o/r", "state": "idle"},
            {"id": "sv-done", "title": "Done", "tracker": "goal:o/r", "state": "finished"},
        ],
        console_sessions=lambda job: (
            [
                {"id": "a", "status": "running", "session_class": "supervisor", "display_name": "a", "started_at": "t"},
                {"id": "b", "status": "running", "session_class": "mender", "display_name": "b", "started_at": "t"},
            ]
            if job == "sv-live"
            else []
        ),
        session_activity=lambda session, _status, *, include_since: (
            {"phase": "idle", "label": "Idle"} if session == "a" else {"phase": "tool", "label": "Running bash"}
        ),
        needs_attention=lambda: [{"job_id": "sv-asks"}],
        cross_job_authorities=set,
        projects=list,
        conversations=list,
    )
    [project] = navigation(store, job_id="sv-done")["projects"]
    flows = {flow["id"]: flow for flow in project["flows"]}
    assert {k: (f["activity"], f["active"]) for k, f in flows.items()} == {
        "sv-live": ("2 live", True),
        "sv-asks": ("needs you", True),
        "sv-idle": ("idle", False),
        "sv-done": ("finished", True),
    }
    assert project["inactive"] == 1
    assert flows["sv-live"]["badge"]["label"] == "1 working · 1 live & idle"
    # The rows under the storm are its agents, its prime (a) first, though its worker (b) sorts before it by role.
    # Its prime's row carries the prime's pennant; a worker's, nothing.
    assert [(row["id"], row["role"], row["glyph"], row["badge"]["phase"]) for row in flows["sv-live"]["agents"]] == [
        ("a", "prime", "prime", "idle"),
        ("b", "mender", None, "tool"),
    ]
    assert flows["sv-idle"]["badge"] is None  # An idle job without any live agent is not "Live & idle".


@pytest.mark.parametrize("state", ["stopped", "done", "archived"])
def test_terminal_storm_badge_stays_inactive_while_the_runner_drains(console, state) -> None:
    app, runtime, _question = console
    store = runtime.store
    add_job(store, "sv-ended", "Ended", "goal:o/r")
    store.register_activation(activation_id="ending", job_id="sv-ended", role="mender", task_ref="pr:1", tasking="Fix")
    store.set_job_state("sv-ended", state)
    project = next(project for project in navigation(store)["projects"] if project["name"] == "o/r")
    [flow] = project["flows"]
    assert flow["activity"] == state and flow["badge"] is None
    assert not flow["active"] and not flow["agents"] and project["live"] == 0
    assert flow["has_live_sessions"]  # Archiving must still be gated on the actual live runners.
    # Ended, it is the archive's, not the sidebar's: not even behind "Show inactive", which is for hibernated work.
    assert project["entries"] == [] and project["inactive"] == 0
    assert "sv-ended" not in _get(app.sidebar_fragment, "/api/sidebar", {}).body.decode()
    # But for the storm open: the sidebar keeps the director's place, and its row says how it ended.
    opened = next(project for project in navigation(store, job_id="sv-ended")["projects"] if project["name"] == "o/r")
    assert [entry["id"] for entry in opened["entries"]] == ["sv-ended"]
    page = _get(app.sidebar_fragment, "/api/sidebar", {"job": "sv-ended"}).body.decode()
    assert f'activity-{state}" data-connected="false" title="Goals · {state}">{state}</span>' in page


@pytest.mark.parametrize(
    ("origin", "forge", "name"),
    [
        ("ssh://forgejo@git.tirefireind.us/arrdem/source.git", "https://git.tirefireind.us", "arrdem/source"),
        ("ssh://git@git.example.com:2222/team/tool", "https://git.example.com", "team/tool"),
        ("git@github.com:owner/repo.git", "https://github.com", "owner/repo"),
        ("https://git.example.com/owner/repo.git", "https://git.example.com", "owner/repo"),
        ("http://127.0.0.1:3000/owner/repo", "http://127.0.0.1:3000", "owner/repo"),
    ],
)
def test_forge_of_parses_origin_urls(origin, forge, name) -> None:
    assert forge_of(origin) == (forge, name)


def test_project_registration_validation_and_agent_creation(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    # Cold boot with zero projects renders cleanly without crashing.
    cold = _get(app.index, "/", {})
    assert cold.status_code == 200 and b"Add a project to start chatting" in cold.body

    checkout = _checkout(tmp_path / "work" / "source", default="main")
    (checkout / "deep").mkdir()
    added = runtime.store.add_project(path=str(checkout / "deep"))
    assert added == {
        "path": str(checkout),
        "name": "arrdem/source",
        "forge": "https://git.tirefireind.us",
        "clone": ORIGIN,
        "trusted_ref": "main",
        "stormfile_path": "",
        "has_stormfile": False,
    }
    # Default create_agent opens a detached chat conversation, NOT a storm.
    made = create_agent(runtime.store, task="Tidy the build.", project="arrdem/source")
    assert made["kind"] == "conversation"
    assert runtime.store.job(made["job_id"])["tracker"] == "conversation:arrdem/source"
    settings = job_settings(runtime.store, made["job_id"])
    assert settings.repo == "arrdem/source" and settings.trusted_ref == "main" and settings.apex

    (tmp_path / "plain").mkdir()
    for path, complaint in (
        ("relative/source", "absolute"),
        (str(tmp_path / "missing"), "no directory"),
        (str(tmp_path / "plain"), "not a git checkout"),
        (str(_checkout(tmp_path / "orphan", origin=None)), "no origin"),
        (str(_checkout(tmp_path / "again")), "already a project"),
    ):
        with pytest.raises(ValueError, match=complaint):
            runtime.store.add_project(path=path)

    shutil.rmtree(checkout)
    broken = next(p for p in runtime.store.projects() if p["path"] == str(checkout))
    assert broken["name"] == str(checkout) and "no directory" in broken["error"]
    with pytest.raises(ValueError, match="no directory"):
        create_agent(runtime.store, task="x", project=str(checkout))


def test_composer_modes_apex_prompt_and_model_selection(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, runtime, _question = console
    checkout = _checkout(tmp_path / "composer_repo", default="trunk")
    runtime.store.add_project(path=str(checkout))
    monkeypatch.setenv("PYTHONHOME", "/packaged/firestorm/python")
    pi = tmp_path / "pi-model-fixture"
    pi.write_text(
        "#!/bin/sh\n"
        'test -z "$PYTHONHOME" || exit 1\n'
        "cat <<'CATALOG'\n"
        "provider model context max-out thinking images\n"
        "openai gpt-6.2-sol 272K 128K yes yes\n"
        "openrouter google/gemini-4-carbon 1M 943K yes yes\n"
        "CATALOG\n"
    )
    pi.chmod(0o700)
    runtime.pi_models = PiModelCatalog(str(pi))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    assert json.loads(_get(routes["/api/models"], "/api/models", {}).body)["models"] == [
        {"provider": "openai", "model": "gpt-6.2-sol"},
        {"provider": "openrouter", "model": "google/gemini-4-carbon"},
    ]

    chosen = {"provider": "openrouter", "model": "google/gemini-4-carbon", "thinking": "xhigh"}
    start = routes["/api/agents"]
    task = "Survey the repository. ".ljust(200, "é") + "!\nKeep this second line."
    # Default mode on /api/agents (when mode is omitted) is detached chat ("implementer").
    default_resp = _post(start, "/api/agents", {"task": "Just chat", "project": "arrdem/source", "chat_model": chosen})
    assert default_resp.status_code == 200
    assert json.loads(default_resp.body)["kind"] == "conversation"

    resp = _post(
        start, "/api/agents", {"task": task, "mode": "summit", "project": "arrdem/source", "chat_model": chosen}
    )
    assert resp.status_code == 200
    result = json.loads(resp.body)
    assert (result["kind"], result["url"]) == ("conversation", f"/conversations/{result['conversation_id']}")
    settings = job_settings(runtime.store, result["job_id"])
    assert settings.apex and settings.initial_prompt == task and settings.chat_model == chosen
    assert _post(start, "/api/agents", {"task": "bad", "chat_model": {**chosen, "model": "invalid"}}).status_code == 409

    for mode, expected_subgoals in (
        ("summit", []),
        ("implementer", []),
        ("investigate", ["Investigate and report what you find; change nothing."]),
    ):
        made = create_agent(runtime.store, task=f"Work in {mode} mode.", mode=mode)
        owner = made["job_id"]
        settings = job_settings(runtime.store, owner)
        assert settings.minions == ()
        assert list(settings.subgoals) == expected_subgoals
        assert runtime.store.conversation(made["conversation_id"])["mode"] == mode
        assert runtime.store.storm_configuration(owner) is None and runtime.store.graph_bundle(owner) is None
    with pytest.raises(ValueError, match="mode is one of implementer, summit, investigate, prime"):
        create_agent(runtime.store, task="x", mode="wizard")


def test_the_model_picker_is_offered_recently_chosen_models_first(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "recent_repo", default="trunk")))
    catalog = [
        {"provider": "openai", "model": "gpt-6.2-sol"},
        {"provider": "openai", "model": "gpt-6.3-astra"},
        {"provider": "google", "model": "gemini-4-neon"},
        {"provider": "anthropic", "model": "claude-opus-5-5"},
    ]
    monkeypatch.setattr(runtime.pi_models, "available", _async_value(catalog))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    models = lambda: json.loads(_get(routes["/api/models"], "/api/models", {}).body)  # noqa: E731

    # Nothing noted yet: a chat started with a chosen model before noting existed still counts, from its settings.
    legacy = create_agent(store, task="Older chat", mode="implementer", chat_model={**catalog[2], "thinking": "high"})
    assert legacy["job_id"] and models()["recent"] == [catalog[2]]

    # A new session's chosen model, then a live switch on a head: newest first, each once.
    start = routes["/api/agents"]
    chosen = {**catalog[0], "thinking": "medium"}
    body = {"task": "Pick sol", "project": "arrdem/source", "chat_model": chosen}
    made = json.loads(_post(start, "/api/agents", body).body)
    assert models()["recent"][0] == catalog[0]
    store.register_activation(
        activation_id="recent-head", job_id=made["job_id"], role="implementer", task_ref="prompt", tasking="Chat"
    )
    store.append_runner_event(
        "recent-head",
        {
            "type": "chat_model_changed",
            "activation_id": "recent-head",
            "sequence": 1,
            "chat_model": {**catalog[1], "thinking": "low"},
        },
    )
    assert models()["recent"][:2] == [catalog[1], catalog[0]]
    assert models()["models"] == catalog

    # A start that is refused promotes nothing: its model is noted only once the session exists.
    refused = {"task": "Bad project", "project": "nobody/nothing", "chat_model": {**catalog[3], "thinking": "high"}}
    assert _post(start, "/api/agents", refused).status_code == 409
    assert catalog[3] not in models()["recent"]

    # Models Pi has retired give their places to older choices it still offers: the five are counted after filtering.
    # Chosen sol, astra, then neon: newest first is neon, astra, sol, which is neither name order.
    retired = [{"provider": "retired", "model": f"old-{n}"} for n in range(5)]
    for chosen in (catalog[0], catalog[1], catalog[2], *retired):
        with store.db:
            store.note_chat_model_choice({**chosen, "thinking": "high"})
    assert models()["recent"] == [catalog[2], catalog[1], catalog[0]]

    # Only what Pi can still run is offered.
    monkeypatch.setattr(runtime.pi_models, "available", _async_value(catalog[:1]))
    assert models()["recent"] == [catalog[0]]


def test_model_choices_made_in_the_same_instant_keep_the_order_they_were_made(console) -> None:
    store = console[1].store
    sol, astra = {"provider": "openai", "model": "gpt-6.2-sol"}, {"provider": "openai", "model": "gpt-6.3-astra"}
    for chosen in (sol, astra):  # astra chosen last, though sol sorts first by name
        with store.db:
            store.note_chat_model_choice({**chosen, "thinking": "high"})
    with store.db:
        store.db.execute("UPDATE chat_model_choice SET chosen_at = '2026-12-19T09:23:53.254Z'")  # one instant
    assert store.recent_chat_models(limit=2) == [astra, sol]


def test_the_model_chip_lists_recent_models_first_then_a_divider_then_the_rest() -> None:
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_name("chat_settings.mjs"))], check=True)


def test_composer_submits_templates_by_installed_mode_kind() -> None:
    script = Path(__file__).with_name("composer.mjs")
    composer = script.parent.parent / "src" / "firestorm" / "static" / "composer.js"
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], str(script), str(composer)], check=True)


def test_a_new_session_box_is_a_chat_box_and_takes_files_and_a_compaction_threshold(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, runtime, _question = console
    runtime.store.add_project(path=str(_checkout(tmp_path / "box_repo", default="trunk")))
    page = _get(app.index, "/", {"project": "arrdem/source"}).body.decode()
    box = page[page.index('<form class="composer-box new-composer') : page.index("</form>")]
    # The same parts as a running chat's box: files, the model chip, send. Nothing about where or how.
    for part in (
        'class="attachment-tray"',
        'class="composer-attach"',
        'class="chat-settings-open"',
        'name="compact_at_tokens"',
        'class="composer-send"',
    ):
        assert part in box
    assert "project-pick-open" not in box and "role-pick-open" not in box and 'name="readable"' not in box
    options = page[page.index('<section class="new-session-options" data-page-control') :]
    assert "project-pick-open" in options and "role-pick-open" in options
    assert '<textarea name="readable" form="composer"' in options
    assert 'data-mode="prime" data-mode-kind="storm"' in page
    assert 'data-mode="implementer" data-mode-kind="conversation"' in page

    monkeypatch.setattr(
        runtime.pi_models,
        "available",
        _async_value([{"provider": "openai", "model": "gpt-6.2-sol"}]),
    )
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    png = b"\x89PNG\r\n\x1a\n" + b"pixels"
    made = _post(
        routes["/api/agents"],
        "/api/agents",
        {
            "task": "What is wrong here?",
            "project": "arrdem/source",
            "compact_at_tokens": 250_000,
            "attachments": [
                {
                    "name": "screen.png",
                    "mime_type": "image/png",
                    "data": base64.b64encode(png).decode(),
                }
            ],
        },
    )
    assert made.status_code == 200, made.body
    owner = json.loads(made.body)["job_id"]
    settings = job_settings(runtime.store, owner)
    [shot] = settings.attachments
    assert settings.compact_at_tokens == 250_000 and shot["name"] == "screen.png"
    assert runtime.store.artifact(shot["id"])["session_id"] == owner
    assert (runtime.store.artifact_root / shot["id"]).read_bytes() == png
    refused = _post(
        routes["/api/agents"],
        "/api/agents",
        {
            "task": "x",
            "project": "arrdem/source",
            "attachments": [
                {
                    "name": "x.png",
                    "mime_type": "image/png",
                    "data": base64.b64encode(b"not a png").decode(),
                }
            ],
        },
    )
    assert refused.status_code == 409


def _async_value(value):
    async def give(*_args, **_kwargs):
        return value

    return give


def test_a_running_chat_changes_its_model_effort_and_compaction_and_keeps_them(
    console, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "live_repo", default="trunk")))
    owner = create_agent(store, task="Keep going", mode="implementer")["job_id"]
    store.register_activation(
        activation_id="live-head",
        job_id=owner,
        role="implementer",
        task_ref=f"goal:{owner}",
        tasking="Keep going",
    )
    sent: list[dict] = []

    class Runner:
        async def chat_settings(self, change):
            sent.append(change)
            return {
                "ok": True,
                "chat_model": {
                    "provider": "openrouter",
                    "model": "google/gemini-4-carbon",
                    "thinking": change.get("thinking", "high"),
                },
                "compact_at_tokens": change.get("compact_at_tokens"),
            }

        async def snapshot(self):
            return {"chat_model": None, "compact_at_tokens": 400_000}

    monkeypatch.setattr(runtime, "runner_client", lambda _sid: Runner())
    monkeypatch.setattr(
        runtime.pi_models,
        "available",
        _async_value([{"provider": "openrouter", "model": "google/gemini-4-carbon"}]),
    )
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    change = routes["/api/sessions/{session_id}/chat-settings"]
    path = "/api/sessions/live-head/chat-settings"
    response = _post(
        change,
        path,
        {
            "model": {"provider": "openrouter", "model": "google/gemini-4-carbon"},
            "thinking": "low",
            "compact_at_tokens": 400_000,
        },
        session_id="live-head",
    )
    assert response.status_code == 200, response.body
    assert sent == [
        {
            "model": {"provider": "openrouter", "model": "google/gemini-4-carbon"},
            "thinking": "low",
            "compact_at_tokens": 400_000,
        }
    ]
    # The head keeps its threshold, and resumes with it. Its model is kept from the runner's
    # chat_model_changed event, as for /model, not by this endpoint.
    settings = job_settings(store, owner)
    assert settings.compact_at_tokens == 400_000
    assert settings.chat_model is None
    assert _post(change, path, {"compact_at_tokens": None}, session_id="live-head").status_code == 200
    assert job_settings(store, owner).compact_at_tokens is None
    for bad in (
        {},
        {"wizard": True},
        {"model": {"provider": "openai", "model": "missing"}},
    ):
        assert _post(change, path, bad, session_id="live-head").status_code == 409
    store.set_session_status("live-head", "hibernated")
    assert _post(change, path, {"thinking": "low"}, session_id="live-head").status_code == 409

    store.set_session_status("live-head", "running")
    page = _get(app.session_view, "/sessions/live-head", {"embed": "1"}, session_id="live-head").body.decode()
    assert 'class="chat-settings-open"' in page and '<option value="400000" selected>400K tokens</option>' in page
    assert "else if(e.type==='chat_settings_changed')" in page


def test_project_sidebar_opens_storms_and_conversations_directly(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    checkout = _checkout(tmp_path / "sidebar_repo", default="trunk")
    store.add_project(path=str(checkout))
    project = "arrdem/source"
    made = create_agent(store, task="Explore the adapter", mode="implementer")
    conversation = made["conversation_id"]
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    assert storm in {row["id"] for row in store.jobs()}
    assert made["job_id"] not in {row["id"] for row in store.jobs()}

    page = _get(app.index, "/", {"project": project})
    assert b'name="mode" value="implementer"' in page.body
    assert f'href="/jobs/{storm}"'.encode() in page.body
    assert f'href="/conversations/{conversation}"'.encode() in page.body
    assert f'href="/jobs/{made["job_id"]}"'.encode() not in page.body

    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    monkeypatch.setattr(app, "available_templates", lambda *_args, **_kwargs: [{"name": "prime", "scope": "global"}])
    queued = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    assert queued.status_code == 200
    assert b"Waiting for an agent." in queued.body and b"<iframe" not in queued.body
    assert b"conversation-storm" not in queued.body
    assert b'<form id="conversation-promote"' in queued.body
    assert b'id="fork-conversation"' in queued.body
    assert b'JSON.stringify(seq ? {at_seq: Number(seq)} : {})' in queued.body
    assert f'href="{made["url"]}" aria-current="page"'.encode() in queued.body

    owner = made["job_id"]
    store.register_activation(
        activation_id="exploring", job_id=owner, role="implementer", task_ref="prompt", tasking="Explore"
    )
    store.append("exploring", owner, "turn_start", {"type": "turn_start"})
    working = _get(app.sidebar_fragment, "/api/sidebar", {"project": project}).body.decode()
    assert 'data-phase="model" title="Implementer · Model working · Waiting for model…">Model working</span>' in working

    store.attach_conversation(conversation, storm)
    store.append("exploring", owner, "agent_settled", {"type": "agent_settled"})
    nav = navigation(store, conversation_id=conversation)
    section = next(row for row in nav["projects"] if row["name"] == project)
    [flow] = section["entries"]
    assert flow["id"] == storm
    [child] = flow["children"]
    assert child["id"] == conversation and child["selected"]
    assert flow["active"] and flow["tree_badge"] == child["badge"]
    assert child["badge"]["phase"] == "idle"
    attached = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    assert f'id="agents-{storm}"'.encode() in attached.body
    assert 'data-phase="idle" title="Implementer · Live &amp; idle · Idle">Live &amp; idle</span>'.encode() in attached.body
    assert b'id="conversation-storm"' not in attached.body


def test_storm_gear_lets_its_buttons_say_its_state(console) -> None:
    app, runtime, _question = console
    page = _get(app.job_view, "/jobs/demo-job", {}, job_id="demo-job").body.decode()
    start = page.index('<div class="storm-controls"')
    controls = page[start : page.index("</div>", start)]
    # Ⅱ Pause already says it is running: no "Storm running" note under the buttons.
    assert ">Ⅱ Pause</button>" in controls
    assert "Storm running" not in controls and "storm-state" not in controls
    assert '<span id="storm-status" class="muted" role="status"></span>' in controls


def test_a_send_that_fails_unexpectedly_still_answers_in_json(console, monkeypatch) -> None:
    """The composer shows a send's error text: a busy store or an unexpected failure must not answer with a bare
    text 500 the composer cannot read."""
    app, runtime, _question = console
    body = {"message": "can `$(op)` for these values", "idempotency_key": "k1"}

    async def locked(*_args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(runtime, "message", locked)
    busy = _post(app.send_message, "/api/sessions/buer-001/messages", body, session_id="buer-001")
    assert busy.status_code == 503
    assert json.loads(busy.body) == {"error": "Could not record the message, try again: database is locked"}

    async def broken(*_args):
        raise RuntimeError("runner went away")

    monkeypatch.setattr(runtime, "message", broken)
    failed = _post(app.send_message, "/api/sessions/buer-001/messages", body, session_id="buer-001")
    assert failed.status_code == 500
    assert json.loads(failed.body) == {"error": "Sending failed: RuntimeError: runner went away"}


def test_starred_storms_and_chats_head_the_sidebar(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "star_repo")))
    chat = create_agent(store, task="Explore the adapter", mode="implementer")
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    monkeypatch.setattr(app, "available_templates", lambda *_args, **_kwargs: [])

    # Nothing starred: no section, and each page's gear offers the star.
    assert "sidebar-starred" not in _sidebar(app)
    chat_page = _get(app.conversation_view, chat["url"], {}, conversation_id=chat["conversation_id"]).body.decode()
    assert f'data-job-id="{chat["job_id"]}" aria-pressed="false">☆ Star</button>' in chat_page
    storm_page = _get(app.job_view, f"/jobs/{storm}", {}, job_id=storm).body.decode()
    assert f'data-job-id="{storm}" aria-pressed="false">☆ Star</button>' in storm_page
    # Star is the gear's first row, nearest the tap that opened it.
    assert '<div class="session-gear" data-page-control data-gear-order="10" role="group"' in storm_page

    before = store.sidebar_entries()
    updated = {row["id"]: row["updated_at"] for row in store.jobs(include_conversations=True)}
    for job in (storm, chat["job_id"], "demo-job"):
        response = _post(app.star_job, f"/api/jobs/{job}/star", {"starred": True}, job_id=job)
        assert response.status_code == 200 and json.loads(response.body) == {"ok": True, "starred": True}
    # Open tabs hear of it, and a star is no activity: the jobs keep their places.
    assert store.sidebar_entries() != before
    assert {row["id"]: row["updated_at"] for row in store.jobs(include_conversations=True)} == updated

    html = _sidebar(app, job="demo-job")
    starred = html[html.index('<section class="sidebar-project sidebar-starred open') : html.index("</section>")]
    assert html.index("sidebar-starred") < html.index('data-project="arrdem/source"')
    links = re.findall(r'href="([^"]+)"', starred)
    # The starred storms and chats, and the prime under the starred storm: it is listed with what runs under it.
    assert set(links) == {
        f"/jobs/{storm}",
        f"/conversations/{chat['conversation_id']}",
        "/jobs/demo-job",
        "/jobs/demo-job?session=buer-001",
    }
    # Each starred row says which project it is from, in its visible text, not only a tooltip.
    assert '<span class="flow-context">arrdem/source · Implementer</span>' in starred
    # Only the starred rows are the list's own rows, each with its job id; the gear's star reads those.
    [section] = [
        node for node in _SidebarMarkup(html).root["children"] if "sidebar-starred" in node["attrs"].get("class", "")
    ]
    [rows] = [node["children"] for node in section["children"] if node["tag"] == "ul"]
    assert [row["attrs"]["data-job-id"] for row in rows] == [storm, chat["job_id"], "demo-job"]
    # It is listed only there: the project trees leave a starred storm or chat, and its agents, out.
    for link in links:
        assert html.count(f'href="{link}"') == 1, link
    chat_page = _get(app.conversation_view, chat["url"], {}, conversation_id=chat["conversation_id"]).body.decode()
    assert 'aria-pressed="true">★ Starred</button>' in chat_page

    # In the order they were starred; starring again keeps the first star's place; unstarring takes it out.
    order = [item["job_id"] for item in navigation(store)["starred"]]
    assert order == [storm, chat["job_id"], "demo-job"]
    _post(app.star_job, f"/api/jobs/{storm}/star", {"starred": True}, job_id=storm)
    assert [item["job_id"] for item in navigation(store)["starred"]] == order
    _post(app.star_job, f"/api/jobs/{storm}/star", {"starred": False}, job_id=storm)
    assert [item["job_id"] for item in navigation(store)["starred"]] == [j for j in order if j != storm]

    assert _post(app.star_job, "/api/jobs/x/star", {"starred": "yes"}, job_id=storm).status_code == 400
    assert _post(app.star_job, "/api/jobs/nope/star", {"starred": True}, job_id="nope").status_code == 404


def test_a_starred_chat_leaves_its_storms_tree_and_a_starred_storm_brings_its_chats(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "star_tree_repo")))
    chat = create_agent(store, task="Explore the adapter", mode="implementer")
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    store.register_activation(
        activation_id="star-chat-runner", job_id=chat["job_id"], role="implementer", task_ref="prompt", tasking="Explore"
    )
    store.attach_conversation(chat["conversation_id"], storm)
    tree = _project_tree(store)
    [storm_row] = [item for item in tree["entries"] if item["id"] == storm]
    assert [child["id"] for child in storm_row["children"]] == [chat["conversation_id"]]

    # The chat starred: it is listed under Starred, not under its storm, and its project still counts its agent.
    store.set_job_starred(chat["job_id"], True)
    nav = navigation(store)
    tree = next(row for row in nav["projects"] if row["name"] == "arrdem/source")
    [storm_row] = [item for item in tree["entries"] if item["id"] == storm]
    assert storm_row["children"] == [] and not storm_row["tree_live"]
    assert [item["id"] for item in nav["starred"]] == [chat["conversation_id"]]
    assert nav["starred"][0]["tree_badge"]["phase"] and tree["live"] == 1

    # The storm starred instead: it is listed under Starred with its chat, and neither is in the project's tree.
    store.set_job_starred(chat["job_id"], False)
    store.set_job_starred(storm, True)
    nav = navigation(store)
    tree = next(row for row in nav["projects"] if row["name"] == "arrdem/source")
    [pinned] = nav["starred"]
    assert pinned["id"] == storm and [child["id"] for child in pinned["children"]] == [chat["conversation_id"]]
    assert pinned["tree_live"] == 1 and tree["live"] == 1
    assert {storm, chat["conversation_id"]}.isdisjoint(item["id"] for item in tree["entries"])


def test_a_starred_child_from_another_project_keeps_counting_where_its_tree_is(console) -> None:
    """A chat spawned from a storm counts in the storm's project's header, where its tree is; starring it moves
    its row to Starred, not its count to the project the chat itself works in."""
    _app, runtime, _question = console
    store = runtime.store
    add_job(store, "sv-parent", "Parent storm", "goal:arrdem/source")
    options = commands._supervisor_options(
        job_id="conv-elsewhere",
        title="Elsewhere",
        goal="Look elsewhere",
        project={"name": "other/repo", "forge": "https://forge.test"},
    )
    store.register_conversation_config(
        "conv-elsewhere", "Elsewhere", "implementer", options=options, defaults={}, parent_job_id="sv-parent"
    )
    store.register_activation(
        activation_id="elsewhere-head", job_id="conv-elsewhere", role="implementer", task_ref="prompt", tasking="Look"
    )

    def live() -> dict[str, int]:
        projects = navigation(store)["projects"]
        return {row["name"]: row["live"] for row in projects if row["name"] in ("arrdem/source", "other/repo")}

    unstarred = live()
    assert unstarred["other/repo"] == 0 and unstarred["arrdem/source"] >= 1
    store.set_job_starred("conv-elsewhere", True)
    assert live() == unstarred


def test_starred_tucks_away_hibernated_work_under_it_and_leaves_ended_work_to_the_archive(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "star_inactive_repo")))
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    working = create_agent(store, task="Still exploring", mode="implementer")
    parked = create_agent(store, task="Parked exploring", mode="implementer")
    finished = create_agent(store, task="Done exploring", mode="implementer")
    pinned_parked = create_agent(store, task="Parked and starred", mode="implementer")
    pinned_done = create_agent(store, task="Done and starred", mode="implementer")
    for chat, session in ((working, "still-runner"), (parked, "parked-runner"), (pinned_parked, "pinned-runner")):
        store.register_activation(
            activation_id=session, job_id=chat["job_id"], role="implementer", task_ref="prompt", tasking="Look"
        )
    for session in ("parked-runner", "pinned-runner"):
        store.set_session_status(session, "hibernated")
    for chat in (working, parked, finished):
        store.attach_conversation(chat["conversation_id"], storm)
    for chat in (finished, pinned_done):
        commands.close_conversation(store, chat["job_id"])
    for job in (storm, pinned_parked["job_id"], pinned_done["job_id"]):
        store.set_job_starred(job, True)
    html = _sidebar(app)
    starred = html[html.index('<section class="sidebar-project sidebar-starred') : html.index("</section>")]
    # Starred tucks away what is hibernated under its rows, as a project's tree does, behind its own toggle.
    assert '<section class="sidebar-project sidebar-starred open" aria-label="Starred" data-project="Starred">' in starred
    assert 'data-count="1">Show 1 inactive</button>' in starred

    def row(conversation_id: str) -> str:
        link = starred.index(f'href="/conversations/{conversation_id}"')
        return starred[starred.rindex("<li ", 0, link) : link]

    assert "inactive" in row(parked["conversation_id"]) and "inactive" not in row(working["conversation_id"])
    # A starred row shows even hibernated: the director chose to keep it in view.
    assert "inactive" not in row(pinned_parked["conversation_id"])
    # What has ended is the archive's, starred or not, under a starred storm or not.
    for chat in (finished, pinned_done):
        assert f'href="/conversations/{chat["conversation_id"]}"' not in html
        found = archived_work(store, chat["conversation_id"])["items"]
        assert [item["url"] for item in found] == [f"/conversations/{chat['conversation_id']}"]


@pytest.mark.parametrize(
    ("mode", "label"),
    [
        ("implementer", "Implementer"),
        ("summit", "Apex"),
        ("investigate", "Investigate"),
        (TEXT_ONLY_MODE, "Text-only"),
        ("retired-mode", "Chat"),
    ],
)
def test_persisted_conversation_labels_agree_between_sidebar_and_archive(console, mode: str, label: str) -> None:
    _app, runtime, _question = console
    store = runtime.store
    add_job(store, "chat", "Old conversation", "goal:arrdem/source")
    store.q.insert_conversation(id="chat", job_id="chat", project="arrdem/source", forge="", mode=mode, launch=None)
    project = next(section for section in navigation(store)["projects"] if section["name"] == "arrdem/source")
    [chat] = project["entries"]
    assert chat["role"] == label
    store.set_job_state("chat", "done")
    [item] = archived_work(store, label)["items"]
    assert (item["id"], item["kind"]) == ("chat", label)


def test_ended_work_leaves_the_sidebar_for_the_archive_and_hibernated_work_is_inactive(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "archive_repo")))
    live = create_agent(store, task="Adapter work in hand", mode="implementer")
    parked = create_agent(store, task="Adapter work parked", mode="implementer")
    closed = create_agent(store, task="Adapter rollout notes", mode="implementer")
    stopped = create_agent(store, task="Flaky shard sweep", mode="implementer")
    add_job(store, "sv-retired", "Retired adapter storm", "goal:arrdem/source")
    for chat, session in ((live, "live-head"), (parked, "parked-head")):
        store.register_activation(activation_id=session, job_id=chat["job_id"], role="implementer", task_ref="p", tasking="t")
    store.set_session_status("parked-head", "hibernated")
    commands.close_conversation(store, closed["job_id"])
    store.set_job_state(stopped["job_id"], "stopped")
    store.set_job_state("sv-retired", "archived")
    # When each ended, so the archive's order (most recently ended first) is the test's, not the clock's.
    for job, ended in ((closed["job_id"], "2026-12-01T10:00:00"), (stopped["job_id"], "2026-12-03T10:00:00"), ("sv-retired", "2026-12-02T10:00:00")):
        store.db.execute("UPDATE job SET state_changed_at = ? WHERE id = ?", (ended, job))
    store.db.commit()

    # The sidebar: the live chat shows, the hibernated one is inactive (behind the toggle), and nothing ended is there.
    html = _sidebar(app)
    assert f'href="/conversations/{live["conversation_id"]}"' in html
    parked_row = html[html.rindex("<li ", 0, html.index(f'href="/conversations/{parked["conversation_id"]}"')) :]
    assert parked_row.startswith('<li class="sidebar-entry sidebar-conversation inactive"')
    for url in (f"/conversations/{closed['conversation_id']}", f"/conversations/{stopped['conversation_id']}", "/jobs/sv-retired"):
        assert f'href="{url}"' not in html

    # The archive: only what ended, most recently ended first, each with where it was from and how it ended.
    everything = archived_work(store)
    assert everything["total"] == 3
    assert [(item["id"], item["kind"], item["state"]) for item in everything["items"]] == [
        (stopped["job_id"], "Implementer", "stopped"),
        ("sv-retired", "Goals", "archived"),
        (closed["job_id"], "Implementer", "done"),
    ]
    # A search needs every word, in any order, in a title, id, project or kind; the cap says how many more there are.
    assert [item["id"] for item in archived_work(store, "ROLLOUT adapter")["items"]] == [closed["job_id"]]
    assert [item["id"] for item in archived_work(store, "adapter")["items"]] == ["sv-retired", closed["job_id"]]
    assert archived_work(store, "goals")["items"][0]["id"] == "sv-retired"
    capped = archived_work(store, limit=1)
    assert capped["total"] == 3 and [item["id"] for item in capped["items"]] == [stopped["job_id"]]

    page = _get(app.archive_view, "/archive", {"q": "adapter"}).body.decode()
    assert 'value="adapter"' in page and "2 matches for “adapter”." in page
    assert page.index('href="/jobs/sv-retired"') < page.index(f'href="/conversations/{closed["conversation_id"]}"')
    assert "arrdem/source · Goals · archived · <time" in page
    assert f'href="/conversations/{stopped["conversation_id"]}"' not in page
    assert "Nothing ended matches “nothing-like-it”." in _get(app.archive_view, "/archive", {"q": "nothing-like-it"}).body.decode()


def test_work_under_an_ended_parent_moves_up_to_its_nearest_listed_ancestor(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "ended_parent_repo")))
    apex = create_agent(store, task="Apex", mode="summit")["job_id"]
    closed = create_agent(store, task="Closed child", parent_job_id=apex)["job_id"]
    ended = create_agent(store, task="Ended grandchild", parent_job_id=closed)["job_id"]
    working = create_agent(store, task="Working great-grandchild", parent_job_id=ended)["job_id"]
    for owner, session in ((apex, "apex-runner"), (working, "working-runner")):
        store.register_activation(activation_id=session, job_id=owner, role="implementer", task_ref="p", tasking="t")
    for owner in (closed, ended):
        store.close_conversation(owner)
    # Two ended levels between them: the working chat is the apex's child in the tree, not a root of the project.
    [root] = _project_tree(store)["entries"]
    assert root["id"] == apex and [child["id"] for child in root["children"]] == [working]
    # Starred, the apex takes it along under Starred, and the project's tree has neither.
    store.set_job_starred(apex, True)
    nav = navigation(store)
    [pinned] = nav["starred"]
    assert pinned["id"] == apex and [child["id"] for child in pinned["children"]] == [working]
    assert _project_tree(store)["entries"] == []
    html = _sidebar(app)
    starred = html[html.index('<section class="sidebar-project sidebar-starred') : html.index("</section>")]
    assert f'href="/conversations/{working}"' in starred and html.count(f'href="/conversations/{working}"') == 1


def test_the_director_renames_storms_and_chats_from_the_gear(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "rename_repo")))
    chat = create_agent(store, task="Explore the adapter", mode="implementer")
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    monkeypatch.setattr(app, "available_templates", lambda *_args, **_kwargs: [])

    storm_page = _get(app.job_view, f"/jobs/{storm}", {}, job_id=storm).body.decode()
    # Rename… is a button beside Star; the name is asked for in a dialog, not a field in the gear.
    rename = '<button type="button" class="rename-open" aria-haspopup="dialog" aria-controls="rename-dialog">'
    assert rename + "Rename…</button>" in storm_page
    assert '<dialog class="rename-dialog" id="rename-dialog" aria-labelledby="rename-dialog-title">' in storm_page
    assert "data-page-control" not in storm_page.split('<dialog class="rename-dialog"', 1)[1].split("</dialog>", 1)[0]
    assert f'value="Ship the adapter" maxlength="120" required aria-label="New name for this session" data-job-id="{storm}">' in storm_page
    chat_page = _get(app.conversation_view, chat["url"], {}, conversation_id=chat["conversation_id"]).body.decode()
    assert f'aria-label="New name for this session" data-job-id="{chat["job_id"]}">' in chat_page

    for job, name in ((storm, "  Adapter   rollout "), (chat["job_id"], "Adapter spike")):
        response = _post(app.rename_job, f"/api/jobs/{job}/title", {"title": name}, job_id=job)
        assert response.status_code == 200
        assert json.loads(response.body) == {"ok": True, "title": " ".join(name.split())}
    # The director's name sticks: automatic retitling leaves it alone, and the sidebar shows it.
    assert not store.set_job_title(storm, "Something the prime decided")
    assert store.job(storm)["title"] == "Adapter rollout"
    assert store.conversation(chat["conversation_id"])["title_pinned"]
    sidebar = _sidebar(app)
    assert ">Adapter rollout</span>" in sidebar and ">Adapter spike</span>" in sidebar

    assert _post(app.rename_job, f"/api/jobs/{storm}/title", {"title": "   "}, job_id=storm).status_code == 400
    assert _post(app.rename_job, "/api/jobs/nope/title", {"title": "Name"}, job_id="nope").status_code == 404


class _SidebarMarkup(HTMLParser):
    """Parse the fragment into a tree, also used by the sidebar JavaScript fixture."""

    def __init__(self, html: str):
        super().__init__()
        self.root = {"tag": "nav", "attrs": {}, "children": []}
        self.stack = [self.root]
        self.feed(html)
        assert self.stack == [self.root]

    def handle_starttag(self, tag, attrs):
        node = {"tag": tag, "attrs": dict(attrs), "children": []}
        self.stack[-1]["children"].append(node)
        self.stack.append(node)

    def handle_endtag(self, tag):
        assert self.stack.pop()["tag"] == tag


def _sidebar(app, **query: str) -> str:
    return _get(app.sidebar_fragment, "/api/sidebar", query).body.decode()


def _project_tree(store, **selection):
    return next(row for row in navigation(store, **selection)["projects"] if row["name"] == "arrdem/source")


def test_sidebar_nests_apex_spawned_conversations_and_storms(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    project = store.add_project(path=str(_checkout(tmp_path / "tree")))
    other = store.add_project(path=str(_checkout(tmp_path / "other", origin=ORIGIN.replace("/source", "/other"))))
    apex = create_agent(store, task="Apex parent", mode="summit", project=project["name"])["job_id"]
    now = datetime.now(UTC)

    def spawn(owner: str, action: str, **payload) -> str:
        work = SimpleNamespace(
            config=SimpleNamespace(id=owner, repo=project["name"]),
            service=SimpleNamespace(web_store=store, instance_root=None),
        )
        result = asyncio.run(cross_storm.carry_out(work, action, payload, now))
        return result.split()[3]

    child = spawn(apex, "start_conversation", task="Child investigation", mode="investigate")
    grandchild = spawn(child, "start_conversation", task="Grandchild chat", mode="implementer", project=other["name"])
    storm = spawn(apex, "create_storm", name="rollout", goal="Ship it", title="Rollout storm")
    delegated = create_supervisor(
        store, name="delegated", title="Delegated", goal="Verify it", project=project, parent=storm
    )["job_id"]
    loose = create_agent(store, task="Independent conversation", project=project["name"])["job_id"]
    # Simulate a legacy delegated prime that only had the workflow setting.
    cfg = store.storm_configuration(delegated)
    add_job(store, "sv-legacy", "Legacy prime", "goal:arrdem/source")
    with store.db:
        store.wq.import_storm_configuration(
            job_id="sv-legacy",
            source_name="goal",
            kind=cfg["kind"],
            options=json.dumps(cfg["options"]),
            defaults=json.dumps(cfg["defaults"]),
        )
    assert store.job("sv-legacy")["parent_job_id"] is None
    # The links exist before runner admission. Reopening preserves them and repairs the old storm.
    reopened = Store(tmp_path / "state.sqlite3")
    with closing(reopened.db):
        assert reopened.conversation(child)["storm_id"] is None
        assert reopened.conversation_for_job(child)["parent_job_id"] == apex
        assert reopened.conversation(grandchild)["parent_job_id"] == child
        assert reopened.job(storm)["parent_job_id"] == apex
        assert reopened.job("sv-legacy")["parent_job_id"] == storm
    assert job_settings(store, storm).parent == ""  # An independent storm, not a delegated prime.
    assert store.job(delegated)["parent_job_id"] == job_settings(store, delegated).parent == storm

    section = _project_tree(store, conversation_id=grandchild)
    roots = {item["id"]: item for item in section["entries"]}
    assert roots.keys() == {apex, loose}
    assert {item["id"] for item in section["flows"]} == {storm, delegated, "sv-legacy"}  # Main pane catalog.
    branches = {item["id"]: item for item in roots[apex]["children"]}
    assert branches.keys() == {child, storm}
    assert {item["id"] for item in branches[storm]["children"]} == {delegated, "sv-legacy"}
    assert [item["id"] for item in branches[child]["children"]] == [grandchild]
    assert navigation(store, conversation_id=grandchild)["current_project"] == other["name"]

    html = _sidebar(app, conversation=grandchild)
    tree = _SidebarMarkup(html)
    section = next(node for node in tree.root["children"] if node["attrs"].get("data-project") == project["name"])
    [roots] = [node for node in section["children"] if node["tag"] == "ul"]
    apex_row = next(node for node in roots["children"] if node["attrs"].get("data-flow-id") == apex)

    def children_of(row):
        [expander] = [node for node in row["children"] if node["attrs"].get("class") == "sidebar-expander"]
        [container] = [
            node for node in row["children"] if node["attrs"].get("id") == expander["attrs"]["aria-controls"]
        ]
        [attached] = [
            node for node in container["children"] if node["attrs"].get("class") == "sidebar-agents sidebar-attached"
        ]
        assert attached["tag"] == "ul"
        return {node["attrs"]["data-flow-id"]: node for node in attached["children"]}

    rendered = children_of(apex_row)
    assert children_of(rendered[child]).keys() == {grandchild}
    assert children_of(rendered[storm]).keys() == {delegated, "sv-legacy"}
    for owner in (child, grandchild, storm, delegated):
        assert html.count(f'data-flow-id="{owner}"') == 1

    store.attach_conversation(child, storm)
    assert store.conversation(child)["parent_job_id"] == apex
    [moved] = [row for row in _project_tree(store)["entries"] if row["id"] == apex]
    [storm_branch] = moved["children"]
    assert {item["id"] for item in storm_branch["children"]} == {child, delegated, "sv-legacy"}
    store.attach_conversation(child, None)
    assert f'id="agents-{child}"' in _sidebar(app, conversation=grandchild)

    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    monkeypatch.setattr(app, "available_templates", lambda *_a, **_kw: [{"name": "prime", "scope": "global"}])
    def pages():
        chat = _get(app.conversation_view, f"/conversations/{child}", {}, conversation_id=child).body.decode()
        job = _get(app.job_view, f"/jobs/{storm}", {}, job_id=storm).body.decode()
        return chat, job
    chat, job = pages()
    assert 'id="conversation-promote"' in chat and "Forked from" not in chat
    for html, button in ((chat, "fork-conversation"), (job, "fork-storm")):
        assert "disabled" not in html.split(f'id="{button}"', 1)[1].split("</button>", 1)[0]
        assert "Forked from" not in html
    # Persisted fork provenance is distinct from the ordinary spawn edges above.
    with store.db:
        for owner in (child, storm):
            store.q.insert_execution_fork(
                job_id=owner, parent_job_id=apex, forked_from_seq=1, branch="arrdem/fork-work",
                branch_source="parent_head", commit_sha="a" * 40,
            )
    chat, job = pages()
    assert 'id="conversation-promote"' not in chat and "Forked from" in chat
    for html, button in ((chat, "fork-conversation"), (job, "fork-storm")):
        control = html.split(f'id="{button}"', 1)[1].split("</button>", 1)[0]
        assert "disabled" in control and "Nested forks are unavailable" in control


def test_text_only_conversation_cannot_be_forked(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _ = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "tree")))
    made = create_agent(store, task="Classify this historical review", mode=TEXT_ONLY_MODE)
    cid = made["conversation_id"]
    monkeypatch.setattr(runtime, "driver_path", tmp_path / "dispatch.sqlite3")

    def unexpected_snapshot(*args, **kwargs):
        raise AssertionError("text-only transcripts must not enter fork snapshot preparation")

    monkeypatch.setattr(Store, "fork_snapshot", unexpected_snapshot)
    before = store.conversations()
    with TestClient(Starlette(routes=app.app.routes)) as client:
        response = client.post(f"/api/conversations/{cid}/fork", json={})
        assert response.status_code == 409
        assert response.json() == {"error": "cannot fork a text-only conversation"}
        assert store.conversations() == before

        page = client.get(f"/conversations/{cid}")
        assert page.status_code == 200
        button = page.text.split('id="fork-conversation"', 1)[1].split("</button>", 1)[0]
        assert "disabled" in button and "Text-only conversations cannot be forked" in button


def test_sidebar_keeps_inactive_ancestors_visible_for_live_selected_or_awaiting_children(
    console, tmp_path: Path
) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "tree")))
    apex = create_agent(store, task="Parked Apex", mode="summit")["job_id"]
    child = create_agent(store, task="Parked child", parent_job_id=apex)["job_id"]
    leaf = create_agent(store, task="Leaf chat", parent_job_id=child)["job_id"]
    # The ancestors are hibernated: inactive, tucked away, unless what is under them is live, waits or is open.
    for owner in (apex, child):
        store.register_activation(
            activation_id=f"{owner}-head", job_id=owner, role="implementer", task_ref="goal", tasking="Park"
        )
        store.set_session_status(f"{owner}-head", "hibernated")

    def branches(**selection):
        [root] = _project_tree(store, **selection)["entries"]
        return [root, root["children"][0]]

    assert all(not item["expanded"] for item in branches())  # A queued grandchild need not open the branches.
    store.register_activation(
        activation_id="leaf-runner", job_id=leaf, role="implementer", task_ref="goal", tasking="Work"
    )
    assert all(item["active"] and item["expanded"] and item["tree_live"] == 1 for item in branches())
    live = _sidebar(app)
    for owner in (apex, child, leaf):
        row = live.split(f'data-flow-id="{owner}"', 1)[1].split("</a>", 1)[0]
        assert 'data-phase="active"' in row and ">Working</span>" in row
    for owner in (apex, child):
        assert f'aria-expanded="true" aria-controls="agents-{owner}"' in live
        assert f'id="agents-{owner}" hidden' not in live

    sibling = create_agent(store, task="Idle sibling", parent_job_id=child)["job_id"]
    store.register_activation(
        activation_id="sibling-runner", job_id=sibling, role="implementer", task_ref="goal", tasking="Wait"
    )
    store.append("sibling-runner", sibling, "agent_settled", {"type": "agent_settled"})
    store.append("leaf-runner", leaf, "turn_start", {"type": "turn_start"})
    for ancestor in branches():
        assert ancestor["tree_live"] == 2 and ancestor["badge"] is None
        assert ancestor["tree_badge"]["phase"] == "model"
        assert ancestor["tree_badge"]["label"] == "1 model working · 1 live & idle"
    mixed = _sidebar(app)
    assert mixed.count('>1 model working · 1 live &amp; idle</span>') == 2
    store.append("leaf-runner", leaf, "agent_settled", {"type": "agent_settled"})
    assert all(ancestor["tree_badge"]["label"] == "2 live & idle" for ancestor in branches())
    # A sibling that ends leaves the sidebar for the archive: it is not inactive, only gone from here.
    store.close_conversation(sibling)
    store.set_session_status("sibling-runner", "archived")
    assert _project_tree(store)["inactive"] == 0
    assert f'data-flow-id="{sibling}"' not in _sidebar(app)
    assert [item["id"] for item in archived_work(store, sibling)["items"]] == [sibling]

    store.close_conversation(leaf)
    store.set_session_status("leaf-runner", "archived")
    # Nothing live under them now: the hibernated ancestors are inactive, the two behind "Show 2 inactive".
    assert all(not item["expanded"] and not item["active"] for item in branches())
    assert branches()[1]["children"] == []
    assert _project_tree(store)["inactive"] == 2
    assert "Show 2 inactive" in _sidebar(app)
    # The ended leaf, open: the sidebar keeps the director's place, and its ancestors show above it.
    assert _project_tree(store, conversation_id=leaf)["inactive"] == 0
    assert all(item["active"] and item["expanded"] for item in branches(conversation_id=leaf))
    selected = _sidebar(app, conversation=leaf)
    assert f'href="/conversations/{leaf}" aria-current="page"' in selected
    assert selected.count('aria-expanded="true"') == 2

    store.reopen_conversation(leaf)
    store.set_session_status("leaf-runner", "running")
    asyncio.run(runtime.question(leaf, "Check scope", "What should I do?", details=DETAILS, session_id="leaf-runner"))
    store.set_session_status("leaf-runner", "archived")
    assert all(item["active"] and item["expanded"] and item["tree_attention"] == 1 for item in branches())


@pytest.mark.parametrize("indirect", [False, True], ids=["direct-child", "grandchild"])
def test_sidebar_prefers_explicit_attachment_to_a_spawned_storm(console, tmp_path: Path, indirect: bool) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "tree")))
    apex = create_agent(store, task="Apex parent", mode="summit")["job_id"]
    intermediate = [create_agent(store, task="Child chat", parent_job_id=apex)["job_id"]] if indirect else []
    spawn_parent = intermediate[0] if intermediate else apex
    storm = create_agent(store, task="Child storm", mode="prime", parent_job_id=spawn_parent)["job_id"]

    def assert_chain(*owners: str) -> None:
        entries = _project_tree(store, conversation_id=apex)["entries"]
        for owner in owners:
            [entry] = entries
            assert entry["job_id"] == owner
            entries = entry["children"]
        assert entries == []

        def rendered_paths(node, path=()):
            if node["tag"] == "li" and (owner := node["attrs"].get("data-flow-id")):
                path = (*path, owner)
                yield path
            for child in node["children"]:
                yield from rendered_paths(child, path)

        tree = _SidebarMarkup(_sidebar(app, conversation=apex)).root
        [section] = [node for node in tree["children"] if node["attrs"].get("data-project") == "arrdem/source"]
        assert list(rendered_paths(section)) == [owners[:depth] for depth in range(1, len(owners) + 1)]

    assert_chain(apex, *intermediate, storm)
    assert store.attach_conversation(apex, storm)["storm_id"] == storm
    assert_chain(storm, apex, *intermediate)
    assert store.job(storm)["parent_job_id"] == spawn_parent
    assert store.attach_conversation(apex, None)["storm_id"] is None
    assert_chain(apex, *intermediate, storm)


def test_sidebar_breaks_cycles_and_recency_sorts_each_level() -> None:
    def chat(owner, opened, state="running", parent=None):
        return {
            "id": owner,
            "job_id": owner,
            "parent_job_id": parent,
            "created_at": opened,
            "title": owner,
            "project": "arrdem/source",
            "forge": "forge",
            "mode": "summit",
            "state": state,
        }

    store = SimpleNamespace(
        jobs=list,
        console_sessions=lambda _owner: [],
        needs_attention=list,
        cross_job_authorities=set,
        projects=list,
        conversations=lambda: [
            chat("cycle-a", "01", parent="cycle-b"),
            chat("cycle-b", "02", "paused", parent="cycle-a"),
            chat("self", "00", "paused", parent="self"),
            chat("orphan", "03", parent="missing"),
            chat("queue-old", "10", parent="cycle-a"),
            chat("queue-new", "11", parent="cycle-a"),
            chat("paused-newer", "12", "paused", parent="cycle-a"),
            chat("closed-newest", "13", "done", parent="cycle-a"),
        ],
    )
    roots = _project_tree(store)["entries"]
    assert [row["id"] for row in roots] == ["orphan", "cycle-a", "cycle-b", "self"]
    # The closed one, newest of all, has ended: the archive's, not the tree's.
    assert [row["id"] for row in roots[1]["children"]] == ["queue-new", "queue-old", "paused-newer"]
    assert all(not row["children"] for row in roots[1]["children"])


def test_sidebar_search_reveals_matching_descendant_and_restores_folds(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "tree")))
    apex = create_agent(store, task="Top-level Apex", mode="summit")["job_id"]
    child = create_agent(store, task="Parked intermediate", parent_job_id=apex)["job_id"]
    leaf = create_agent(store, task="Needle grandchild", parent_job_id=child)["job_id"]
    sibling = create_agent(store, task="Unrelated sibling", parent_job_id=apex)["job_id"]
    # Hibernated, the branch is inactive and folded away; search still finds what is in it.
    for owner in (apex, child, leaf):
        store.register_activation(
            activation_id=f"{owner}-head", job_id=owner, role="implementer", task_ref="goal", tasking="Park"
        )
        store.set_session_status(f"{owner}-head", "hibernated")
    tree = _SidebarMarkup(_sidebar(app)).root
    subprocess.run(
        [
            os.environ["FIRESTORM_TEST_NODE"],
            str(Path(__file__).with_name("sidebar_search.mjs")),
            apex,
            child,
            leaf,
            sibling,
        ],
        input=json.dumps(tree),
        text=True,
        check=True,
    )


@pytest.mark.timeout(4)
def test_conversation_loads_with_an_unresponsive_runner(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "conversation_repo")))
    made = create_agent(store, task="Read the archived output", mode="implementer")
    session = "slow-runner"
    store.register_activation(
        activation_id=session, job_id=made["job_id"], role="implementer", task_ref="goal", tasking="Read output"
    )
    message = {"role": "assistant", "content": "Already stored before the runner stopped responding."}
    store.append(session, made["job_id"], "message_end", {"message": message})

    async def snapshot():
        await asyncio.Future()  # The runner accepts the request but never sends a reply.

    monkeypatch.setattr(runtime, "runner_client", lambda _session_id: SimpleNamespace(snapshot=snapshot))
    page = _get(app.conversation_view, made["url"], {}, conversation_id=made["conversation_id"])
    assert page.status_code == 200
    assert b'id="close-conversation"' in page.body
    _assert_inline_session(page.body.decode(), session)
    assert _initial_events(page)[-1]["message"] == message



def test_a_reloaded_chat_still_shows_the_messages_pi_holds_for_the_next_turn(
    console, tmp_path: Path, monkeypatch
) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "conversation_repo")))
    made = create_agent(store, task="Find the shard 3 timeouts", mode="implementer")
    session = "busy-agent"
    store.register_activation(
        activation_id=session, job_id=made["job_id"], role="implementer", task_ref="goal", tasking="Find timeouts"
    )
    # One send still in Firestorm's outbox, and two delivered while the agent worked: Pi holds them for the next turn, so
    # they are in neither the outbox's queue nor the log. One says what the queued one says; it is its own send all the
    # same. The long one comes as its start (a runner's preview); an older runner sends bare text.
    store.queue_session_message(made["job_id"], session, "outbox-key", "Continue.", [])

    async def snapshot():
        return {
            "last_sequence": 41,
            "queued_prompts": [{"key": "paste-key", "text": "Also check shard 4, and", "truncated": True}, "Continue."],
        }

    monkeypatch.setattr(runtime, "runner_client", lambda _session_id: SimpleNamespace(snapshot=snapshot))
    page = _get(app.conversation_view, made["url"], {}, conversation_id=made["conversation_id"]).body.decode()
    assert _pending_sends(page) == [
        {"key": "outbox-key", "text": "Continue.", "status": "queued"},
        {"key": "paste-key", "text": "Also check shard 4, and", "status": "accepted", "held": True, "truncated": True},
        {"key": None, "text": "Continue.", "status": "accepted", "held": True, "truncated": False},
    ], "each send is drawn, though two say the same"
    # Where the transcript ended as the queue was read: only an echo logged past it settles a held message.
    latest = store.q.latest_event_seq(session_id=session).cursor
    # and the runner's own sequence as it reported the queue: only a queue change journaled after it is newer.
    assert f'const heldAfter={{"count": 0, "runner_sequence": 41, "segment": null, "seq": {latest}}};' in page
    # The runner journals what Pi holds as it changes; that is no entry of the log.
    store.append(session, made["job_id"], "pi_queue", {"command_ids": []})
    assert all(item["type"] != "pi_queue" for item in store.console_events_page(session)["items"])

def _arranged_gear(page: str) -> list[str]:
    """The page's gear groups in the order shell_nav.js puts them in the gear's sheet (tests/gear_order.mjs)."""
    groups = [
        {
            "className": re.search(r'class="([^"]*)"', tag).group(1),
            "attrs": dict(re.findall(r'(data-[\w-]+)(?:="([^"]*)")?', tag)),
        }
        for tag in re.findall(r"<(?:div|form|section)\b[^>]*\bdata-page-control\b[^>]*>", page)
    ]
    result = subprocess.run(
        [os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_name("gear_order.mjs"))],
        input=json.dumps(groups),
        capture_output=True,
        text=True,
        check=True,
    )
    return json.loads(result.stdout)


def test_conversation_gear_is_ordered_by_use(console, tmp_path: Path, monkeypatch) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "conversation_repo")))
    made = create_agent(store, task="Explore the adapter", mode="implementer")
    conversation, owner, url = made["conversation_id"], made["job_id"], made["url"]

    pages: dict[str, str] = {}

    def masthead(query: dict[str, str]) -> str:
        response = _get(app.conversation_view, url, query, conversation_id=conversation)
        assert response.status_code == 200
        page = response.body.decode()
        header = page.split('<header class="masthead pane-head">', 1)[1].split("</header>", 1)[0]
        assert '<h1 class="masthead-title">Explore the adapter</h1>' in header
        assert "conversation-state" not in header and "<nav" not in header
        pages[header] = page
        return header

    def gear(header: str) -> list[str]:
        """The gear's groups, top to bottom, as shell_nav.js arranges the page that header came from."""
        return _arranged_gear(pages[header])

    monkeypatch.setattr(app, "_instance", lambda: None)
    queued = masthead({})
    # Star and Rename… first, nearest the tap that opened the gear; End chat last, far from it.
    assert gear(queued) == ["session-gear", "chat-actions", "chat-end"]
    assert 'id="close-conversation" class="gear-danger"' in queued.split('class="chat-end"', 1)[1]
    assert 'id="tools-mode"' not in queued and "conversation-promote" not in queued

    for session in ("previous-runner", "current-runner"):
        store.register_activation(
            activation_id=session, job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Explore"
        )
    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    monkeypatch.setattr(app, "available_templates", lambda *_a, **_kw: [{"name": "prime", "scope": "global"}])
    focused = masthead({"session": "current-runner"})
    # Each is its own titled group, no menu in the menu: tool calls, promotion, then the rarely used fork and past
    # sessions, and End chat.
    assert gear(focused) == [
        "session-gear",
        "chat-tools",
        "conversation-promote",
        "chat-actions",
        "chat-sessions",
        "chat-end",
    ]
    assert "<details" not in focused and "<summary>Actions</summary>" not in focused
    assert 'data-gear-title="Promote to storm"' in focused and 'data-gear-title="Past sessions"' in focused
    assert "Full conversation" in focused and f'href="{url}?session=previous-runner"' in focused
    with monkeypatch.context() as fork_ui:
        fork_ui.setattr(store, "fork_metadata", lambda job: {"parent_job_id": "parent"} if job == owner else {})
        forked = masthead({"session": "current-runner"})
        fork_button = forked.split('id="fork-conversation"', 1)[1].split("</button>", 1)[0]
        assert "disabled" in fork_button and "Nested forks are unavailable" in fork_button
        assert "conversation-promote" not in forked and "End chat" in forked

    store.close_conversation(conversation)
    closed = masthead({})
    # A closed chat's first thing is Reopen.
    assert gear(closed)[:2] == ["session-gear", "chat-end"] and "Reopen" in closed and "End chat" not in closed
    assert 'data-gear-title="Past sessions"' in closed and "conversation-promote" not in closed


@pytest.mark.parametrize(
    ("goal", "subgoals"), [("", []), ("Review changes to trunk.", []), ("", ["Keep the queue current."])]
)
def test_standing_watch_overview_shows_only_real_goals(console, tmp_path: Path, monkeypatch, goal, subgoals) -> None:
    app, runtime, _question = console
    job = "standing-review"
    runtime.store.register_bundle_job(
        job, "Standing review", "review:arrdem/source", project="arrdem/source", forge="https://git.tirefireind.us"
    )
    monkeypatch.setattr(app, "_instance", lambda: tmp_path)
    config = SimpleNamespace(goal=goal, trusted_ref="trunk", slots=1)
    monkeypatch.setattr(flow_page, "standing_targets", lambda _instance: {job: (config, None)})
    monkeypatch.setattr(app, "job_subgoals", lambda _store, _job: subgoals)
    page = _get(app.job_view, f"/jobs/{job}", {}, job_id=job)
    assert page.status_code == 200
    assert (b'<section class="flow-goal-section"' in page.body) == bool(goal or subgoals)
    assert (b'class="flow-goal" data-markdown' in page.body) == bool(goal)
    assert (b'<ol class="goal-subgoals">' in page.body) == bool(subgoals)
    for text in ([goal] if goal else []) + subgoals:
        assert text.encode() in page.body


def test_job_graph_starts_expanded_with_no_duplicate_heading(console, monkeypatch) -> None:
    app, _runtime, _question = console
    graph = dict(rule="review", manifest_id="test", nodes={}, edges={}, svg="<svg></svg>")
    monkeypatch.setattr(app, "_self_graph", lambda _job: graph)
    page = _get(app.job_view, "/jobs/demo-job", {}, job_id="demo-job")
    assert page.status_code == 200
    assert b'<details class="self-graph-wrap" open><summary>Storm graph</summary>' in page.body
    assert b'<section class="self-graph" aria-label="Storm graph"' in page.body
    assert b"<h2>Storm graph</h2>" not in page.body


def test_graph_pages_prefer_the_applied_drawing_to_the_saved_graph(console, monkeypatch) -> None:
    app, runtime, _question = console
    job = "saved-graph"
    seed_graph_job(
        runtime.store,
        job,
        "Saved graph job",
        "goal:contact-light/source",
        'workflow("saved", "Saved graph objective")\nnode("task", "Task", "work")\n',
    )
    monkeypatch.setattr(SavedGraph, "render_svg", lambda graph, _metrics: f'<svg id="{graph.name}"></svg>')
    monkeypatch.setattr(app, "_self_graph", lambda _job: None)

    def pages() -> tuple[bytes, bytes]:
        return (
            _get(app.workflow_view, f"/jobs/{job}/workflow", {}, job_id=job).body,
            _get(app.job_settings_view, f"/jobs/{job}/settings", {}, job_id=job).body,
        )

    for body in pages():
        assert b'<svg id="saved"></svg>' in body
        assert b"data-graph-portrait" not in body

    applied = dict(
        rule="review",
        manifest_id="applied-bundle",
        nodes={},
        edges={},
        svg='<svg id="applied-wide"></svg>',
        svg_tall='<svg id="applied-tall"></svg>',
    )
    monkeypatch.setattr(app, "_self_graph", lambda _job: applied)
    for body in pages():
        assert b'<svg id="applied-wide"></svg>' in body
        assert b'<template data-graph-portrait><svg id="applied-tall"></svg></template>' in body
        assert b'<svg id="saved"></svg>' not in body


def test_sidebar_fragment_tracks_agent_and_storm_lifecycle(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "live_sidebar_repo")))
    routes = {getattr(route, "path", None): getattr(route, "endpoint", None) for route in app.app.routes}
    project = {"project": "arrdem/source"}

    def fragment(query: dict[str, str] | None = None) -> bytes:
        response = _get(routes["/api/sidebar"], "/api/sidebar", project if query is None else query)
        assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
        assert b"<!doctype" not in response.body and b"<main" not in response.body
        return response.body

    page = _get(app.index, "/", project)
    assert b'data-refresh="/api/sidebar?project=arrdem%2Fsource"' in page.body
    assert b"Review the adapter" not in fragment()

    start = _post(routes["/api/agents"], "/api/agents", {"task": "Review the adapter <draft>", **project})
    assert start.status_code == 200
    made = json.loads(start.body)
    conversation, job, url = made["conversation_id"], made["job_id"], made["url"]
    link = f'href="{url}"'.encode()
    current = b' aria-current="page"'
    queued = fragment()
    assert link in queued and link + current not in queued
    assert b"Review the adapter &lt;draft&gt;" in queued and b"activity-queued" in queued
    assert b'class="sidebar-project open" data-project="arrdem/source"' in queued
    assert link + current in fragment({"conversation": conversation})

    entries = store.sidebar_entries()
    assert store.set_job_title(job, "Review the adapter interface")
    renamed = store.sidebar_entries()
    assert renamed != entries
    assert not store.set_job_title(job, " Review the adapter interface ")
    assert store.sidebar_entries() == renamed
    renamed_fragment = fragment({"conversation": conversation})
    assert b"Review the adapter interface" in renamed_fragment
    assert b"Review the adapter &lt;draft&gt;" not in renamed_fragment
    assert link + current in renamed_fragment

    store.register_activation(
        activation_id="fresh-runner", job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Review"
    )
    assert b"activity-live" in fragment({"conversation": conversation})

    promote = "/api/conversations/{conversation_id}/promote"
    reply = _post(routes[promote], promote, {"title": "Ship the adapter"}, conversation_id=conversation)
    assert reply.status_code == 200, reply.body
    storm_link = f'href="/jobs/{job}"'.encode()
    promoted = fragment()
    assert link not in promoted and storm_link in promoted
    assert f'href="/jobs/{job}?session=fresh-runner"'.encode() in promoted
    static_storm = fragment({"job": job})
    assert storm_link + current in static_storm
    assert f'href="/jobs/{job}?session=fresh-runner"'.encode() in static_storm
    assert b'<span class="agent-summary">Review</span>' in static_storm
    assert b'id="active-list"' not in static_storm and b'id="past-list"' not in static_storm

    demote = "/api/jobs/{job_id}/demote"
    reply = _post(routes[demote], demote, {}, job_id=job)
    assert reply.status_code == 200, reply.body
    demoted = fragment({"job": job})
    assert link in demoted and storm_link not in demoted and b'id="active-list"' not in demoted

    close = "/api/conversations/{conversation_id}/close"
    reply = _post(routes[close], close, {}, conversation_id=conversation)
    assert reply.status_code == 200
    store.set_session_status("fresh-runner", "archived")
    closed = fragment({"conversation": conversation})
    assert link + current in closed and b'activity-done" data-connected="false"' in closed
    # Closed and not open, it is the archive's: gone from the sidebar, not tucked behind "Show inactive".
    assert link not in fragment()


def test_sidebar_storm_rows_show_one_status_mark_and_list_the_prime_first(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    add_job(store, "sv-marks", "Burn down known failures", "goal:arrdem/source")
    for session, role, tasking in (
        ("marks-worker", "implementer", "Follow up the walk timeout"),
        ("marks-mender", "mender", "Recover the certified fixture"),
        ("marks-prime", "supervisor", "Coordinate the burndown"),
    ):
        store.register_activation(
            activation_id=session, job_id="sv-marks", role=role, task_ref=f"goal:{session}", tasking=tasking
        )
    store.append("marks-prime", "sv-marks", "agent_settled", {"type": "agent_settled"})
    store.append("marks-mender", "sv-marks", "tool_execution_start", {"type": "tool_execution_start", "toolName": "bash"})
    store.append("marks-worker", "sv-marks", "turn_start", {"type": "turn_start"})
    page = _sidebar(app, job="sv-marks")
    start = page.index('data-flow-id="sv-marks"')
    storm = page[start : page.index("</li>\n</ul>", start)]
    # The storm's line is its title, then one mark: the busiest phase, its count of each phase in its title.
    line = storm[: storm.index("</a>")]
    assert re.findall(r'<span class="([^"]*)"', line) == [
        "flow-title",
        "live-indicator status-mark activity activity-live",
        "flow-attention",
    ]
    assert 'data-phase="tool" title="Goals · 1 working · 1 model working · 1 live &amp; idle"' in line
    # Under it, its prime first, then its workers; each with the same mark.
    rows = re.findall(r'href="/jobs/sv-marks\?session=([\w-]+)"', storm)
    assert rows == ["marks-prime", "marks-worker", "marks-mender"]
    assert storm.count("live-indicator status-mark") == 4


def test_sidebar_crowns_apex_sessions_and_flags_primes_left_of_their_names(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "glyph_repo")))
    apex = create_agent(store, task="Steer the storms", mode="implementer")
    looking = create_agent(store, task="Look into the flake", mode="investigate")
    # A delegated chat may use the same mode but has no director authority or crown.
    spawned = create_agent(store, task="Spawned helper", mode="implementer", parent_job_id=apex["job_id"])
    add_job(store, "sv-flagged", "Burn down known failures", "goal:arrdem/source")
    for session, role in (("flag-prime", "supervisor"), ("flag-worker", "mender")):
        store.register_activation(
            activation_id=session, job_id="sv-flagged", role=role, task_ref=f"goal:{session}", tasking=session
        )
    directors = store.cross_job_authorities()
    assert apex["job_id"] in directors
    assert looking["job_id"] not in directors
    assert spawned["job_id"] not in directors
    page = _sidebar(app, job="sv-flagged")
    crown = '<svg class="role-glyph role-apex" viewBox="0 0 16 16" role="img" aria-label="Apex"><title>Apex</title>'
    pennant = '<svg class="role-glyph role-prime" viewBox="0 0 16 16" role="img" aria-label="Prime"><title>Prime</title>'
    # The apex chat's crown is the first thing in its name, left of it; a chat that is not apex has none.
    assert re.search(rf'<span class="flow-title">{re.escape(crown)}.*?</svg>Steer the storms</span>', page)
    assert '<span class="flow-title">Look into the flake</span>' in page
    assert '<span class="flow-title">Spawned helper</span>' in page
    # The storm's prime carries the pennant left of its summary; its worker, nothing; the storm's own row, nothing.
    assert re.search(rf'<span class="agent-summary">{re.escape(pennant)}.*?</svg>flag-prime</span>', page)
    assert '<span class="agent-summary">flag-worker</span>' in page
    assert '<span class="flow-title">Burn down known failures</span>' in page
    assert page.count(crown) == 1  # Only the apex chat; the fixture's demo storm's prime has its own pennant.


def test_conversation_history_backfills_across_goal_runners_without_other_agents(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    store.add_project(path=str(_checkout(tmp_path / "history_repo", default="trunk")))
    made = create_agent(store, task="Keep the history", mode="implementer")
    owner = made["job_id"]
    expected = []
    for session_id, size in (("first", 29), ("second", 28), ("current", 27)):
        store.register_activation(
            activation_id=session_id, job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Chat"
        )
        for i in range(size):
            event = store.append(session_id, owner, "message_end", {"message": {"role": "user", "content": str(i)}})
            expected.append(event["seq"])
        if session_id != "current":
            store.set_session_status(session_id, "archived")
    store.register_activation(
        activation_id="helper", job_id=owner, role="implementer", task_ref="task:1", tasking="Other transcript"
    )
    store.append("helper", owner, "message_end", {"message": {"role": "assistant", "content": "Do not stitch"}})
    store.set_session_status("helper", "archived")

    conversation = made["conversation_id"]
    path = f"/api/conversations/{conversation}/events"
    page = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    assert path.encode() in page.body
    cursor = int(re.search(rb"let oldest=(\d+)", page.body)[1])
    shown = [event["seq"] for event in _initial_events(page)]
    assert shown == expected[-25:]
    with TestClient(Starlette(routes=app.app.routes)) as client:
        while cursor is not None:
            response = client.get(path, params={"before": cursor})
            assert response.status_code == 200
            history = response.json()
            shown[:0] = [event["seq"] for event in history["items"]]
            next_cursor = history["next_before"]
            assert next_cursor is None or next_cursor < cursor
            cursor = next_cursor
        assert shown == expected

        focus = client.get(made["url"], params={"session": "current"})
        assert "/api/sessions/current/events" in focus.text and path not in focus.text
        single = client.get("/api/sessions/current/events", params={"before": shown[-25]})
        assert [event["seq"] for event in single.json()["items"]] == expected[-27:-25]


def test_loose_conversation_keeps_its_bookmarks_after_its_runner_changes(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    store = runtime.store
    checkout = _checkout(tmp_path / "bookmarks_repo", default="trunk")
    store.add_project(path=str(checkout))
    made = create_agent(store, task="Try the adapter", mode="implementer")
    conversation = made["conversation_id"]
    owner = made["job_id"]
    for session in ("first", "replacement"):
        store.register_activation(
            activation_id=session, job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Try the adapter"
        )
    store.set_session_status("first", "archived")
    asyncio.run(runtime.emit("first", "delivery", status="linked"))
    event = store.console_events_page("first", limit=1)["items"][-1]["seq"]

    latest = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    _assert_inline_session(latest.body.decode(), "replacement")
    bookmarked = _get(app.session_view, "/sessions/first", {"event": str(event)}, session_id="first")
    assert bookmarked.headers["location"] == f"{made['url']}?session=first&event={event}"
    historical = _get(
        app.conversation_view, made["url"], {"session": "first", "event": str(event)}, conversation_id=conversation
    )
    assert b'data-session-id="first"' in historical.body
    assert b"<iframe" not in historical.body and b'id="composer"' not in historical.body
    assert _initial_events(historical)[-1]["seq"] == event
    transcript = _get(app.session_view, "/sessions/first", {"embed": "1", "event": str(event)}, session_id="first")
    assert transcript.status_code == 200
    assert f"{made['url']}?session=first".encode() in transcript.body
    assert _initial_events(transcript)[-1]["seq"] == event
    legacy = _get(app.job_view, f"/jobs/{owner}", {"session": "first", "event": str(event)}, job_id=owner)
    assert legacy.headers["location"] == bookmarked.headers["location"]
    for route, view in (
        ("settings", app.job_settings_view),
        ("workflow", app.workflow_view),
        ("effectiveness", app.effectiveness_view),
    ):
        old_page = _get(view, f"/jobs/{owner}/{route}", {}, job_id=owner)
        assert old_page.headers["location"] == made["url"]

    question = asyncio.run(
        runtime.question(
            owner, "Adapter contract", "Should it stay private?", details=DETAILS, session_id="replacement"
        )
    )
    question_url = f"{made['url']}?session=replacement&question={question}"
    notice = next(item for item in store.needs_attention() if item["consultation_id"] == question)
    assert notice["url"] == question_url
    consultation = _get(app.consultation_view, f"/consultations/{question}", {}, consultation_id=question)
    assert consultation.headers["location"] == question_url



def test_tool_calls_show_as_people_read_them() -> None:
    """Scripts, Pi's JS API, edits as diffs, writes and briefs, from calls shaped as agents make them (tool_view.mjs)."""
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_name("tool_view.mjs"))], check=True)


def test_file_mentions_are_known_by_their_paths() -> None:
    """Which code spans and links in a reply name files, and how they are marked to open (file_view.mjs)."""
    subprocess.run([os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_name("file_view.mjs"))], check=True)

def test_session_counts_and_folds_pending_tools_during_replay_and_live_feed(console, monkeypatch) -> None:
    app, runtime, _question = console
    session = "tool-count-session"

    async def snapshot():
        # Pi holds a message sent before the page was opened, for the agent's next turn.
        return {
            "capabilities": ["cancel_tool_call"],
            "tool_timeouts": {"bash": 600},
            "last_sequence": 100,
            "queued_prompts": [
                {"key": "held-paste", "text": "E   assert response.status == 200", "truncated": True},
                {"key": None, "text": "Held from before the reload.", "truncated": False},
            ],
        }

    monkeypatch.setattr(runtime, "runner_client", lambda _session: SimpleNamespace(snapshot=snapshot))
    runtime.store.register_activation(
        activation_id=session, job_id="demo-job", role="implementer", task_ref="goal:demo-job", tasking="Demo"
    )
    for _ in range(30):
        runtime.store.append(session, "demo-job", "delivery", {"status": "historical"})
    for kind, payload in (
        ("tool_execution_start", {"toolCallId": "before-reply"}),
        ("tool_execution_end", {"toolCallId": "before-reply"}),
        (
            "message_end",
            {"message": {"role": "assistant", "content": "Checking [the conversation](/conversations/other) now."}},
        ),
        ("tool_execution_start", {"toolCallId": "after-reply"}),
        ("tool_execution_end", {"toolCallId": "after-reply"}),
        ("tool_execution_start", {"toolCallId": "large", "toolName": "bash", "args": {"command": "x" * 70_000}}),
    ):
        asyncio.run(runtime.emit(session, kind, **payload))
    page = _get(app.job_view, "/jobs/demo-job", {"session": session}, job_id="demo-job")
    assert page.status_code == 200
    marked = Path(app.__file__).with_name("static") / "vendor" / "marked.js"
    seq = _initial_events(page)[-1]["seq"]
    event = _get(app.session_event_detail, f"/api/sessions/{session}/events/{seq}", {}, session_id=session, seq=seq)
    assert event.status_code == 200
    result = subprocess.run(
        [os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_name("session_tool_count.mjs")), str(marked)],
        input=json.dumps({"html": page.body.decode(), "tool_start": json.loads(event.body)}).encode(),
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode()


def test_a_storm_drawn_before_its_prime_gains_the_prime_tab_from_the_sessions_feed(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    job = "sv-new"
    url = f"/jobs/{job}"
    add_job(store, job, "Just started", "goal:arrdem/source")

    def seed(session_id: str, role: str, day: int) -> None:
        # Historical classes still exist in SQLite even if they cannot be dispatched now.
        with store.q.transaction(mode="IMMEDIATE") as tx:
            tx.register_session(
                id=session_id,
                job_id=job,
                session_class=role,
                status="running",
                daemon=role.capitalize(),
                task_ref="",
                tasking="",
            )
            store.db.execute(
                "UPDATE agent_session SET started_at=? WHERE id=?", (f"2026-12-{day:02} 00:00:00", session_id)
            )

    seed("worker", "implementer", 19)
    seed("unknown", "legacy-helper", 20)
    with TestClient(Starlette(routes=app.app.routes)) as client:
        assert "data-prime-tab" not in client.get(url).text
        with client.websocket_connect(f"/ws/jobs/{job}/sessions") as ws:
            assert ws.receive_json()["coordinator_tab"] is None
            seed("old-coordinator", "orchestrator", 17)
            ws.send_text("poll")
            assert ws.receive_json()["coordinator_tab"] == {"ref": "old-coordinator", "label": "Orchestrator"}
            seed("new-coordinator", "supervisor", 18)
            ws.send_text("poll")
            packet = ws.receive_json()
        tab = packet["coordinator_tab"]
        assert tab == {"ref": "new-coordinator", "label": "Prime"}
        drawn = client.get(url, params={"session": tab["ref"]}).text
        assert f'<a href="{url}?session={tab["ref"]}" data-prime-tab aria-current="page">Prime</a>' in drawn
        initial = json.loads(
            re.search(r'<script id="initial-sessions" type="application/json">(.*?)</script>', drawn)[1]
        )
        stored = {row["id"]: row for row in store.console_sessions_with_activity(job)}
        by_id = {row["id"]: row for row in initial}
        live = {row["id"]: row for row in packet["sessions"]}
        expected = {
            "new-coordinator": ("supervisor", "prime", False),
            "old-coordinator": ("orchestrator", "orchestrator", False),
            "unknown": ("legacy-helper", "legacy-helper", False),
            "worker": ("implementer", "interactive implementer", True),
        }
        for rows in (by_id, live):
            assert {
                sid: (row["persona"], row["summary_label"], row["interactive"]) for sid, row in rows.items()
            } == expected
            assert all("session_class" not in row for row in rows.values())
        for sid, (session_class, _, _) in expected.items():
            session = store.console_session(sid)
            assert session["session_class"] == stored[sid]["session_class"] == session_class
            assert "persona" not in stored[sid] and "persona" not in session
            assert by_id[sid]["display_name"] == live[sid]["display_name"] == stored[sid]["display_name"]
            assert live[sid]["display_name"] != live[sid]["daemon"]
        assert "orchestrator orchestrator " in drawn.lower()  # Search includes both the raw class and display label.
    project = next(section for section in navigation(store)["projects"] if section["name"] == "arrdem/source")
    [storm] = project["flows"]
    assert [(row["id"], row["role"], row["glyph"]) for row in storm["agents"]] == [
        ("old-coordinator", "orchestrator", "prime"),
        ("new-coordinator", "prime", "prime"),
        ("worker", "implementer", None),
        ("unknown", "legacy-helper", None),
    ]

    script = Path(app.__file__).with_name("static") / "storm_tabs.js"
    result = subprocess.run(
        [
            os.environ["FIRESTORM_TEST_NODE"],
            str(Path(__file__).with_name("storm_tabs.mjs")),
            str(script),
            json.dumps(tab),
        ],
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode()


def test_session_composer_uses_an_accessible_name_without_a_visible_reply_label(console) -> None:
    app, _runtime, _question = console
    page = _get(app.session_view, "/sessions/buer-001", {"embed": "1"}, session_id="buer-001")
    assert b'<label for="reply">' not in page.body
    assert b'<textarea id="reply" rows="3" aria-label="Message to agent" placeholder=' in page.body
    # The standalone host has no shell: the pane brings the sheet its model chip opens, before the chip.
    body = page.body.decode()
    sheets, chip = body.find('src="/app/sheets.js'), body.find('src="/app/chat_settings.js')
    assert 0 <= sheets < chip < body.index('<script id="session-pane-script">')


def test_consultation_accepts_omitted_legacy_fields_and_persists_who_acts(console) -> None:
    app, runtime, _ = console
    options = [
        {**option, "who_acts": actor} for option, actor in zip(DETAILS["options"], ["agent", "director"], strict=True)
    ]
    response = _post(
        app.ask,
        "/api/question",
        {
            "job_id": "demo-job",
            "title": "Ship the adapter",
            "question": "The new adapter is ready.",
            "decision_needed": "Who should ship the adapter?",
            "options": options,
        },
    )
    assert response.status_code == 200, response.body
    item = runtime.store.consultation_detail(json.loads(response.body)["consultation_id"])
    assert item["understanding"] == item["unresolved_reason"] == ""
    assert [option["who_acts"] for option in item["options"]] == ["agent", "director"]


@pytest.mark.parametrize("actor", [None, "owner", ["agent"]])
def test_consultation_rejects_invalid_who_acts(console, actor) -> None:
    app, _, _ = console
    response = _post(
        app.ask,
        "/api/question",
        {
            **DETAILS,
            "job_id": "demo-job",
            "title": "Ship the adapter",
            "question": "The new adapter is ready.",
            "options": [{**DETAILS["options"][0], "who_acts": actor}, DETAILS["options"][1]],
        },
    )
    assert response.status_code == 409
    assert "who_acts" in json.loads(response.body)["error"]


def test_standalone_consultation_orders_context_and_options_without_empty_legacy_sections(console) -> None:
    app, runtime, question = console
    consultation = runtime.store.consultation_detail(question)
    consultation.update(
        question="**Context**\n\n- Verify <the contract>.",
        understanding="",
        unresolved_reason="",
        evidence_refs=["docs/adapter.md"],
    )
    consultation["options"][0]["who_acts"] = "director"
    page = app.render(
        "consultation.html",
        consultation=consultation,
        job=runtime.store.job("demo-job"),
        session=runtime.store.console_session("buer-001"),
        pending_applications=0,
    ).body.decode()
    assert "data-markdown>**Context**\n\n- Verify &lt;the contract&gt;." in page
    assert "/app/markdown.js" in page
    assert "Agent's current understanding" not in page
    assert "Why standing instructions" not in page
    assert page.count('class="consultation-option-actor"') == 1
    assert "Director acts" in page
    markers = ["<h1>Adapter contract", "<h2>Context", "<h2>Decision needed", "Keep private", "docs/adapter.md"]
    assert [page.index(marker) for marker in markers] == sorted(page.index(marker) for marker in markers)
    assert page.count('class="choose"') == 2


def test_consultation_reply_and_ignore_endpoints(console) -> None:
    app, runtime, question = console
    resp = _post(
        app.consultation_reply,
        f"/api/consultations/{question}/reply",
        {"expected_revision": 1, "idempotency_key": "free-text", "option_id": None, "message": "API team owns this."},
        consultation_id=question,
    )
    assert resp.status_code == 200
    assert runtime.store.consultation_by_id(question)["state"] == "discussing"

    revision = runtime.store.consultation_by_id(question)["revision"]
    ignored = _post(
        app.consultation_ignore,
        f"/api/consultations/{question}/ignore",
        {"expected_revision": revision, "note": "  Keep it private.  "},
        consultation_id=question,
    )
    assert json.loads(ignored.body) == {"ok": True, "question_state": "ignored"}
    assert "Keep it private." in runtime.store.q.reply(idempotency_key=f"ignore:{question}").message


def test_projects_page_mount_update_and_remove(console, tmp_path: Path) -> None:
    app, runtime, _question = console
    checkout = _checkout(tmp_path / "mounted" / "source", default="trunk")

    def call_api(method: str, body: dict | None = None):
        raw = json.dumps(body).encode() if body is not None else b""
        sent = False

        async def receive():
            nonlocal sent
            if sent:
                return {"type": "http.request", "body": b"", "more_body": False}
            sent = True
            return {"type": "http.request", "body": raw, "more_body": False}

        request = Request(
            {
                "type": "http",
                "method": method,
                "scheme": "http",
                "path": "/api/projects",
                "query_string": b"",
                "headers": [(b"content-type", b"application/json")],
                "path_params": {},
            },
            receive=receive,
        )
        return asyncio.run(app.projects_api(request))

    assert json.loads(call_api("GET").body) == {"projects": []}
    added = call_api("POST", {"path": str(checkout), "stormfile_path": "Stormfile"})
    assert added.status_code == 200
    assert json.loads(added.body)["project"]["name"] == "arrdem/source"

    page = _get(app.projects_view, "/projects", {})
    assert page.status_code == 200 and b"arrdem/source" in page.body and b"Remove" in page.body

    updated = call_api("PATCH", {"path": str(checkout), "stormfile_path": "ops/Stormfile"})
    assert updated.status_code == 200
    assert json.loads(updated.body)["project"]["stormfile_path"] == "ops/Stormfile"

    cleared = call_api("PATCH", {"path": str(checkout), "stormfile_path": ""})
    assert cleared.status_code == 200
    assert json.loads(cleared.body)["project"]["stormfile_path"] == ""
    assert json.loads(call_api("GET").body)["projects"][0]["stormfile_path"] == ""

    removed = call_api("DELETE", {"path": str(checkout)})
    assert removed.status_code == 200
    assert json.loads(call_api("GET").body) == {"projects": []}
    assert call_api("DELETE", {"path": str(checkout)}).status_code == 409


def test_storms_page_states_dispatch_managed_storms_from_their_rows(console) -> None:
    app, runtime, _ = console
    store = runtime.store
    add_job(store, "live-storm", "Live storm", "goal:o/live", dispatch_managed=True)
    store.register_activation(
        activation_id="live-001", job_id="live-storm", role="supervisor", task_ref="goal:live-storm", tasking="Go"
    )
    add_job(store, "quiet-storm", "Quiet storm", "goal:o/quiet", dispatch_managed=True)
    add_job(store, "held-storm", "Held storm", "goal:o/held", dispatch_managed=True)
    store.set_job_state("held-storm", "paused")

    response = _get(app.jobs_view, "/jobs", {})

    assert response.status_code == 200
    rows = {
        title: state
        for title, state in re.findall(
            r'<strong>([^<]+)</strong>.*?<span class="state">([^<]+)</span>', response.body.decode()
        )
    }
    assert rows["Live storm"] == "running"
    assert rows["Quiet storm"] == "idle"
    assert rows["Held storm"] == "paused"


def _native_line(path: Path, entry: dict) -> int:
    with path.open("ab") as file:
        file.write(json.dumps(entry).encode() + b"\n")
        return file.tell()


def _native_message(text: str) -> dict:
    return {
        "type": "message",
        "timestamp": "2026-01-01T00:00:00Z",
        "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
    }


def test_native_slices_fence_shared_transcript_and_preserve_legacy_reads(console, tmp_path):
    app, runtime, _ = console
    store = runtime.store
    native = tmp_path / "timestamp_pi-id.jsonl"
    _native_line(native, {"type": "session", "version": 3, "id": "pi-id"})
    for i in range(30):
        _native_line(native, _native_message(f"older body {i}"))
    split = _native_line(native, _native_message("first activation"))
    end = _native_line(native, _native_message("resumed activation"))

    def register(sid, start):
        return {
            "type": "runner_ready",
            "activation_id": sid,
            "sequence": 1,
            "transcript": {"path": str(native), "native_session_id": "pi-id", "start_offset": start},
        }

    # An old web stored runner_ready as an ordinary journal event. The new reader
    # recovers the boundary without needing to rewind the operational cursor.
    first = "buer-001"
    store.append(first, "demo-job", "runner_ready", register(first, 0))
    runtime.prepare_transcript([first])
    for sid in ("resume", "old-host"):
        store.register_activation(
            activation_id=sid, job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking=sid
        )
    assert store.append_runner_event("resume", register("resume", split))
    assert not store.append_runner_event("resume", register("resume", split))
    store.append_runner_event(
        "resume", {"type": "runner_stopped", "activation_id": "resume", "sequence": 2, "transcript_end_offset": end}
    )
    _native_line(native, _native_message("a later writer"))
    store.append(first, "demo-job", "message_end", {"message": {"role": "assistant", "content": "mirror"}})
    store.append("old-host", "demo-job", "message_end", {"message": {"role": "assistant", "content": "legacy"}})

    def read(sid, **query):
        return json.loads(_get(app.session_events, f"/api/sessions/{sid}/events", query, session_id=sid).body)

    older, newer = read(first), read("resume")
    assert "first activation" in str(older) and "resumed activation" not in str(older) and "mirror" not in str(older)
    assert "resumed activation" in str(newer) and "first activation" not in str(newer)
    assert "a later writer" not in str(newer)
    assert older["has_earlier"]
    earlier = read(first, before=older["next_before"])
    assert "older body 0" in str(earlier) and "first activation" not in str(earlier)
    assert "legacy" in str(read("old-host"))
    assert str(read("resume", after="0", native_after="0")["items"]).count("resumed activation") == 1
    key = next(item["seq"] for item in newer["items"] if item["type"] == "message_end")
    assert _get(app.session_event_detail, "/detail", {}, session_id=first, seq=key).status_code == 404
    assert _get(app.session_event_detail, "/detail", {}, session_id="resume", seq=key).status_code == 200

    # MCP uses the same slice/point cursor rather than looking up mirrored bodies.
    lookout = build_lookout(lambda: runtime)
    mcp = asyncio.run(lookout._tool_manager.call_tool("transcript", {"session_id": "resume", "after": None}))
    assert [item["text"] for item in mcp["items"]] == ["resumed activation"]
    assert mcp["next_after"] == key


def test_numeric_console_reconnects_and_catches_up_after_a_web_upgrade(console, tmp_path, monkeypatch):
    app, runtime, _ = console
    sid = "buer-001"
    native = tmp_path / "timestamp_pi-id.jsonl"
    _native_line(native, {"type": "session", "version": 3, "id": "pi-id"})
    _native_line(native, _native_message("committed before upgrade"))
    runtime.store.append_runner_event(
        sid,
        {
            "type": "runner_ready",
            "activation_id": sid,
            "sequence": 1,
            "transcript": {"path": str(native), "native_session_id": "pi-id", "start_offset": 0},
        },
    )
    after = runtime.store.console_events_after(sid, 0)[-1]["seq"]
    last_native = 1  # The running trunk pane has already displayed this row.

    async def accept():
        pass

    async def feed(_ws, poll):
        nonlocal last_native
        frames, more = await poll()
        assert not more
        (frame,) = frames
        assert frame["type"] == "transcript_cursor"
        assert type(frame["native_after"]) is int
        # Trunk's Math.max would turn a pi:<segment>:<row> cursor into NaN.
        last_native = max(last_native, frame["native_after"])
        assert last_native == 1
        assert await poll() == ([], False)

    monkeypatch.setattr(app, "_serve_feed", feed)
    monkeypatch.setattr(runtime, "runner_client", lambda _: None)
    for _ in range(2):
        ws = SimpleNamespace(
            path_params={"session_id": sid},
            scope={"query_string": f"after={after}&native_after={last_native}".encode()},
            accept=accept,
        )
        asyncio.run(app.websocket(ws))

    end = _native_line(native, _native_message("final reply after upgrade"))
    runtime.store.append_runner_event(
        sid, {"type": "runner_stopped", "activation_id": sid, "sequence": 2, "transcript_end_offset": end}
    )
    runtime.store.set_session_status(sid, "archived")
    response = _get(
        app.session_events,
        f"/api/sessions/{sid}/events",
        {"after": str(after), "native_after": str(last_native)},
        session_id=sid,
    )
    assert response.status_code == 200
    page = json.loads(response.body)
    assert page["native_after"] == 2
    assert [e["message"]["content"][0]["text"] for e in page["items"] if e["type"] == "message_end"] == [
        "final reply after upgrade"
    ]


def test_forward_readers_drain_the_planner_before_an_unforked_executor(console, tmp_path, monkeypatch):
    app, runtime, _ = console
    store, sid = runtime.store, "buer-001"
    planner = tmp_path / "planner_plan-id.jsonl"
    executor = tmp_path / "executor_exec-id.jsonl"

    def receipt(sequence, kind, **fields):
        store.append_runner_event(sid, {"activation_id": sid, "sequence": sequence, "type": kind, **fields})

    def ready(sequence, path, native_id):
        _native_line(path, {"type": "session", "version": 3, "id": native_id})
        receipt(
            sequence, "runner_ready", transcript={"path": str(path), "native_session_id": native_id, "start_offset": 0}
        )

    def http(cursor, after=0, *, segmented=True):
        query = {"after": str(after), "native_after": str(cursor)}
        if segmented:
            query["native_cursor"] = "segment"
        return _get(app.session_events, f"/api/sessions/{sid}/events", query, session_id=sid)

    def replies(items):
        return [item["message"]["content"][0]["text"] for item in items if item["type"] == "message_end"]

    ready(1, planner, "plan-id")
    for i in range(12):
        _native_line(planner, _native_message(f"first {i}"))
    old = json.loads(http(0).body)
    cursor = old["native_after"]
    after = max((e["seq"] for e in old["items"] if isinstance(e["seq"], int)), default=0)
    assert replies(old["items"]) == [f"first {i}" for i in range(12)]
    lookout = build_lookout(lambda: runtime)

    async def mcp(after, limit=30):
        return await lookout._tool_manager.call_tool("transcript", {"session_id": sid, "after": after, "limit": limit})

    old_mcp = asyncio.run(mcp(0))["next_after"]
    expected = [*(f"last {i}" for i in range(82)), "executor's reply"]

    async def live_snapshot():
        if not executor.exists():
            return {}
        return {
            "ok": True,
            "path": str(executor),
            "frames": [
                {"key": "assistant", "base_committed_offset": executor.stat().st_size, "text": "live on the executor"},
            ],
        }

    async def feed(_ws, poll):
        # The session socket is already waiting on the planner when it closes.
        frames, more = await poll()
        assert not more and not replies(frames)
        for i in range(82):
            tail = _native_line(planner, _native_message(f"last {i}"))
        receipt(2, "phase_handoff_started", transcript_end_offset=tail, native_session_id="plan-id")
        _native_line(planner, _native_message("discarded after the cut"))
        ready(3, executor, "exec-id")  # The fresh file starts at sequence zero again.
        _native_line(executor, _native_message("executor's reply"))
        actual = []
        for _ in range(4):
            frames, more = await poll()
            actual.extend(replies(frames))
            if not more:
                assert frames[-1]["type"] == "live_transcript"
                assert frames[-1]["frames"][0]["text"] == "live on the executor"
                break
            assert not any(frame["type"] == "live_transcript" for frame in frames)
        assert actual == expected
        frames, more = await poll()
        assert not more and not replies(frames)

    async def accept():
        pass

    monkeypatch.setattr(app, "_serve_feed", feed)
    monkeypatch.setattr(runtime, "runner_client", lambda _: SimpleNamespace(live_transcript=live_snapshot))
    ws = SimpleNamespace(
        path_params={"session_id": sid},
        scope={"query_string": f"after={after}&native_after={cursor}&native_cursor=segment".encode()},
        accept=accept,
    )
    asyncio.run(app.websocket(ws))

    actual = []
    for _ in range(4):
        page = json.loads(http(cursor, after).body)
        actual.extend(replies(page["items"]))
        cursor = page["native_after"]
        after = max((e["seq"] for e in page["items"] if isinstance(e["seq"], int)), default=after)
        if not page["has_more"]:
            break
    assert actual == expected
    assert not replies(json.loads(http(cursor, after).body)["items"])
    assert http(old["native_after"].rsplit(":", 1)[-1], after).status_code == 400  # Ambiguous bare sequence.
    assert http(0, after, segmented=False).status_code == 400  # No numeric continuation across files.

    async def read_mcp():
        actual, cursor = [], old_mcp
        for _ in range(5):
            page = await mcp(cursor)
            actual.extend(item["text"] for item in page["items"])
            cursor = page["next_after"]
            if not page["more"]:
                break
        assert actual == expected
        assert not (await mcp(cursor))["items"]
        latest = await mcp(None, limit=2)
        assert [item["text"] for item in latest["items"]] == expected[-2:]

    asyncio.run(read_mcp())


def test_forward_reader_waits_on_a_prefix_only_fork(console, tmp_path):
    app, runtime, _ = console
    sid = "buer-001"
    native = tmp_path / "executor_exec-id.jsonl"
    _native_line(native, {"type": "session", "version": 3, "id": "exec-id"})
    prefix = _native_line(native, _native_message("inherited reply"))
    runtime.store.append_runner_event(
        sid,
        {
            "type": "runner_ready",
            "activation_id": sid,
            "sequence": 1,
            "transcript": {"path": str(native), "native_session_id": "exec-id", "start_offset": prefix},
        },
    )
    after = runtime.store.console_events_after(sid, 0)[-1]["seq"]

    def page(cursor):
        query = {"after": str(after), "native_after": str(cursor), "native_cursor": "segment"}
        return json.loads(_get(app.session_events, f"/api/sessions/{sid}/events", query, session_id=sid).body)

    waiting = page(0)
    assert not waiting["items"] and not waiting["has_more"]
    assert waiting["committed_offset"] == prefix
    _native_line(native, _native_message("executor reply"))
    (reply,) = page(waiting["native_after"])["items"]
    assert reply["message"]["content"][0]["text"] == "executor reply"


def test_startup_does_not_visit_archives_but_targeted_read_drains_legacy(console, tmp_path, monkeypatch):
    app, runtime, _ = console
    roots = tmp_path / "activations"
    runtime.runner_root = roots
    sid = "old-offline"
    runtime.store.register_activation(
        activation_id=sid, job_id="demo-job", role="supervisor", task_ref="goal:demo-job", tasking="Old"
    )
    with runtime.store.db:
        runtime.store.db.execute("UPDATE agent_session SET status = 'archived' WHERE id = ?", (sid,))
    journal = EventJournal(roots / sid / "events.jsonl", sid)
    journal.append({"type": "message_end", "message": {"role": "assistant", "content": "not yet drained"}})
    original = runtime._replay_runner_journal
    visited = []

    def drain(session_id):
        visited.append(session_id)
        original(session_id)

    monkeypatch.setattr(runtime, "_replay_runner_journal", drain)
    asyncio.run(runtime._reconcile_runners())
    assert visited == ["buer-001"]
    assert runtime.store.console_session(sid)["runner_cursor"] == 0
    page = _get(app.session_events, "/history", {}, session_id=sid)
    assert b"not yet drained" in page.body
    assert visited == ["buer-001", sid]


@pytest.mark.parametrize("exit_mode", ["managed", "orphan", "legacy"])
def test_archive_drains_observed_runner_through_exit(console, tmp_path, monkeypatch, exit_mode):
    _, runtime, _ = console
    sid = "buer-001"
    roots = tmp_path / "activations"
    runtime.runner_root = roots
    journal = EventJournal(roots / sid / "events.jsonl", sid)
    started = journal.append({"type": "runner_started"})
    exited = False
    if exit_mode != "legacy":
        # Use the current driver layout for managed runners, and the in-place
        # birth marker for an orphan left behind by an older dispatcher.
        driver = tmp_path / "driver" / sid if exit_mode == "managed" else roots / sid
        driver.mkdir(parents=True, exist_ok=True)
        write_birth_marker(driver / "birth.json", activation_id=sid, runner_sequence=started["sequence"])
        monkeypatch.setattr(app_module, "runner_pid_absent", lambda pid: exited)

    asyncio.run(runtime._reconcile_runners())
    with runtime.store.db:
        runtime.store.db.execute("UPDATE agent_session SET status = 'archived' WHERE id = ?", (sid,))
    # There are no sockets to reconnect to, but the producer hasn't exited.
    asyncio.run(runtime._reconcile_runners())
    assert runtime.store.console_session(sid)["runner_cursor"] == started["sequence"]
    assert runtime._retiring_runners == {sid}

    reply = journal.append({"type": "message_end", "message": {"role": "assistant", "usage": {"output": 19}}})
    if exit_mode == "legacy":
        journal.append({"type": "runner_stopped"})
    elif exit_mode == "managed":
        # Even on graceful shutdown the usage may arrive in a separate tick
        # from the stop record, without a pane or MCP consumer opening history.
        asyncio.run(runtime._reconcile_runners())
        assert runtime.store.console_session(sid)["runner_cursor"] == reply["sequence"]
        assert runtime._retiring_runners == {sid}
        journal.append({"type": "runner_stopped"})
        asyncio.run(runtime._reconcile_runners())
        assert runtime._retiring_runners == {sid}
    last_sequence = journal.sequence
    exited = True  # A killed orphan may never write runner_stopped.
    asyncio.run(runtime._reconcile_runners())
    assert runtime.store.console_session(sid)["runner_cursor"] == last_sequence
    assert not runtime._retiring_runners
    assert sid not in runtime.journal_stamps
    calls = runtime.store.uq.model_calls_for_activation(activation_id=sid).fetchall()
    assert [call.output_tokens for call in calls] == [19]
    feed = read_events(runtime.store, None, EventFilters(job_id="demo-job"))["events"]
    sources = [event["source"] for event in feed if event["session_id"] == sid]
    assert sources.count("runner_stopped") == int(exit_mode != "orphan")
    assert "message_end" not in sources

    def unexpected_replay(*_, **__):
        pytest.fail("a drained retired runner should not be rediscovered")

    monkeypatch.setattr(runtime, "_replay_runner_journal", unexpected_replay)
    asyncio.run(runtime._reconcile_runners())


@pytest.mark.parametrize("commit_before_final_delta", [True, False], ids=["late-delta", "late-append"])
def test_native_ws_restart_hands_off_racing_commit_without_replaying_live_frame(
    console, tmp_path, monkeypatch, commit_before_final_delta
):
    app, runtime, _ = console
    sid = "buer-001"
    native = tmp_path / "timestamp_pi-id.jsonl"
    _native_line(native, {"type": "session", "version": 3, "id": "pi-id"})
    offset = _native_line(native, _native_message("committed before restart"))
    runtime.store.append_runner_event(
        sid,
        {
            "type": "runner_ready",
            "activation_id": sid,
            "sequence": 1,
            "transcript": {"path": str(native), "native_session_id": "pi-id", "start_offset": 0},
        },
    )
    after = runtime.store.console_events_after(sid, 0)[-1]["seq"]

    host = RunnerHost(
        activation_id=sid,
        cwd=tmp_path,
        session_dir=tmp_path,
        journal_path=tmp_path / "events.jsonl",
        control_socket=tmp_path / "control",
        events_socket=tmp_path / "events",
        driver_socket=tmp_path / "driver",
    )
    host._transcript_path = native
    completed = _native_message("partial response completed")

    async def text(delta):
        await host._on_pi_event(
            {"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": delta}}
        )

    class Runner:
        commit = False

        async def live_transcript(self):
            if self.commit:
                _native_line(native, completed)
                if commit_before_final_delta:
                    # Pi's append can beat the runner's read of the final delta from RPC stdout.
                    await text(" completed")
                assert host._live_transcript.snapshot() == [
                    {"key": "assistant", "base_committed_offset": offset, "text": "partial response completed"}
                ]
            return {"ok": True, "path": str(native), "frames": host._live_transcript.snapshot()}

    runner = Runner()
    restarted = Runtime()
    monkeypatch.setattr(app, "runtime", restarted)
    monkeypatch.setattr(restarted, "runner_client", lambda _sid: runner)
    batches = []

    async def one_poll(_ws, poll):
        frames, more = await poll()
        assert not more
        batches.append(frames)

    async def accept():
        pass

    monkeypatch.setattr(app, "_serve_feed", one_poll)
    ws = SimpleNamespace(
        path_params={"session_id": sid},
        scope={"query_string": f"after={after}&native_after=1&native_cursor=segment".encode()},
        accept=accept,
    )

    async def exercise():
        await host._on_pi_event({"type": "message_start", "message": {"role": "assistant"}})
        await text("partial response")
        await app.websocket(ws)
        assert [frame["type"] for frame in batches[0]] == ["transcript_cursor", "live_transcript"]
        assert batches[0][-1]["frames"][0]["text"] == "partial response"
        if not commit_before_final_delta:
            await text(" completed")
            await host._on_pi_event({"type": "message_end", "message": completed["message"]})
            await app.websocket(ws)
            assert [frame["type"] for frame in batches[-1]] == ["transcript_cursor", "live_transcript"]
            assert batches[-1][-1]["frames"][0]["text"] == "partial response completed"

        runner.commit = True
        await app.websocket(ws)
        assert [frame["type"] for frame in batches[-1]] == ["message_end", "transcript_cursor"]
        assert batches[-1][0]["message"] == completed["message"]
        assert batches[-1][1]["native_after"] == batches[-1][0]["seq"]

        runner.commit = False
        if commit_before_final_delta:
            await host._on_pi_event({"type": "message_end", "message": completed["message"]})
        tool = {"toolCallId": "slow-tool", "toolName": "bash"}
        await host._on_pi_event({"type": "tool_execution_start", **tool})
        await host._on_pi_event(
            {
                "type": "tool_execution_update",
                "partialResult": {"content": [{"type": "text", "text": "still running"}]},
                **tool,
            }
        )
        # A reader attaching while the tool runs sees the committed answer and only the live tool.
        await app.websocket(ws)
        assert [frame["type"] for frame in batches[-1]] == ["message_end", "transcript_cursor", "live_transcript"]
        assert batches[-1][0]["message"] == completed["message"]
        assert batches[-1][-1]["frames"] == [
            {"key": "tool:slow-tool", "base_committed_offset": native.stat().st_size, "text": "still running"}
        ]
        await host._on_pi_event({"type": "tool_execution_end", **tool})
        assert host._live_transcript.snapshot() == []

    try:
        asyncio.run(exercise())
    finally:
        restarted.store.db.close()
