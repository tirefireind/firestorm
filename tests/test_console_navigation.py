"""Console navigation, session resolution, project registration, and consultation endpoints."""

from __future__ import annotations

import asyncio
import json
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlencode

import pytest
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime
from firestorm.chat_models import PiModelCatalog
from firestorm.flow_page import working_refs
from firestorm.navigation import navigation
from firestorm.projects import forge_of
from firestorm.watch.commands import create_agent, job_settings, supervisor_repo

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
    runtime.store.register_job("demo-job", "Demo Job", "goal:contact-light/source")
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

    embedded = _get(app.session_view, "/sessions/buer-001", {"embed": "1", "question": question}, session_id="buer-001")
    assert embedded.status_code == 200 and f'"id": "{question}"'.encode() in embedded.body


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
    assert b'linkedSession="sv-a-9"' in page.body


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
        sessions=lambda job: (
            [
                {"id": "a", "status": "running", "persona": "supervisor", "display_name": "a", "started_at": "t"},
                {"id": "b", "status": "running", "persona": "mender", "display_name": "b", "started_at": "t"},
            ]
            if job == "sv-live"
            else []
        ),
        needs_attention=lambda: [{"job_id": "sv-asks"}],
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
    _app, runtime, _question = console
    checkout = _checkout(tmp_path / "work" / "source", default="main")
    (checkout / "deep").mkdir()
    added = runtime.store.add_project(path=str(checkout / "deep"))
    assert added == {
        "path": str(checkout),
        "name": "arrdem/source",
        "forge": "https://git.tirefireind.us",
        "clone": ORIGIN,
        "trusted_ref": "main",
    }
    made = create_agent(runtime.store, task="Tidy the build.", project="arrdem/source")
    assert runtime.store.job(made["job_id"])["tracker"] == "goal:arrdem/source"
    source = runtime.store.graph_bundle(made["job_id"])["source"]
    assert 'repo = "arrdem/source"' in source and 'trusted_ref = "main"' in source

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
    resp = _post(
        start, "/api/agents", {"task": task, "mode": "summit", "project": supervisor_repo(), "chat_model": chosen}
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
    with pytest.raises(ValueError, match="mode is one of implementer, summit, prime, investigate"):
        create_agent(runtime.store, task="x", mode="wizard")


def test_project_sidebar_opens_storms_and_conversations_directly(console) -> None:
    app, runtime, _question = console
    store = runtime.store
    project = supervisor_repo()
    made = create_agent(store, task="Explore the adapter", mode="implementer")
    conversation = made["conversation_id"]
    storm = create_agent(store, task="Ship the adapter", mode="prime")["job_id"]
    assert storm in {row["id"] for row in store.jobs()}
    assert made["job_id"] not in {row["id"] for row in store.jobs()}

    page = _get(app.index, "/", {"project": project})
    assert f'href="/jobs/{storm}"'.encode() in page.body
    assert f'href="/conversations/{conversation}"'.encode() in page.body
    assert f'href="/jobs/{made["job_id"]}"'.encode() not in page.body

    queued = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    assert queued.status_code == 200
    assert b"Waiting for an agent." in queued.body and b"<iframe" not in queued.body
    assert f'href="{made["url"]}" aria-current="page"'.encode() in queued.body

    store.attach_conversation(conversation, storm)
    nav = navigation(store, conversation_id=conversation)
    section = next(row for row in nav["projects"] if row["name"] == project)
    assert section["conversations"] == []
    flow = next(row for row in section["flows"] if row["id"] == storm)
    assert flow["conversations"][0]["id"] == conversation
    assert flow["conversations"][0]["selected"]
    attached = _get(app.conversation_view, made["url"], {}, conversation_id=conversation)
    assert f'id="agents-{storm}"'.encode() in attached.body
    assert f'<option value="{storm}" selected>'.encode() in attached.body


def test_loose_conversation_keeps_its_bookmarks_after_its_runner_changes(console) -> None:
    app, runtime, _question = console
    store = runtime.store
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
    assert b'src="/sessions/replacement?embed=1"' in latest.body
    bookmarked = _get(app.session_view, "/sessions/first", {"event": str(event)}, session_id="first")
    assert bookmarked.headers["location"] == f"{made['url']}?session=first&event={event}"
    historical = _get(
        app.conversation_view, made["url"], {"session": "first", "event": str(event)}, conversation_id=conversation
    )
    assert f'src="/sessions/first?embed=1&amp;event={event}"'.encode() in historical.body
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
