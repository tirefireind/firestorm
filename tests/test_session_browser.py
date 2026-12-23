"""Browser regressions for the inline session boundary (requires local Chromium)."""

import asyncio
import base64
import json
import os
import shutil
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from job_fixtures import add_job
from playwright.sync_api import expect, sync_playwright
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.testclient import TestClient

from firestorm import app
from firestorm.runtime.attachments import prompt_with_attachment_refs
from firestorm.watch import commands


def _get(view, path, query, **path_params):
    return asyncio.run(
        view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": path,
                    "query_string": query.encode(),
                    "headers": [],
                    "path_params": path_params,
                }
            )
        )
    )


@pytest.fixture
def browser_runtime(tmp_path, monkeypatch, request):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = app.Runtime()
    monkeypatch.setattr(app, "runtime", runtime, raising=False)
    request.addfinalizer(runtime.store.db.close)
    return runtime


@pytest.mark.timeout(25)
@pytest.mark.parametrize("host", ["job", "conversation", "legacy"])
def test_text_attachments_in_shared_pane(browser_runtime, host):
    store = browser_runtime.store
    job = "browser-job"
    if host == "conversation":
        options = commands._supervisor_options(
            job_id=job,
            title="Attachment test",
            goal="Read the attachments",
            project={"name": "owner/repo", "forge": "https://forge.test"},
        )
        store.register_conversation_config(job, "Attachment test", "implementer", options=options, defaults={})
    else:
        add_job(store, job, "Attachment test", "goal:owner/repo")
    store.register_activation(
        activation_id="worker", job_id=job, role="implementer", task_ref="test", tasking="Read attachments"
    )
    store.append(
        "worker",
        job,
        "message_end",
        {
            "message": {"role": "user", "content": "Saved with an attachment"},
            "attachments": [{"name": "saved.md", "url": "/saved.md", "mime_type": "text/markdown"}],
        },
    )
    if host == "conversation":
        path, query = f"/conversations/{job}", "session=worker"
        response = _get(app.conversation_view, path, query, conversation_id=job)
    elif host == "legacy":
        path, query = "/sessions/worker", "embed=1"
        response = _get(app.session_view, path, query, session_id="worker")
    else:
        path, query = f"/jobs/{job}", "session=worker"
        response = _get(app.job_view, path, query, job_id=job)
    assert response.status_code == 200
    static = Path(app.__file__).with_name("static")
    messages = "/api/sessions/worker/messages"

    def serve(route):
        requested = urlsplit(route.request.url).path
        if requested == path:
            route.fulfill(content_type="text/html", body=response.body)
        elif requested == messages:
            route.fulfill(json={"status": "accepted"})
        elif requested.startswith("/app/") and (asset := static / requested.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        else:
            route.fulfill(json={})

    chromium = shutil.which("chromium")
    assert chromium, "Install Chromium to run this local browser test"
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page = browser.new_page()
        page.route("**/*", serve)
        page.route_web_socket("**/ws/**", lambda _socket: None)
        page.goto(f"http://firestorm.test{path}?{query}")
        saved = page.get_by_role("link", name="saved.md")
        expect(saved).to_have_attribute("href", "/saved.md")
        expect(saved).to_have_attribute("download", "saved.md")
        expect(saved.locator("img")).to_have_count(0)

        with page.expect_file_chooser() as chooser:
            page.get_by_role("button", name="Attach files").click()
        chooser.value.set_files({"name": "selected.md", "mimeType": "text/markdown", "buffer": b"Notes"})
        tray = page.locator("#attachment-tray")
        expect(tray.get_by_text("selected.md")).to_be_visible()
        page.locator("#composer").evaluate("""form => {
            const dataTransfer = new DataTransfer();
            dataTransfer.items.add(new File(['abc'], 'dropped.txt'));
            form.dispatchEvent(new DragEvent('drop', {dataTransfer, cancelable: true}));
        }""")
        expect(tray.get_by_text("dropped.txt")).to_be_visible()
        with page.expect_request(lambda req: urlsplit(req.url).path == messages and req.method == "POST") as submitted:
            page.get_by_role("button", name="Send message").click()
        assert [(item["name"], item["data"]) for item in submitted.value.post_data_json["attachments"]] == [
            ("selected.md", "Tm90ZXM="),
            ("dropped.txt", "YWJj"),
        ]
        expect(tray).to_be_hidden()
        browser.close()


@pytest.mark.timeout(25)
def test_consultation_card_shows_context_choice_and_evidence(browser_runtime):
    runtime = browser_runtime
    add_job(runtime.store, "browser-job", "Browser test storm", "goal:contact-light/source")
    runtime.store.register_activation(
        activation_id="worker", job_id="browser-job", role="implementer", task_ref="test", tasking="Test worker"
    )
    asyncio.run(
        runtime.question(
            "browser-job",
            "Adapter delivery",
            "**Context:** The adapter is ready.\n\n- Existing consumers are unaffected.",
            details={
                "decision_needed": "Who should ship the adapter?",
                "understanding": "The adapter needs no migration.",
                "unresolved_reason": "The release schedule needs approval.",
                "options": [
                    {
                        "id": "ship",
                        "label": "Ship now",
                        "consequence": "Get the adapter to consumers sooner.",
                        "recommended": True,
                        "who_acts": "agent",
                    },
                    {"id": "wait", "label": "Wait for review", "consequence": "Keep the adapter private longer."},
                ],
                "evidence_refs": ["docs/adapter.md", "test:adapter-contract"],
            },
        )
    )
    response = _get(app.job_view, "/jobs/browser-job", "session=worker", job_id="browser-job")
    assert response.status_code == 200
    static = Path(app.__file__).with_name("static")

    def serve(route):
        path = urlsplit(route.request.url).path
        if path == "/jobs/browser-job":
            route.fulfill(content_type="text/html", body=response.body)
        elif path.startswith("/app/") and (asset := static / path.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        else:
            route.fulfill(json={})

    chromium = shutil.which("chromium")
    assert chromium, "Install Chromium to run this local browser test"
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page = browser.new_page()
        page.route("**/*", serve)
        page.route_web_socket("**/ws/**", lambda _socket: None)
        page.goto("http://firestorm.test/jobs/browser-job?session=worker")
        card = page.locator(".consultation-card").filter(has_text="Adapter delivery")
        expect(card.locator(".consultation-body strong")).to_have_text("Context:")
        expect(card.locator(".consultation-option-actor")).to_have_text("Agent acts")
        expect(card.get_by_role("button", name="Choose: Ship now", exact=True)).to_be_visible()
        expect(card.get_by_role("button", name="Choose: Wait for review", exact=True)).to_be_visible()
        expect(card.locator(".consultation-evidence li")).to_have_text(["docs/adapter.md", "test:adapter-contract"])
        text = card.inner_text()
        markers = [
            "Adapter delivery",
            "Context:",
            "Who should ship the adapter?",
            "The adapter needs no migration.",
            "The release schedule needs approval.",
            "Ship now",
            "docs/adapter.md",
        ]
        assert [text.index(marker) for marker in markers] == sorted(text.index(marker) for marker in markers)
        browser.close()


@pytest.mark.timeout(25)
@pytest.mark.parametrize("socket_available", [False, True], ids=["socket-refused", "socket-overlap"])
def test_inline_transcript_styles_and_worker_archive(browser_runtime, socket_available):
    runtime = browser_runtime
    add_job(runtime.store, "browser-job", "Browser test storm", "goal:contact-light/source")
    runtime.store.register_activation(
        activation_id="worker", job_id="browser-job", role="implementer", task_ref="test", tasking="Test worker"
    )
    replayed = runtime.store.append(
        "worker",
        "browser-job",
        "message_end",
        {
            "message": {
                "role": "assistant",
                "content": (
                    "**Saved Markdown**\n\n"
                    '<span style="color: blue" data-page-control>Sample text</span>\n\n'
                    "<style>.style-sentinel { color: blue; }</style>" + "\n\nA replayed line." * 70
                ),
            }
        },
    )
    response = _get(app.job_view, "/jobs/browser-job", "session=worker", job_id="browser-job")
    assert response.status_code == 200
    # This belongs to the host page, not the replayed transcript.
    html = response.body.decode().replace(
        '<main class="pane">', '<main class="pane"><p class="style-sentinel">Host</p>'
    )
    static = Path(app.__file__).with_name("static")

    # The HTML was rendered before this event, but the archived transcript already contains it.
    final_event = runtime.store.append(
        "worker",
        "browser-job",
        "message_end",
        {"message": {"role": "assistant", "content": "Final transcript entry"}},
    )
    runtime.store.set_session_status("worker", "archived")
    expected_query = f"after={replayed['seq']}"
    archive_page = _get(app.session_events, "/api/sessions/worker/events", expected_query, session_id="worker")
    assert archive_page.status_code == 200
    reads = []

    def assets(route):
        url = urlsplit(route.request.url)
        path = url.path
        if path == "/api/sessions/worker/events":
            reads.append(url.query)
            if url.query == expected_query:
                route.fulfill(content_type="application/json", body=archive_page.body)
            else:
                route.fulfill(status=400)
        elif path == "/api/jobs/browser-job/demote":
            # Keep this page open to check the status and continue the archive regression.
            route.fulfill(status=409, json={"error": "Takeover rejected by test"})
        elif path == "/jobs/browser-job":
            route.fulfill(content_type="text/html", body=html)
        elif path.startswith("/app/") and (asset := static / path.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        elif path.startswith("/api/"):
            route.fulfill(json={})
        else:
            route.fulfill(status=404)

    chromium = shutil.which("chromium")
    assert chromium, "Install Chromium to run this local browser test"
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.route("**/*", assets)
        sockets = {}

        page.route_web_socket("**/ws/**", lambda socket: sockets.update({urlsplit(socket.url).path: socket}))
        page.goto("http://firestorm.test/jobs/browser-job?session=worker")

        message = page.locator(f"#event-{replayed['seq']} .content")
        expect(message.locator("strong")).to_have_text("Saved Markdown")
        expect(message.locator("span")).to_have_text("Sample text")
        expect(message.locator("[style], style, [data-page-control]")).to_have_count(0)
        assert page.locator(".style-sentinel").evaluate("el => getComputedStyle(el).color") != "rgb(0, 0, 255)"
        assert page.locator("#events").evaluate(
            "el => el.clientHeight > 0 && el.scrollHeight > el.clientHeight && getComputedStyle(el).overflowY === 'auto'"
        )

        expect(page.get_by_role("button", name="Send message")).to_be_in_viewport(ratio=1)
        page.get_by_role("button", name="Page controls").click()
        controls = page.locator("#page-sheet")
        expect(controls.get_by_role("button", name="Pause")).to_be_visible()
        expect(controls.get_by_text("Sample text")).to_have_count(0)
        takeover = controls.get_by_role("button", name="Take over in chat")
        page.once("dialog", lambda dialog: dialog.accept())
        with page.expect_request(
            lambda req: urlsplit(req.url).path == "/api/jobs/browser-job/demote" and req.method == "POST"
        ):
            takeover.click()
        expect(controls.locator("#storm-status")).to_have_text("Takeover rejected by test")
        expect(takeover).to_be_enabled()
        page.keyboard.press("Escape")
        expect(controls).to_be_hidden()

        # A desktop keeps the same gear, in the page header beside the bell, as a dropdown.
        page.set_viewport_size({"width": 1280, "height": 844})
        gear = page.locator(".pane-head").get_by_role("button", name="Page controls")
        expect(gear).to_be_visible()
        expect(page.locator(".pane .storm-controls")).to_have_count(0)
        gear.click()
        expect(controls.get_by_role("button", name="Pause")).to_be_visible()
        page.keyboard.press("Escape")
        expect(controls).to_be_hidden()
        page.set_viewport_size({"width": 390, "height": 844})
        phone_gear = page.locator(".sidebar").get_by_role("button", name="Page controls")
        expect(phone_gear).to_be_visible()

        # Details is the open chat's own control, first in the gear; opening the drawer puts the gear away.
        drawer = page.locator("#drawer")
        phone_gear.click()
        controls.get_by_role("button", name="Details").click()
        expect(drawer).to_be_visible()
        expect(controls).to_be_hidden()
        draft = drawer.get_by_label("Done when")
        draft.fill("Still editing this ledger item")
        expect(page.locator("body")).to_have_attribute("data-storm-feed", "live")
        socket = sockets["/ws/sessions/worker"]
        if not socket_available:
            # Deny any transcript delivery before the separate job feed sees the archive.
            socket.close(code=4404)
            expect(page.locator("#live-state")).to_have_attribute("data-connected", "false")
        expect(page.get_by_text("Final transcript entry", exact=True)).to_have_count(0)
        sockets["/ws/jobs/browser-job/sessions"].send(
            json.dumps(
                {
                    "type": "sessions",
                    "sessions": [
                        {
                            "id": "worker",
                            "status": "archived",
                            "persona": "implementer",
                            "summary_label": "interactive implementer",
                        },
                    ],
                    "server_epoch": 1,
                    "task_queue": None,
                }
            )
        )
        expect(page.locator("#session-archived")).to_be_visible()
        expect(page.locator("#composer")).to_be_hidden()
        expect(drawer).to_be_visible()
        expect(draft).to_have_value("Still editing this ledger item")
        expect(message).to_contain_text("Saved Markdown")

        expect(page.locator("#session-archive-status")).to_have_text(
            "Archived session. This conversation is read-only."
        )
        assert reads == [expected_query]
        expect(page.locator("#events .msg-assistant").last).to_contain_text("Final transcript entry")

        if socket_available:
            # A late socket frame already read via HTTP is not rendered twice.
            socket.send(json.dumps(final_event))
            socket.send(
                json.dumps(
                    {
                        "seq": final_event["seq"] + 1,
                        "type": "message_end",
                        "message": {"role": "assistant", "content": "Trailing socket entry"},
                    }
                )
            )
            expect(page.locator("#events .msg-assistant").last).to_contain_text("Trailing socket entry")
        expect(page.get_by_text("Final transcript entry", exact=True)).to_have_count(1)
        expect(drawer).to_be_visible()
        expect(draft).to_have_value("Still editing this ledger item")
        browser.close()


@pytest.mark.timeout(25)
def test_a_storm_opened_before_its_prime_gains_a_working_prime_tab_from_the_feed(browser_runtime):
    """A storm opened as it starts is drawn before its prime registers. The prime's first sessions update
    adds its Prime tab, after Overview, without a reload, and the tab opens the prime's chat."""
    runtime = browser_runtime
    add_job(runtime.store, "fresh-storm", "Fresh storm", "goal:contact-light/source")
    response = _get(app.job_view, "/jobs/fresh-storm", "", job_id="fresh-storm")
    assert response.status_code == 200
    html = response.body.decode()
    assert "data-prime-tab" not in html
    static = Path(app.__file__).with_name("static")
    opened = []

    def assets(route):
        url = urlsplit(route.request.url)
        if url.path == "/jobs/fresh-storm":
            opened.append(url.query)
            route.fulfill(content_type="text/html", body=html)
        elif url.path.startswith("/app/") and (asset := static / url.path.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        elif url.path.startswith("/api/"):
            route.fulfill(json={})
        else:
            route.fulfill(status=404)

    chromium = shutil.which("chromium")
    assert chromium, "Install Chromium to run this local browser test"
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page = browser.new_page(viewport={"width": 390, "height": 844})
        page.route("**/*", assets)
        sockets = {}
        page.route_web_socket("**/ws/**", lambda socket: sockets.update({urlsplit(socket.url).path: socket}))
        page.goto("http://firestorm.test/jobs/fresh-storm")
        tabs = page.locator(".pane-head .storm-tabs")
        expect(tabs.get_by_role("link", name="Overview")).to_be_visible()
        expect(tabs.get_by_role("link", name="Prime")).to_have_count(0)
        expect(page.locator("body")).to_have_attribute("data-storm-feed", "live")
        prime = {
            "id": "prime-1",
            "status": "running",
            "persona": "supervisor",
            "agent_id": "head:fresh-storm",
            "agent_name": "malphas-1",
            "display_name": "malphas-1",
            "tasking": "Fresh storm",
            "started_at": "2026-12-18T05:00:00",
        }
        packet = {
            "type": "sessions",
            "sessions": [prime],
            "coordinator_tab": {"ref": "head:fresh-storm", "label": "Prime"},
            "server_epoch": 1,
            "task_queue": None,
        }
        sockets["/ws/jobs/fresh-storm/sessions"].send(json.dumps(packet))
        tab = tabs.get_by_role("link", name="Prime")
        expect(tab).to_be_visible()
        expect(tab).to_have_attribute("href", "/jobs/fresh-storm?session=head%3Afresh-storm")
        assert tabs.locator("a").all_inner_texts()[:2] == ["Overview", "Prime"]
        # Later updates add no second tab.
        sockets["/ws/jobs/fresh-storm/sessions"].send(json.dumps({**packet, "server_epoch": 2}))
        expect(tabs.get_by_role("link", name="Prime")).to_have_count(1)
        tab.click()
        expect(page).to_have_url("http://firestorm.test/jobs/fresh-storm?session=head%3Afresh-storm")
        assert opened[-1] == "session=head%3Afresh-storm"
        browser.close()


@pytest.mark.timeout(25)
def test_the_graph_node_list_shows_only_when_there_is_no_drawing():
    """A storm graph is Graphviz's SVG when there is one and its node list when there is not. With the
    SVG the list stays hidden: no stylesheet rule may show the same nodes twice."""
    from importlib.resources import files  # noqa: PLC0415 -- only this test serves the livery

    def graph(svg):
        return app._TEMPLATES.get_template("self_graph.html").render(
            job={"id": "graph-storm"},
            self_graph={
                "rule": "review_minion",
                "manifest_id": "sha256:3345cc50a6a0",
                "actors": ["critic"],
                "nodes": {"review": {"label": "review"}, "posted": {"label": "posted"}},
                "edges": [],
                "svg": svg,
                "contracts": ["source-review reviews eligible pull requests."],
                "ascii": "source-review (review_minion): 3 slots",
            },
        )

    drawing = (
        '<svg xmlns="http://www.w3.org/2000/svg" width="120" height="40"><g class="node" id="node1">'
        '<title>review</title><rect width="100" height="30"/><text x="8" y="20">review</text></g></svg>'
    )
    page = (
        '<!doctype html><html data-tfi-theme="dark"><head><link rel="stylesheet" href="/static/tfi.css">'
        '<link rel="stylesheet" href="/app/layout.css"><link rel="stylesheet" href="/app/shell.css"></head>'
        f'<body class="shell"><main class="pane"><div id="drawn">{graph(drawing)}</div>'
        f'<div id="listed">{graph(None)}</div></main></body></html>'
    )
    static, livery = Path(app.__file__).with_name("static"), files("tfi_livery").joinpath("static/tfi.css")

    def assets(route):
        path = urlsplit(route.request.url).path
        if path == "/graph":
            route.fulfill(content_type="text/html", body=page)
        elif path == "/static/tfi.css":
            route.fulfill(content_type="text/css", body=livery.read_text())
        elif path.startswith("/app/") and (asset := static / path.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        else:
            route.fulfill(status=404)

    chromium = shutil.which("chromium")
    assert chromium, "Install Chromium to run this local browser test"
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page_ = browser.new_page(viewport={"width": 390, "height": 844})
        page_.route("**/*", assets)
        page_.goto("http://firestorm.test/graph")
        drawn, listed = page_.locator("#drawn"), page_.locator("#listed")
        expect(drawn.locator(".graph-wrap svg")).to_be_visible()
        expect(drawn.locator(".graph-node-list")).to_be_hidden()
        expect(drawn.get_by_role("button", name="review")).to_be_hidden()
        expect(listed.locator(".graph-wrap")).to_have_count(0)
        expect(listed.locator(".graph-node-list")).to_be_visible()
        expect(listed.get_by_role("button", name="review")).to_be_visible()
        browser.close()


@pytest.mark.timeout(25)
def test_native_conversation_pane_replaces_live_text_with_committed_message(browser_runtime, tmp_path):
    store = browser_runtime.store
    job, sid = "native-chat", "native-worker"
    options = commands._supervisor_options(
        job_id=job,
        title="Native session",
        goal="Demonstrate live transcript handoff.",
        project={"name": "owner/repo", "forge": "https://forge.test"},
    )
    store.register_conversation_config(job, "Native session", "implementer", options=options, defaults={})
    store.register_activation(activation_id=sid, job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Chat")
    file = tmp_path / "timestamp_pi-id.jsonl"
    note = b"# Test notes\n"
    png = (
        "iVBORw0KGgoAAAANSUhEUgAAAAgAAAAICAIAAABLbSncAAAAJklEQVR4nGM4/uIVVsRAgoTE9FosEhBRhASEDxdF0YEsSqLlEAQ"
        "APwCfIKxb+NYAAAAASUVORK5CYII="
    )
    refs = browser_runtime._save_uploads(
        sid,
        [
            {"name": "notes.md", "data": base64.b64encode(note).decode()},
            {"name": "proof.png", "mime_type": "image/png", "data": png},
        ],
    )

    def append_entry(entry):
        with file.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")

    def message_entry(role, content):
        return {"type": "message", "timestamp": "2026-01-01T00:00:00Z", "message": {"role": role, "content": content}}

    question = "Can you summarize the tests?"
    expanded = f'{question}\n\n<attached_file name="notes.md">\n{note.decode()}\n</attached_file>'
    append_entry({"type": "session", "id": "pi-id", "version": 3})
    append_entry(
        message_entry(
            "user",
            [
                {"type": "text", "text": prompt_with_attachment_refs(expanded, question, refs) + "\n[Image resized]"},
                {"type": "image", "mimeType": "image/jpeg", "data": "AA=="},
            ],
        )
    )
    store.append_runner_event(
        sid,
        {
            "type": "runner_ready",
            "activation_id": sid,
            "sequence": 1,
            "transcript": {"path": str(file), "native_session_id": "pi-id", "start_offset": 0},
        },
    )
    path = f"/conversations/{job}"
    pane = _get(app.conversation_view, path, f"session={sid}", conversation_id=job)
    history = _get(app.conversation_events, f"/api{path}/events", "", conversation_id=job)
    assert history.status_code == pane.status_code == 200
    prompt = next(e for e in json.loads(history.body)["items"] if e["type"] == "message_end")
    assert prompt["seq"].startswith("pi:")
    assert prompt["attachments"] == refs
    static = Path(app.__file__).with_name("static")
    sockets = {}
    catch_up = []
    client = TestClient(Starlette(routes=app.app.routes))

    def serve(route):
        url = urlsplit(route.request.url)
        requested = url.path
        if requested == path:
            route.fulfill(content_type="text/html", body=pane.body)
        elif requested.startswith("/api/artifacts/"):
            artifact = client.get(requested)
            route.fulfill(status=artifact.status_code, headers=dict(artifact.headers), body=artifact.content)
        elif requested == f"/api/sessions/{sid}/events":
            query = parse_qs(url.query)
            assert query["native_cursor"] == ["segment"]
            catch_up.append(query["native_after"][0])
            if len(catch_up) > 2:
                route.fulfill(status=409)
            else:
                response = client.get(f"{requested}?{url.query}")
                route.fulfill(status=response.status_code, content_type="application/json", body=response.content)
        elif requested.startswith("/app/") and (asset := static / requested.removeprefix("/app/")).is_file():
            route.fulfill(path=asset)
        elif (
            requested.startswith("/static/")
            and (asset := Path(app.livery_statics.directory) / requested.removeprefix("/static/")).is_file()
        ):
            route.fulfill(path=asset)
        else:
            route.fulfill(json={})

    def accept(socket):
        sockets[urlsplit(socket.url).path] = socket

    chromium = shutil.which("chromium")
    assert chromium
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch(executable_path=chromium)
        page = browser.new_page(viewport={"width": 1120, "height": 800})
        page.route("**/*", serve)
        page.route_web_socket("**/ws/**", accept)
        page.goto(f"http://firestorm.test{path}?session={sid}")
        expect(page.get_by_text(question)).to_be_visible()
        page.reload()
        notes_link = page.get_by_role("link", name="notes.md")
        expect(notes_link).to_have_attribute("href", refs[0]["url"])
        expect(notes_link).to_have_attribute("download", "notes.md")
        assert notes_link.evaluate("async link => (await fetch(link.href)).text()") == note.decode()
        image = page.get_by_role("img", name="proof.png")
        expect(image).to_have_attribute("src", refs[1]["url"])
        expect(image).to_have_js_property("naturalWidth", 8)
        expect(page.locator("#live-state")).to_have_attribute("data-connected", "true", timeout=5000)
        query = parse_qs(urlsplit(sockets[f"/ws/sessions/{sid}"].url).query)
        assert query["native_cursor"] == ["segment"]
        assert query["native_after"] == [prompt["seq"]]
        output = os.environ.get("TEST_UNDECLARED_OUTPUTS_DIR")
        if output:
            page.screenshot(path=Path(output) / "transcript-committed.png", animations="disabled")
        socket = sockets[f"/ws/sessions/{sid}"]
        socket.send(
            json.dumps(
                {
                    "type": "live_transcript",
                    "frames": [
                        {
                            "key": "assistant",
                            "base_committed_offset": file.stat().st_size,
                            "text": "The native transcript tests",
                        }
                    ],
                }
            )
        )
        expect(page.locator(".msg-streaming")).to_contain_text("The native transcript tests")
        if output:
            page.screenshot(path=Path(output) / "transcript-live.png", animations="disabled")
        committed = "The native transcript tests passed."
        socket.send(
            json.dumps(
                {
                    "type": "message_end",
                    "seq": prompt["seq"].removesuffix(":1") + ":2",
                    "session_id": sid,
                    "message": {"role": "assistant", "content": committed},
                }
            )
        )
        expect(page.locator(".msg-streaming")).to_have_count(0)
        expect(page.get_by_text(committed, exact=True)).to_have_count(1)

        append_entry(message_entry("assistant", committed))
        for i in range(80):
            append_entry({"type": "thinking_level_change", "id": str(i)})
        append_entry(message_entry("assistant", "Arrived while archiving."))
        store.set_session_status(sid, "archived")
        page.evaluate("sessionPane.archive()")
        expect(page.get_by_text("Arrived while archiving.")).to_be_visible()
        segment = prompt["seq"].rsplit(":", 1)[0]
        assert catch_up == [f"{segment}:2", f"{segment}:82"]
        browser.close()
