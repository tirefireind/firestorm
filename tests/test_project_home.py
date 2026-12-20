"""Mounted project routes, navigation, and operational projections through the ASGI app."""

from __future__ import annotations

import asyncio
import subprocess
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlencode

import pytest
from starlette.testclient import TestClient

from firestorm import app as console
from firestorm.bundles import reconcile as reconciler
from firestorm.driver.scheduler import DispatchStore
from firestorm.watch.commands import create_agent

PROJECT = "acme/widget"
HOME = f"/projects/{PROJECT}"
EVENTS = f"/events?{urlencode({'project': PROJECT})}"
FORGE = "https://git.example.com"
NOW = datetime(2025, 6, 18, 14, 30, tzinfo=UTC)


def checkout(path: Path, project: str) -> Path:
    def git(*args):
        subprocess.run(["git", "-C", str(path), *args], check=True, capture_output=True)

    path.mkdir(parents=True)
    git("init", "-b", "trunk")
    git("remote", "add", "origin", f"{FORGE}/{project}.git")
    git("-c", "user.name=test", "-c", "user.email=test@example.com", "commit", "--allow-empty", "-m", "Initial")
    return path


@pytest.fixture
def mounted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    instance = tmp_path / "instance"
    monkeypatch.setenv("FIRESTORM_STATE", str(instance / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(instance))
    monkeypatch.setattr(reconciler, "_remote_trusted_tip", lambda *_: None)
    runtime = console.Runtime()
    monkeypatch.setattr(console, "runtime", runtime, raising=False)
    project = runtime.store.add_project(path=str(checkout(tmp_path / "widget", PROJECT)))
    other = runtime.store.add_project(path=str(checkout(tmp_path / "other", "acme/other")))
    # Do not enter the app lifespan: this fixture supplies a seeded runtime instead.
    with closing(runtime.store.db), closing(TestClient(console.app)) as client:
        yield client, runtime, project, other


def seed(runtime, project, other):
    store = runtime.store
    storm = create_agent(store, task="Ship the adapter", mode="prime", project=PROJECT)["job_id"]
    chat = create_agent(store, task="Investigate the adapter", mode="investigate", project=PROJECT)
    store.attach_conversation(chat["conversation_id"], storm)
    closed = create_agent(store, task="Finished chat", mode="implementer", project=PROJECT)
    store.close_conversation(closed["conversation_id"])
    store.register_bundle_job("reviews", "Review queue", f"forgejo:{PROJECT}", project=PROJECT, forge=FORGE)
    store.register_bundle_job("broken", "Repair watch", f"midden:{PROJECT}", project=PROJECT, forge=FORGE)
    store.register_bundle_job(
        "foreign-forge", "Wrong forge watch", f"forgejo:{PROJECT}", project=PROJECT, forge="https://other.example.com"
    )
    store.register_bundle_job(
        "other-reviews", "Wrong project watch", "forgejo:acme/other", project="acme/other", forge=FORGE
    )
    for activation, job, role, task_ref in (
        ("head", storm, "supervisor", f"goal:{storm}"),
        ("chat", chat["job_id"], "implementer", f"goal:{chat['job_id']}"),
        ("critic", "reviews", "critic", f"pr:42@{'a' * 40}"),
    ):
        store.register_activation(activation_id=activation, job_id=job, role=role, task_ref=task_ref, tasking="Test")
    store.append_runner_event("chat", {"activation_id": "chat", "type": "agent_settled", "sequence": 1})
    # Reopening is meaningful even if admission already has a pending trigger.
    store.reopen_conversation(chat["conversation_id"])
    store.submit_watch_trigger("reviews", source="webhook:pull_request", reason="PR changed")
    store.submit_watch_trigger("other-reviews", source="console", reason="foreign trigger detail")
    store.submit_watch_trigger("foreign-forge", source="console", reason="same name elsewhere")
    store.record_pr_review(
        command_id="review",
        activation_id="critic",
        pr=42,
        head_sha="a" * 40,
        verdict="approve",
        body="Reviewed",
        summary="Checks pass",
        checks=[],
    )
    store.append_runner_event(
        "head", {"activation_id": "head", "type": "rpc_error", "sequence": 1, "error": "Runner stalled"}
    )
    question = asyncio.run(
        runtime.question(
            storm,
            "Choose <adapter>",
            "How should the adapter work?",
            idempotency_key="project-question",
            details={
                "decision_needed": "Choose a scope.",
                "understanding": "Either scope works.",
                "unresolved_reason": "Owner approval is required.",
                "options": [
                    {"id": "private", "label": "Private", "consequence": "Local only", "recommended": True},
                    {"id": "public", "label": "Public", "consequence": "Adds an API"},
                ],
            },
        )
    )
    # A read notification is not the same as an answered question.
    store.retire_question_notification(question, 1)
    assert runtime.driver_path is not None
    dispatch = DispatchStore(runtime.driver_path)
    with closing(dispatch.db):
        watches = dispatch.watches
        for watch in ("reviews", "broken"):
            watches.ensure(watch)
        watches.replace_observations(
            "reviews",
            [
                {"pr": 42, "title": "Patch", "head_sha": "a" * 40, "turn": "reviewer", "reason": "ready"},
                {"pr": 43, "title": "Follow-up", "head_sha": "b" * 40, "turn": "author", "reason": "feedback"},
            ],
            NOW,
        )
        watches.record_sweep("reviews", reason="interval", error=None, now=NOW)
        watches.record_sweep("broken", reason="interval", error="Forge unavailable", now=NOW)
    reconcile = reconciler.reconcile_project_stormfile(project, runtime.driver_path.parent, now=NOW)
    store.record_project_reconcile(reconcile)
    store.record_project_reconcile(
        reconciler.reconcile_project_stormfile(other, runtime.driver_path.parent, now=NOW + timedelta(minutes=1))
    )
    return storm, chat, question, reconcile


def main_content(html: str) -> str:
    return html.split('<main class="pane">', 1)[1].split("</main>", 1)[0]


def test_mounted_project_operations_and_sidebar(mounted):
    client, runtime, project, other = mounted
    storm, chat, question, reconcile = seed(runtime, project, other)
    response = client.get(HOME)
    assert response.status_code == 200
    html = response.text
    active_link = f'href="{HOME}" aria-current="page"'
    assert active_link in html
    assert 'href="/projects/acme/other" aria-current' not in html
    assert 'data-refresh="/api/sidebar?project_home=acme%2Fwidget"' in html
    assert active_link in client.get("/api/sidebar", params={"project_home": PROJECT}).text

    main = main_content(html)
    assert "<h1>acme/widget</h1>" in main and "Trusted ref <code>trunk</code>" in main
    assert reconcile["commit"][:12] in main
    assert 'data-project="acme/widget">Reconcile</button>' in main and 'href="/projects">Project settings' in main
    assert 'name="project" value="acme/widget"' in main and 'name="mode" value="implementer"' in main
    assert "project-pick-open" not in main
    assert main.index("Detached Chat") < main.index("Pending Questions") < main.index("Active Work")
    assert f'href="/jobs/{storm}?session=head&amp;question={question}"' in main
    assert "Choose &lt;adapter&gt;" in main
    assert f'href="/jobs/{storm}"' in main and 'href="/jobs/reviews"' in main
    assert "2 PRs · 1 author, 1 reviewer" in main and "Jun 18 14:30 UTC" in main
    work = main.split('aria-labelledby="project-work-title">', 1)[1].split("</section>", 1)[0]
    assert f'href="{chat["url"]}"' in work and "Live &amp; idle" in work and "Finished chat" not in work
    assert 'data-kind="verdict"' in main and "Review submitted · approve · Checks pass" in main
    assert "Dispatched critic" in main and "Session started" in main and "Conversation reopened" in main
    assert "webhook:pull_request · PR changed" in main
    assert "Stormfile reconcile · absent" in main and "Forge unavailable" in main
    assert f'href="{EVENTS}"' in main
    assert "$0 sweep · interval" not in main and "Runner stalled" in main
    assert not any(
        text in main for text in ("foreign trigger detail", "same name elsewhere", "Wrong forge", "Wrong project")
    )


def test_spawned_chat_work_follows_its_project_not_its_sidebar_parent(mounted):
    client, runtime, _project, other = mounted
    store = runtime.store
    storm = create_agent(store, task="Parent storm", mode="prime", project=PROJECT)["job_id"]
    child = create_agent(store, task="Cross-project child", project=other["name"], parent_job_id=storm)
    grandchild = create_agent(store, task="Local grandchild", project=PROJECT, parent_job_id=child["job_id"])
    for chat, activation in ((child, "child"), (grandchild, "grandchild")):
        job = chat["job_id"]
        store.register_activation(
            activation_id=activation, job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Test"
        )

    def assert_scope(html: str, mine: dict, theirs: dict):
        main = main_content(html)
        work, events = main.split('aria-labelledby="project-events-title">', 1)
        assert f'href="{mine["url"]}"' in work and theirs["url"] not in work
        assert events.count("Session started") == 1
        assert store.job(mine["job_id"])["title"] in events and store.job(theirs["job_id"])["title"] not in events

    home = client.get(HOME)
    assert home.status_code == 200
    assert child["url"] in home.text.split('<main class="pane">', 1)[0]
    assert_scope(home.text, grandchild, child)
    assert_scope(client.get(f"/projects/{other['name']}").text, child, grandchild)


def test_project_event_filters_scope_and_limit(mounted):
    client, runtime, project, other = mounted
    seed(runtime, project, other)
    for number in range(28):
        runtime.store.append_runner_event(
            "head",
            {
                "activation_id": "head",
                "type": "rpc_error",
                "sequence": number + 2,
                "error": f"Manual error {number:02}",
                "recorded_at": (datetime(2100, 1, 1, tzinfo=UTC) + timedelta(minutes=number)).isoformat(),
            },
        )
    recent = main_content(client.get(HOME).text)
    assert recent.count("data-kind=") == 25
    assert recent.index("Manual error 27") < recent.index("Manual error 10")
    assert 'data-kind="verdict"' not in recent
    reviews = main_content(client.get(HOME, params={"filter": "reviews"}).text)
    assert reviews.count("data-kind=") == 1 and 'data-kind="verdict"' in reviews
    assert 'filter=reviews" aria-current="true"' in reviews
    assert "Review submitted" in reviews and "Manual error 27" not in reviews
    assert f'href="{EVENTS}&amp;kind=verdict&amp;node=actor%3Areview"' in reviews
    errors = main_content(client.get(HOME, params={"filter": "errors"}).text)
    assert errors.count('data-kind="error"') == 25 and 'data-kind="dispatch"' not in errors
    dispatches = main_content(client.get(HOME, params={"filter": "dispatches"}).text)
    assert 'data-kind="dispatch"' in dispatches and 'data-kind="error"' not in dispatches

    history = main_content(client.get(EVENTS).text)
    assert history.count('class="event-row"') > 25
    assert "Manual error 00" in history and "foreign trigger detail" not in history
    assert "Forge unavailable" in main_content(client.get(f"{EVENTS}&kind=error").text)


def test_empty_and_unmounted_projects_and_global_navigation(mounted):
    client, _runtime, project, _other = mounted
    html = main_content(client.get(HOME).text)
    assert "Pending Questions" not in html
    assert "No active storms or watches" in html and "No active conversations" in html
    response = client.get("/projects/unknown/repo")
    assert response.status_code == 404 and "Project not mounted" in response.text
    assert client.get("/events").status_code == 200

    global_page = client.get("/", params={"project": PROJECT})
    assert global_page.status_code == 200 and 'class="composer-chip project-pick-open"' in global_page.text
    assert f'href="{HOME}">{PROJECT}</a>' in global_page.text
    management = client.get("/projects")
    assert management.status_code == 200
    assert all(
        label in management.text for label in ("Mounted projects (2)", "Add a project", "Remove", "Stormfile path")
    )
    assert management.text.count(f'href="{HOME}"') == 2  # Sidebar and the mounted checkout row.
    assert client.request("DELETE", "/api/projects", json={"path": project["path"]}).status_code == 200
    assert client.get(HOME).status_code == 404


def test_reconcile_history_records_changes_not_repeated_noops(mounted, monkeypatch):
    client, runtime, project, _other = mounted
    repo = Path(project["path"])
    # A configured path takes the mirror-fetch path even when the trusted tree has no Stormfile.
    runtime.store.update_project_stormfile(path=str(repo), stormfile_path="Stormfile")
    history_url = f"/api{EVENTS}&kind=reconcile"

    def trusted_commit():
        return subprocess.check_output(
            ["git", "-C", str(repo), "rev-parse", f"refs/heads/{project['trusted_ref']}"], text=True
        ).strip()

    monkeypatch.setattr(reconciler, "_sync_mirror", lambda *_: (repo, trusted_commit()))

    def history_commits():
        response = client.get(history_url)
        assert response.status_code == 200
        return [event["detail"]["commit"] for event in response.json()["events"]]

    def reconcile():
        response = client.post("/api/projects/reconcile", json={"project": PROJECT})
        assert response.status_code == 200
        (outcome,) = response.json()["results"]
        assert outcome["project"] == PROJECT
        assert outcome["status"] == "absent"
        assert outcome["flowsets"] == outcome["published_flowsets"] == []
        assert "deployments" not in outcome and "published_deployments" not in outcome
        return outcome["commit"]

    first = trusted_commit()
    assert reconcile() == first
    assert history_commits() == [first]
    assert reconcile() == first
    assert history_commits() == [first]
    subprocess.run(
        [
            "git",
            "-C",
            project["path"],
            "-c",
            "user.name=test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "--allow-empty",
            "-m",
            "Next",
        ],
        check=True,
        capture_output=True,
    )
    second = trusted_commit()
    assert second != first
    assert reconcile() == second
    assert history_commits() == [second, first]
    main = main_content(client.get(HOME).text)
    assert main.count('data-kind="reconcile"') == 2
    assert main.index(second[:12]) < main.index(first[:12])
