"""A separate MCP operator can drive an existing instance through its bounded tools."""

from __future__ import annotations

import asyncio
import json
import subprocess
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient
from test_bundle_binding import SECRETS, apply
from test_supervise import DEFAULT_PROJECT, NOW, WORKING, Rig, register_test_project

from firestorm import app as app_module
from firestorm.bundles import binding, reconcile
from firestorm.bundles.manifest import Bundle, build_stormfile, install
from firestorm.driver import main as dispatch
from firestorm.mcp import build_control_server, control_http_app
from firestorm.store import Store
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands, cross_storm


def test_external_apex_can_dry_run_but_not_retire_someone_elses_legacy_helper(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.start()
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    tools = build_control_server(runtime, repository=rig.service.config.repo_key)._tool_manager

    def call(**arguments):
        return asyncio.run(tools.call_tool("retire_legacy_helper", arguments))

    own = commands.create_agent(rig.web, task="Investigate.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    assert call(conversation_id=own)["head"] is None
    assert rig.web.job(own)["state"] == "running"
    for owner, bounded, refusal in [
        ("other-apex", False, "it started"),
        (commands.CONTROL_MCP_OWNER, True, "explicit finish receipt"),
    ]:
        other = commands.create_agent(rig.web, task="Investigate.", started_by=owner, bounded=bounded)["job_id"]
        with pytest.raises(Exception, match=refusal):
            call(conversation_id=other)


def test_apex_reads_scoped_storms_and_queues_validated_tasks(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    repo = rig.service.config.repo_key
    other = {**DEFAULT_PROJECT, "name": "another/repo", "clone": "ssh://forge/another/repo.git"}
    commands.create_supervisor(rig.web, name="other", title="Other scope", goal="Different repository.", project=other)
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    server = build_control_server(runtime, repository=repo)

    def call(name, **arguments):
        return asyncio.run(server._tool_manager.call_tool(name, arguments))

    listed = call("storms_list")
    assert [storm["id"] for storm in listed["storms"]] == ["sv-netauth"]
    assert listed["storms"][0]["project"] == rig.service.config.repo
    with pytest.raises(Exception, match="no such storm in this repository"):
        call("storm_inspect", job_id="sv-other")
    inspect = call("storm_inspect", job_id="sv-netauth")
    assert inspect["project_forge"] == rig.service.config.forgejo_url
    assert inspect["goal"] == rig.service.config.goal and inspect["task_telemetry"]["open_tasks"] == 0
    assert "settled_idle_s" in inspect["prime_duty"] and inspect["statechart_dot"].startswith('digraph "mend_turn"')

    args = {
        "job_id": "sv-netauth",
        "action": "spawn_task",
        "request_id": "start-state",
        "payload": {"title": "Task", "brief": "Move state.", "base": WORKING, "allow_new_tests": True},
    }
    with pytest.raises(Exception, match="no such storm in this repository"):
        call("storm_task_control", **(args | {"job_id": "sv-other"}))
    first = call("storm_task_control", **args)
    assert first["duplicate"] is False and call("storm_task_control", **args)["duplicate"] is True
    queued = rig.web.wq.job_command(id=first["command_id"])
    assert queued.activation_id == "director:apex-mcp" and queued.action == "spawn_task"
    [reservation] = rig.web.wq.job_assignment_reservations(job_id="sv-netauth").fetchall()
    assert reservation.action == queued.action and reservation.payload == queued.payload
    rig.tick(60)
    [task] = call("storm_inspect", job_id="sv-netauth")["tasks"]
    assert task["title"] == "Task"
    assert len([launch for launch in rig.runners.launched if launch["role"] == "mender"]) == 1


def test_apex_can_instantiate_a_named_applied_template_and_authenticate_http(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    apply(tmp_path, tmp_path)
    stormfile = tmp_path / "stormfile" / "Stormfile"
    source = stormfile.read_text()
    prime = source[source.index("cl_prime = prime(") :].split("\n)")[0] + "\n)\n"
    other = (
        prime.replace("cl_prime", "alternate").replace("cl-prime", "cl-alternate").replace("tokens = 16", "tokens = 11")
    )
    stormfile.write_text(
        source.replace(prime, prime + "\n" + other).replace(
            "cl_task_minion, cl_prime],", "cl_task_minion, cl_prime, alternate],"
        )
    )
    install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    repo = "https://git.tirefireind.us/contact-light/source"
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    server = build_control_server(runtime, repository=repo)
    result = asyncio.run(
        server._tool_manager.call_tool(
            "storm_lifecycle",
            {
                "action": "instantiate_template",
                "template": "cl-alternate",
                "name": "from-mcp",
                "title": "Apex task",
                "goal": "Move state.",
            },
        )
    )
    assert result["job_id"] == "sv-from-mcp"
    assert rig.web.storm_configuration("sv-from-mcp")["options"]["template"] == "cl-alternate"
    service = rig.make("sv-from-mcp")
    rig.tick(5, service=service)
    assert service.config.template == "cl-alternate" and service.config.allocation.tokens == 11
    tuned = asyncio.run(
        server._tool_manager.call_tool(
            "storm_tune_bundle",
            {
                "flowset": "contact-light",
                "target": "cl-tasks",
                "model": "openrouter/google/gemini-4-neon",
                "tier": "workhorse",
                "budget_seconds": 5400,
                "note": "tune implementer model and budget from efficacy",
            },
        )
    )
    assert tuned["manifest_id"].startswith("sha256:") and "sv-from-mcp" in tuned["triggered"]
    rig.tick(10, service=service)
    assert service.bound.actors["mender"]["model"] == "google/gemini-4-neon"
    assert service.bound.actors["mender"]["budget"]["max_elapsed_seconds"] == 5400
    with TestClient(control_http_app(server, "streamable-http", "test-shell-token")) as client:
        assert client.get("/mcp").status_code == 401
        assert client.get("/mcp", headers={"Authorization": "Bearer wrong"}).status_code == 401
        assert client.get("/mcp", headers={"Authorization": "Bearer test-shell-token"}).status_code != 401


def test_mcp_checks_selected_rule_but_queued_creation_checks_catalog_then_resolves_fresh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = Rig(tmp_path)
    repo = {"forge": DEFAULT_PROJECT["forge"], "repo": DEFAULT_PROJECT["name"]}

    def publish(deployment: str, name: str, rule: str) -> None:
        target = {"name": name, "rule": rule, "attr": {"repo": repo}}
        bundle = Bundle(
            {"flowsets": [{"name": deployment, "flows": [target], "triggers": []}], "layers": [], "secrets": []}
        )
        install(bundle, tmp_path, environ={})

    publish("a-standing", "choice", "review_minion")
    publish("b-templates", "choice", "prime")
    payload = {"template": "choice", "name": "new-storm", "title": "New storm", "goal": "Do work."}
    server = build_control_server(
        SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path), repository=f"{repo['forge']}/{repo['repo']}"
    )
    with pytest.raises(Exception, match="no such applied prime template"):
        asyncio.run(server._tool_manager.call_tool("storm_lifecycle", {"action": "instantiate_template", **payload}))
    assert rig.web.job("sv-new-storm") is None

    # The queue catalog still lists the later template. Reapply it between listing and creation.
    catalog = binding.available_templates

    def catalog_then_reapply(*args, **kwargs):
        choices = catalog(*args, **kwargs)
        assert [choice["name"] for choice in choices] == ["choice"]
        publish("b-templates", "replacement", "prime")
        return choices

    work = SimpleNamespace(
        config=SimpleNamespace(id="sv-netauth", repo=repo["repo"]),
        service=SimpleNamespace(instance_root=tmp_path, web_store=rig.web),
    )
    with monkeypatch.context() as patch:
        patch.setattr(binding, "available_templates", catalog_then_reapply)
        with pytest.raises(ValueError, match="storm template 'choice' is not applied"):
            asyncio.run(cross_storm.carry_out(work, "create_storm", payload, NOW))
    with pytest.raises(ValueError, match="eligible prime template choice"):
        asyncio.run(cross_storm.carry_out(work, "create_storm", payload, NOW))
    assert rig.web.job("sv-new-storm") is None


def test_apex_queues_owner_messages_and_unblocks_a_plan_under_its_revision(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    head = rig.start()
    job = "sv-netauth"
    server = build_control_server(
        SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path), repository=rig.service.config.repo_key
    )

    def call(tool, **arguments):
        return asyncio.run(server._tool_manager.call_tool(tool, arguments))

    steer = dict(
        job_id=job,
        action="session_message",
        request_id="focus",
        session_id=head,
        message="Focus on the owner transition.",
    )
    assert call("storm_steer", **steer) == {"status": "queued", "duplicate": False}
    assert call("storm_steer", **steer)["duplicate"]
    [message] = rig.web.pending_session_messages(head)
    assert message.message == steer["message"]
    rig.web.append(head, job, "message_end", {"message": {"role": "assistant", "content": "Latest turn"}})
    result = call("session_transcript", session_id=head, limit=1)
    assert [item["text"] for item in result["items"]] == ["Latest turn"]

    queued = call(
        "storm_plan_write",
        job_id=job,
        action="queue",
        item="ownership",
        done="Move owned state.",
        expected_revision=0,
        request_id="queue-ownership",
    )
    tracker = packaged_tracker(tmp_path / "ledgers" / job / "plan.jsonl", writes=True)
    revision = tracker.apply_operation(
        "note-block",
        queued["cursor"],
        {"event": "blocked", "item": "ownership", "blocker": "Need a decision", "awaits": "owner"},
        actor="test:worker",
    )["cursor"]
    unblock = dict(
        job_id=job,
        action="unblock",
        item="ownership",
        reason="Owner made the decision.",
        expected_revision=revision,
        request_id="unblock-ownership",
    )
    assert call("storm_plan_write", **unblock)["status"] == "applied"
    assert call("storm_plan_write", **unblock)["status"] == "duplicate"
    [item] = call("storm_plan_read", job_id=job)["items"]
    assert item["id"] == "ownership" and item["status"] == "ready"

    conv = call("storm_lifecycle", action="start_conversation", mode="implementer", goal="Audit shader bindings.")
    conv_id = conv["job_id"]
    rig.web.register_activation(
        activation_id="impl-1", job_id=conv_id, role="implementer", task_ref=f"goal:{conv_id}", tasking="Audit"
    )
    assert (
        call("storm_steer", job_id=conv_id, action="session_message", request_id="m1", message="Check descriptor.")[
            "status"
        ]
        == "queued"
    )
    assert call("storm_inspect", job_id=conv_id)["mode"] == "implementer"
    assert call("consultations_list", job_id=conv_id)["consultations"] == []
    assert call("instance_policy")["revision"] >= 1
    assert call("storm_lifecycle", action="close_conversation", job_id=conv_id, force=True)["state"] == "done"


def test_apex_captures_owner_sources_and_actors_recall_only_fresh_local_advice(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    activation, job = rig.start(), "sv-netauth"
    checkout = tmp_path / "test_project_checkout"

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(checkout), *args], check=True, capture_output=True, text=True
        ).stdout.strip()

    def commit() -> str:
        git("add", "--all")
        git("-c", "user.name=Tester", "-c", "user.email=test@example.test", "commit", "-m", "Update")
        return git("rev-parse", "HEAD")

    anchor = checkout / "check.py"
    anchor.write_text("def check():\n    return 1\n")
    (checkout / "notes.txt").write_text("Project notes anchor")
    original_tip = commit()
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{checkout.as_uri()}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", DEFAULT_PROJECT["clone"])

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store, runtime.driver_path = rig.web, rig.dispatch_path
    runtime.runner_root = tmp_path / "bridge"
    runtime.owner_question_ttl = 3600
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    apex = build_control_server(runtime, repository=rig.service.config.repo_key)._tool_manager

    def capture(**kwargs):
        defaults = {"role": "supervisor", "topic": "checks", "body": "Keep this check", "path": "check.py"}
        return asyncio.run(apex.call_tool("direction_capture", defaults | kwargs))

    def register_token(session: str) -> dict[str, str]:
        token_file = runtime.runner_root / session / "activation.token"
        token_file.parent.mkdir(parents=True)
        token_file.write_text(session + "-token")
        return {"Authorization": "Bearer " + token_file.read_text()}

    client = TestClient(app_module.app)
    headers = register_token(activation)

    def recall(session=activation, auth=headers, **kwargs):
        response = client.post(
            "/api/agent/directions",
            json={"activation_id": session, "topic": "checks", "text": "check"} | kwargs,
            headers=auth,
        )
        assert response.status_code == 200, response.text
        return {kind: [row["id"] for row in rows] for kind, rows in response.json()["result"].items()}

    empty = {"directions": [], "failed_approaches": []}
    question = asyncio.run(
        runtime.question(
            job,
            "Check",
            "Retain the check?",
            session_id=activation,
            details={
                "decision_needed": "Keep this check?",
                "understanding": "It catches a regression.",
                "unresolved_reason": "It adds runtime.",
                "options": [
                    {"id": "retain", "label": "Retain", "consequence": "Preserve coverage", "recommended": True},
                    {"id": "drop", "label": "Drop", "consequence": "Lose coverage", "recommended": False},
                ],
            },
        )
    )
    consult = dict(
        request_id="lesson", source_kind="consultation", source_ref=question, source_revision=1, symbol="check"
    )
    with pytest.raises(Exception, match="owner-resolved consultation"):
        capture(**consult)
    rig.web.answer_consultation_durable(
        job_id=job, consultation_id=question, expected_revision=1, key="answer", option_id="retain"
    )
    assert recall() == empty  # Owner decisions are not promoted merely because they exist.
    with pytest.raises(Exception, match="owner-resolved consultation"):
        capture(**(consult | {"source_revision": 2}))
    captured = capture(**consult)
    assert captured["source"] == {"kind": "consultation", "ref": question, "revision": 1}
    assert captured["verified_at"] == original_tip
    assert capture(**consult)["id"] == captured["id"]
    with pytest.raises(Exception, match="different direction capture"):
        capture(**consult, body="Different lesson")
    with pytest.raises(Exception, match="cannot verify direction anchor"):
        capture(**(consult | {"request_id": "missing", "path": "missing.py"}))

    def owner_message(job_id: str, session_id: str, key: str) -> str:
        rig.web.queue_director_message(job_id, session_id, key, "Change the check")
        assert rig.web.claim_session_message(key, session_id=session_id)
        rig.web.finish_session_message_delivery(key, "accepted")
        event = rig.web.append(session_id, job_id, "owner_message", {"command_id": key, "message": "Change the check"})
        return str(event["seq"])

    failed = capture(
        request_id="failure",
        source_kind="correction",
        source_ref=owner_message(job, activation, "correction"),
        body="Replace the check",
        rejected_because="It lost coverage",
        reconsider_if="Coverage is restored",
    )
    assert failed["state"] == "rejected" and failed["reconsider_if"] == "Coverage is restored"
    note = capture(
        request_id="note",
        source_kind="recurring_note",
        source_ref="test-coverage",
        path="notes.txt",
        body="Check the coverage report",
    )
    assert recall() == {"directions": [note["id"], captured["id"]], "failed_approaches": [failed["id"]]}
    assert recall(text="replace") == {"directions": [], "failed_approaches": [failed["id"]]}

    other = {
        **DEFAULT_PROJECT,
        "name": "another/repo",
        "clone": DEFAULT_PROJECT["clone"].replace("contact-light/source", "another/repo"),
    }
    register_test_project(rig.web, tmp_path / "other-checkout", other)
    monkeypatch.setenv("GIT_CONFIG_COUNT", "2")
    monkeypatch.setenv("GIT_CONFIG_KEY_1", f"url.{checkout.as_uri()}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_1", other["clone"])
    commands.create_supervisor(rig.web, name="other", title="Other scope", goal="Different repository.", project=other)
    rig.web.register_activation(
        activation_id="other-session", job_id="sv-other", role="supervisor", task_ref="goal:other", tasking="Other"
    )
    foreign_message = owner_message("sv-other", "other-session", "foreign-correction")
    foreign_args = dict(
        request_id="foreign",
        source_kind="correction",
        source_ref=foreign_message,
        role="supervisor",
        topic="checks",
        body="Check the other project",
        path="notes.txt",
    )
    with pytest.raises(Exception, match="not a delivered director message in this project"):
        capture(**foreign_args)
    other_apex = build_control_server(runtime, repository=f"{other['forge']}/{other['name']}")._tool_manager
    foreign = asyncio.run(other_apex.call_tool("direction_capture", foreign_args))
    assert recall("other-session", register_token("other-session")) == {
        "directions": [foreign["id"]],
        "failed_approaches": [],
    }
    rig.web.register_activation(activation_id="mender", job_id=job, role="mender", task_ref="task:1", tasking="Test")
    assert recall("mender", register_token("mender")) == empty
    assert (
        client.post(
            "/api/agent/directions",
            json={"activation_id": activation, "topic": "checks", "role": "critic"},
            headers=headers,
        ).status_code
        == 400
    )
    assert (
        client.post(
            "/api/agent/directions", json={"activation_id": activation, "topic": "checks"}, headers={}
        ).status_code
        == 401
    )

    project = rig.web.project(DEFAULT_PROJECT["name"])
    git("branch", "-m", "temporarily-missing")
    reconcile.refresh_project_directions(rig.web, project, tmp_path)
    assert recall() == empty  # A failed refresh withholds advice but does not expire it.
    assert capture(**consult)["state"] == "active"
    git("branch", "-m", "trunk")
    reconcile.refresh_project_directions(rig.web, project, tmp_path)
    anchor.write_text("def check():\n    return 2\n")
    assert recall()["failed_approaches"] == [failed["id"]]  # Ignore uncommitted code.
    new_tip = commit()
    reconcile.refresh_project_directions(rig.web, project, tmp_path)
    assert capture(**consult)["expired_at_sha"] == new_tip  # Swept before the next actor lookup.
    assert recall() == {"directions": [note["id"]], "failed_approaches": []}


def test_direction_refresh_timeout_does_not_stall_dispatch(tmp_path: Path, monkeypatch) -> None:
    web_state = tmp_path / "web.sqlite3"
    store = Store(web_state)
    checkout = tmp_path / "checkout"
    project = register_test_project(store, checkout)
    anchor = "notes.txt"
    (checkout / anchor).write_text("Keep this check\n")
    git = ["git", "-C", str(checkout), "-c", "user.name=Tester", "-c", "user.email=test@example.test"]
    subprocess.run([*git, "add", anchor], check=True)
    subprocess.run([*git, "commit", "-qm", "Notes"], check=True)
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", f"url.{checkout.as_uri()}.insteadOf")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", project["clone"])
    source = reconcile.project_direction_source(project, tmp_path, refresh=True)
    scope = {"role": "supervisor", "topic": "checks"}
    row_id = store.directions.record(source, **scope, body="Keep this check", path=anchor)
    assert store.directions.search(source, **scope)[0].id == row_id
    # A changed clone origin must not reuse the previous origin's readiness marker.
    replacement = reconcile.project_direction_source({**project, "clone": "ssh://forge/replacement.git"}, tmp_path)
    assert store.directions.search(replacement, **scope) == []
    config = tmp_path / "dispatch.json"
    config.write_text(json.dumps({"instance_root": str(tmp_path), "web_state": str(web_state)}))

    async def exercise() -> None:
        loop = asyncio.get_running_loop()
        fetching, mailbox_ran, reconciled = asyncio.Event(), asyncio.Event(), asyncio.Event()
        release, finished = Event(), Event()
        reconcile_once = dispatch._reconcile

        def stalled_fetch(*_args, **_kwargs):
            loop.call_soon_threadsafe(fetching.set)
            release.wait(10)  # Release the simulated hang only after observing an unrelated dispatch tick.
            finished.set()
            raise subprocess.TimeoutExpired("git fetch", 60)

        async def run_mailbox(_host):
            if fetching.is_set() and not finished.is_set():
                mailbox_ran.set()

        def run_reconcile(web_store, instance_root):
            reconcile_once(web_store, instance_root)
            loop.call_soon_threadsafe(reconciled.set)

        monkeypatch.setattr(reconcile, "_fetch_mirror", stalled_fetch)
        monkeypatch.setattr(dispatch.MailboxHost, "run_once", run_mailbox)
        monkeypatch.setattr(dispatch, "_reconcile", run_reconcile)
        task = asyncio.create_task(dispatch._run(SimpleNamespace(config=config, once=False, interval=0.01)))
        try:
            await asyncio.wait_for(mailbox_ran.wait(), timeout=5)
            assert not finished.is_set()
            assert store.directions.search(source, **scope) == []
            with pytest.raises(ValueError, match="refresh is already in progress"):
                reconcile.project_direction_source(project, tmp_path, refresh=True)
            # A mailbox tick does not imply the separate reconcile worker has published state.
            await asyncio.wait_for(reconciled.wait(), timeout=5)
            [outcome] = reconcile.read_reconcile_state(tmp_path).values()
            assert outcome["status"] == "absent" and outcome["standing_targets"] == []
        finally:
            release.set()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    try:
        asyncio.run(exercise())
        assert store.directions.search(source, **scope) == []
        assert store.directions.inspect(source.project, row_id).state == "active"
    finally:
        store.db.close()


@pytest.mark.parametrize("mode", ["implementer", "summit"])
@pytest.mark.parametrize("legacy_launch", [False, True])
def test_direct_mcp_chat_keeps_apex_and_its_sandbox(tmp_path: Path, mode: str, legacy_launch: bool) -> None:
    rig = Rig(tmp_path)
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    repo = commands.job_settings(rig.web, "sv-netauth").repo_key
    tools = build_control_server(runtime, repository=repo)._tool_manager
    made = asyncio.run(tools.call_tool("conversation_start", {"mode": mode, "task": "Inspect the project."}))
    job = made["job_id"]
    if legacy_launch:
        launch = json.loads(rig.web.q.conversation_launch(job_id=job).launch)
        launch["started_by"] = launch.pop("created_by")
        with rig.web.q.transaction() as tx:
            tx.update_conversation_launch(id=job, launch=json.dumps(launch))
            tx.set_job_state(job_id=job, state="done")
        assert rig.web.reopen_conversation(job)["state"] == "running"
    assert commands.job_settings(rig.web, job).apex
    assert job in rig.web.cross_job_authorities()
    service = rig.make(job)
    rig.tick(0, service)
    assert rig.web.active_conversation_sessions(job)
    assert not rig.runners.launched[-1].get("unsandboxed")


def test_apex_lists_and_steers_loose_conversations_separately_from_storms(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.start()
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    repo = rig.service.config.repo_key
    apex = build_control_server(runtime, repository=repo)._tool_manager

    for tool, choices in (
        ("conversation_start", ["implementer", "summit", "investigate"]),
        ("storm_lifecycle", ["implementer", "summit", "investigate", "prime"]),
    ):
        mode_schema = apex.get_tool(tool).parameters["properties"]["mode"]
        assert mode_schema["enum"] == choices and mode_schema["default"] == "implementer"

    def call(tool, **arguments):
        return asyncio.run(apex.call_tool(tool, arguments))

    started = call("conversation_start", task="Explore shader bindings", mode="summit")
    cid = started["conversation_id"]
    assert commands.job_settings(rig.web, cid).apex
    assert started["url"] == f"/conversations/{cid}"
    assert [entry["id"] for entry in call("storms_list")["storms"]] == ["sv-netauth"]
    [conversation] = call("conversations_list")["conversations"]
    assert conversation["id"] == cid and conversation["sessions"] == []
    assert call("conversation_attach", conversation_id=cid, storm_id="sv-netauth")["storm_id"] == "sv-netauth"
    assert call("conversation_attach", conversation_id=cid)["storm_id"] is None
    child = call("conversation_start", task="Inspect the vertex layout", parent_job_id=started["job_id"])
    nested = call("conversation_inspect", conversation_id=child["conversation_id"])
    assert not commands.job_settings(rig.web, child["job_id"]).apex
    with pytest.raises(Exception, match="use investigate for read-only research"):
        call("conversation_start", mode="summit", task="Inspect shader bindings", parent_job_id=cid)
    assert nested["parent_job_id"] == started["job_id"] and nested["storm_id"] is None
    assert call("conversation_close", conversation_id=child["conversation_id"])["state"] == "done"

    rig.web.register_activation(
        activation_id="apex-1",
        job_id=started["job_id"],
        role="supervisor",
        task_ref=f"conversation:{cid}",
        tasking="Explore",
    )
    args = {"conversation_id": cid, "action": "session_message", "request_id": "next", "message": "Trace imports."}
    assert call("conversation_steer", **args)["status"] == "queued"
    assert call("conversation_steer", **args)["duplicate"]
    assert call("conversation_inspect", conversation_id=cid)["sessions"][0]["session_id"] == "apex-1"
    with pytest.raises(Exception, match="no such storm in this repository"):
        call("storm_lifecycle", action="pause", job_id=started["job_id"])

    same_name_other_forge = f"https://other.invalid/{rig.service.config.repo}"
    other = build_control_server(runtime, repository=same_name_other_forge)._tool_manager
    assert asyncio.run(other.call_tool("conversations_list", {}))["conversations"] == []
    with pytest.raises(Exception, match="no such conversation in this repository"):
        asyncio.run(other.call_tool("conversation_close", {"conversation_id": cid}))
    with pytest.raises(Exception, match="needs an instance project configuration"):
        asyncio.run(other.call_tool("conversation_start", {"task": "Wrong forge"}))

    with pytest.raises(Exception, match="busy or its runner is unavailable"):
        call("close_conversation", conversation_id=cid)
    assert call("close_conversation", conversation_id=cid, force=True)["state"] == "done"
    assert call("conversations_list")["conversations"] == []
    assert {row["id"] for row in call("conversations_list", include_closed=True)["conversations"]} == {
        cid,
        child["conversation_id"],
    }


@pytest.mark.parametrize("tool", ["close_conversation", "conversation_close", "storm_lifecycle"])
def test_all_apex_close_tools_enforce_child_ownership_and_idleness(tmp_path: Path, monkeypatch, tool: str) -> None:
    rig = Rig(tmp_path)
    rig.start()
    apextools = build_control_server(
        SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path), repository=rig.service.config.repo_key
    )._tool_manager
    # Use the same runner probe as the rest of the dispatcher tests.
    idle_probe = commands.idle_conversation_sessions

    async def probe(store, job_id, instance_root, *, driver=None):
        return await idle_probe(store, job_id, instance_root, driver=rig.runners.driver)

    monkeypatch.setattr(commands, "idle_conversation_sessions", probe)

    def call(name, **arguments):
        return asyncio.run(apextools.call_tool(name, arguments))

    def close(cid, **kwargs):
        if tool == "storm_lifecycle":
            return call(tool, action="close_conversation", job_id=cid, **kwargs)
        return call(tool, conversation_id=cid, **kwargs)

    child = call("conversation_start", task="Implement a fix.")["conversation_id"]
    rig.tick(0, service=rig.make(child))
    [sid] = rig.web.active_conversation_sessions(child)
    with pytest.raises(Exception, match="conversation is busy"):
        close(child)
    assert rig.web.conversation(child)["state"] == "running"

    unrelated = commands.create_agent(rig.web, task="Independent work")["conversation_id"]
    for force in (False, True):
        with pytest.raises(Exception, match="only close a conversation it started"):
            close(unrelated, force=force)
    assert rig.web.conversation(unrelated)["state"] == "running"

    rig.settle(sid)
    assert close(child)["state"] == "done"

    forced = call("conversation_start", task="Run another task.")["conversation_id"]
    rig.tick(1, service=rig.make(forced))
    assert rig.web.active_conversation_sessions(forced)
    assert close(forced, force=True)["state"] == "done"


def test_external_apex_close_rechecks_mail_accepted_during_idle_probe(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    external = Store(rig.web.path, migrate=False)
    apextools = build_control_server(
        SimpleNamespace(store=external, driver_path=rig.dispatch_path), repository=rig.service.config.repo_key
    )._tool_manager

    def call(name, **arguments):
        return asyncio.run(apextools.call_tool(name, arguments))

    child = call("conversation_start", task="Implement a fix.")["conversation_id"]
    rig.tick(1, service=rig.make(child))
    [sid] = rig.web.active_conversation_sessions(child)
    rig.settle(sid)
    rig.settle(head)
    idle_probe = commands.idle_conversation_sessions
    mailbox = rig.dispatch.watches.mailbox

    async def probe(store, job_id, instance_root, *, driver=None):
        assert not mailbox.has_pending(child)
        idle = await idle_probe(store, job_id, instance_root, driver=rig.runners.driver)
        assert idle == (sid,)
        # The dispatcher accepts the send on its own connection before the external close commits.
        rig.ask(head, "send_storm_message", job=child, message="Arrived during the probe.", message_id="racing-mail")
        rig.web.submit_watch_trigger(rig.service.job_id, source="test")
        await rig.service.run_once(now=NOW)
        assert mailbox.get("racing-mail")["state"] == "queued"
        return idle

    monkeypatch.setattr(commands, "idle_conversation_sessions", probe)
    with pytest.raises(Exception, match="pending actor mailbox messages"):
        call("conversation_close", conversation_id=child)
    assert rig.web.conversation(child)["state"] == "running"

    # Force still skips the probe and pending-mail guard. New sends cannot cross a committed close.
    assert call("conversation_close", conversation_id=child, force=True)["state"] == "done"
    rig.ask(head, "send_storm_message", job=child, message="Too late.", message_id="late-mail")
    rig.tick(2)
    assert mailbox.get("late-mail") is None
    assert "cannot send a new mailbox message to a closed conversation" in rig.told(head)
