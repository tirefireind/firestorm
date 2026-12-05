"""A separate MCP operator can drive an existing instance through its bounded tools."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient
from test_bundle_binding import SECRETS, apply
from test_supervise import WORKING, Rig

from firestorm.bundles.manifest import build_stormfile, install
from firestorm.mcp import apex_http_app, build_apex
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands


def test_apex_reads_scoped_storms_and_queues_validated_tasks(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    repo = rig.service.config.repo_key
    other = {**commands.packaged_project(), "name": "another/repo", "clone": "ssh://forge/another/repo.git"}
    commands.create_supervisor(rig.web, name="other", title="Other scope", goal="Different repository.", project=other)
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    server = build_apex(runtime, repository=repo)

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
    first = call("storm_task_control", **args)
    assert first["duplicate"] is False and call("storm_task_control", **args)["duplicate"] is True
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
    server = build_apex(runtime, repository=repo)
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
    with TestClient(apex_http_app(server, "streamable-http", "test-shell-token")) as client:
        assert client.get("/mcp").status_code == 401
        assert client.get("/mcp", headers={"Authorization": "Bearer wrong"}).status_code == 401
        assert client.get("/mcp", headers={"Authorization": "Bearer test-shell-token"}).status_code != 401


def test_apex_queues_owner_messages_and_unblocks_a_plan_under_its_revision(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    head = rig.start()
    job = "sv-netauth"
    server = build_apex(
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
    assert call("storm_lifecycle", action="close_conversation", job_id=conv_id)["state"] == "done"


def test_apex_lists_and_steers_loose_conversations_separately_from_storms(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.start()
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    repo = rig.service.config.repo_key
    apex = build_apex(runtime, repository=repo)._tool_manager

    def call(tool, **arguments):
        return asyncio.run(apex.call_tool(tool, arguments))

    started = call("conversation_start", task="Explore shader bindings", mode="summit")
    cid = started["conversation_id"]
    assert started["url"] == f"/conversations/{cid}"
    assert [entry["id"] for entry in call("storms_list")["storms"]] == ["sv-netauth"]
    [conversation] = call("conversations_list")["conversations"]
    assert conversation["id"] == cid and conversation["sessions"] == []
    assert call("conversation_attach", conversation_id=cid, storm_id="sv-netauth")["storm_id"] == "sv-netauth"
    assert call("conversation_attach", conversation_id=cid)["storm_id"] is None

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
    other = build_apex(runtime, repository=same_name_other_forge)._tool_manager
    assert asyncio.run(other.call_tool("conversations_list", {}))["conversations"] == []
    with pytest.raises(Exception, match="no such conversation in this repository"):
        asyncio.run(other.call_tool("conversation_close", {"conversation_id": cid}))
    with pytest.raises(Exception, match="needs an instance project configuration"):
        asyncio.run(other.call_tool("conversation_start", {"task": "Wrong forge"}))

    assert call("conversation_close", conversation_id=cid)["state"] == "done"
    assert call("conversations_list")["conversations"] == []
    assert call("conversations_list", include_closed=True)["conversations"][0]["id"] == cid
