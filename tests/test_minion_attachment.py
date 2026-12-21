"""A prime that starts bare and brings its minions online by reference: the catalog it reads, a
minion attached without losing its conversation, and a minion invoked on one item."""

from __future__ import annotations

import json
from importlib.resources import files
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient
from test_supervise import WORKING, Rig, pull

from firestorm import app as app_module
from firestorm.bundles.actions import BINDINGS, prime_actions
from firestorm.bundles.manifest import Bundle, activate, write
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY, AttachmentPolicy
from firestorm.watch import commands


def bare(rig: Rig) -> str:
    """The rig's prime, revised to start with no minion attached, and started."""
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "minions": []},
        note="A bare prime",
    )
    return rig.start()


def test_a_bare_prime_reads_its_catalog_and_attaches_a_minion_without_losing_its_session(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = bare(rig)
    catalog = {entry["name"]: entry for entry in commands.minion_catalog(rig.web, "sv-netauth")}
    assert {name: entry["attached"] for name, entry in catalog.items()} == {
        "mend": False,
        "rebase": False,
        "review": True,
    }
    rig.ask(head, "create_branch", branch=WORKING)
    # Nothing implements a task until a mend minion is attached: refused before it is queued.
    with pytest.raises(ValueError, match="no mend minion is attached to sv-netauth; attach_minion mend first"):
        rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rig.ask(head, "attach_minion", minion="mend")
    rig.tick(10)
    rig.settle(head)
    rig.tick(20)
    assert "attached the mend minion: spawn_task and invoke_minion mend now start implementers" in rig.told(head)
    assert rig.web.storm_configuration("sv-netauth")["options"]["minions"] == ["mend"]
    assert head not in rig.runners.stopped  # the same session, its conversation whole
    assert commands.minion_catalog(rig.web, "sv-netauth")[0]["attached"]
    # Attached, it is invoked on one item: an implementer starts on the task.
    rig.ask(head, "invoke_minion", minion="mend", title="Task", brief="b", base=WORKING)
    rig.tick(60)
    assert [launch["role"] for launch in rig.runners.launched].count("mender") == 1


def test_catalog_and_attachment_use_builtin_then_pointer_order(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = bare(rig)

    def publish(deployments: dict[str, dict[str, str]], active: str) -> None:
        bundle = Bundle(
            {
                "layers": [],
                "flowsets": [
                    {"name": name, "flows": [{"name": target, "adapter": kind} for target, kind in targets.items()]}
                    for name, targets in deployments.items()
                ],
            }
        )
        write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
        activate(tmp_path, active, bundle.manifest_id, "2026-12-20T00:00:00+00:00")

    publish({"b": {"shared": "rebase"}, "a": {"retired-a": "review"}}, active="b")
    publish({"a": {"review": "rebase", "shared": "mend"}, "c": {"unpublished-c": "review"}}, active="a")
    job_id = "sv-netauth"
    mend, rebase, review, *targets = commands.minion_catalog(rig.web, job_id, tmp_path)
    assert [entry["name"] for entry in (mend, rebase, review)] == ["mend", "rebase", "review"]
    assert mend["invoke"] == {
        "action": "spawn_task",
        "takes": ["title", "brief", "base"],
        "may": ["pr", "item", "rows", "allow_new_tests"],
    }
    assert [(entry["name"], entry["flowset"], entry["kind"]) for entry in targets] == [
        ("review", "a", "rebase"),
        ("shared", "a", "mend"),
        ("shared", "b", "rebase"),
    ]
    assert review["attached"] and all("invoke" not in entry for entry in targets)
    assert commands.attach_minion(rig.web, job_id, "review", note="Built-in wins", instance_root=tmp_path) == (
        "review",
        [],
    )
    # Listing an applied target does not grant queued commands access to its name.
    with pytest.raises(ValueError, match="there is no minion called shared; the catalog has mend, rebase, review"):
        rig.ask(head, "attach_minion", minion="shared")
    assert commands.attach_minion(rig.web, job_id, "shared", note="First pointer wins", instance_root=tmp_path) == (
        "mend",
        ["mend"],
    )


@pytest.mark.parametrize("explicit_empty", [False, True], ids=["omitted", "empty"])
def test_live_and_scoped_commands_use_the_same_saved_attachment_gate(tmp_path: Path, explicit_empty: bool) -> None:
    rig = Rig(tmp_path)
    job_id = "sv-netauth"
    head = bare(rig) if explicit_empty else rig.start()
    payload = {"title": "Task", "brief": "Move state.", "base": WORKING}

    def scoped() -> dict:
        return commands.submit_scoped_task_command(
            rig.web,
            dispatch_path=rig.dispatch_path,
            command_id="scoped",
            job_id=job_id,
            action="spawn_task",
            payload=payload,
        )

    if explicit_empty:
        for ask in (lambda: rig.ask(head, "invoke_minion", minion="mend", **payload), scoped):
            with pytest.raises(ValueError, match="no mend minion is attached to sv-netauth"):
                ask()
        assert not rig.web.wq.pending_job_commands(job_id=job_id).fetchall()
    else:
        assert "minions" not in rig.web.storm_configuration(job_id)["options"]
        rig.ask(head, "invoke_minion", minion="mend", **payload)
        result = scoped()
        queued = rig.web.wq.pending_job_commands(job_id=job_id).fetchall()
        assert {(row.id, row.activation_id) for row in queued} == {
            ("call-1", head),
            (result["command_id"], commands.CONTROL_MCP_OWNER),
        }
        assert all((row.action, json.loads(row.payload)) == ("spawn_task", payload) for row in queued)


def test_dispatch_rechecks_attachments_after_queueing(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    job_id = "sv-netauth"
    cfg = rig.web.storm_configuration(job_id)
    rig.web.revise_storm_configuration(
        job_id,
        expected_revision=cfg["revision"],
        options={**cfg["options"], "rebase": {"automatic": False}},
        note="Legacy defaults attach both capabilities when rebase is configured",
    )
    head = rig.start()
    assert commands.job_settings(rig.web, job_id).minions == ("mend", "rebase")
    rig.ask(head, "invoke_minion", minion="mend", title="Task", brief="b", base=WORKING)
    rig.ask(head, "rebase_pull", pr=1401)
    rig.ask(head, "invoke_minion", minion="review", pr=1401)
    rig.forgejo.pulls[1401] = pull(1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, author="claude")

    cfg = rig.web.storm_configuration(job_id)
    rig.web.revise_storm_configuration(
        job_id,
        expected_revision=cfg["revision"],
        options={**cfg["options"], "minions": []},
        note="Remove both attachments before dispatch",
    )
    summary = rig.tick(10)
    assert not summary.get("fault"), summary
    said = "\n".join(event.text for event in rig.service.work.records.events(job_id))
    assert f"no mend minion is attached to {job_id}" in said
    assert f"no rebase minion is attached to {job_id}" in said
    # Review reaches its own repository check without requiring an attachment.
    assert "no review watch covers" in said
    assert not rig.service.work.records.tasks(job_id)
    assert not rig.web.wq.pending_job_commands(job_id=job_id).fetchall()


def test_installed_attachment_invocations_match_the_command_abi() -> None:
    manifest = prime_actions().manifest
    for spec in ATTACHMENT_POLICY.capabilities.values():
        args = manifest[spec.action]["args"]
        assert spec.action in BINDINGS.values()
        assert set(spec.takes) == {name for name, arg in args.items() if arg["mandatory"]}
        assert set(spec.may) <= args.keys() - set(spec.takes)


@pytest.mark.parametrize("attachment", ["unknown", "review"])
def test_installed_gate_requires_a_saved_attachment(attachment: str) -> None:
    policy = json.loads(files("firestorm_starlark").joinpath("host/attachment_policy.json").read_text())
    policy["gates"]["task_dispatch"] = [attachment]
    with pytest.raises(ValueError, match="invalid installed attachment requirements for task_dispatch"):
        AttachmentPolicy.load(policy)


def test_a_minion_is_invoked_only_once_attached_and_review_always_serves(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = bare(rig)
    rig.forgejo.pulls[1401] = pull(1401, head_ref="arrdem/sv-netauth-1-task", base_ref=WORKING, author="claude")
    with pytest.raises(ValueError, match="no rebase minion is attached to sv-netauth; attach_minion rebase first"):
        rig.ask(head, "invoke_minion", minion="rebase", pr=1401)
    with pytest.raises(ValueError, match="invoke_minion rebase takes pr"):
        rig.ask(head, "invoke_minion", minion="rebase", title="x")
    # The review watch serves every prime: invoking it asks it to review a pull request now.
    rig.ask(head, "invoke_minion", minion="review", pr=1401, note="It moves the ledger by one row.")
    [stored] = [row for row in rig.web.wq.pending_job_commands(job_id="sv-netauth").fetchall()]
    assert (stored.action, json.loads(stored.payload)) == (
        "request_review",
        {"pr": 1401, "note": "It moves the ledger by one row."},
    )
    with pytest.raises(ValueError, match="there is no minion called tester; the catalog has mend, rebase, review"):
        rig.ask(head, "attach_minion", minion="tester")


def test_the_console_lists_the_catalog_and_attaches_by_reference(tmp_path: Path, monkeypatch) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    commands.create_supervisor(
        runtime.store,
        name="bare",
        title="Bare",
        goal="A goal.",
        project={
            "name": "contact-light/source",
            "forge": "https://git.tirefireind.us",
            "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
            "trusted_ref": "trunk",
        },
    )
    cfg = runtime.store.storm_configuration("sv-bare")
    runtime.store.revise_storm_configuration(
        "sv-bare",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "minions": []},
        note="A bare prime",
    )
    client = TestClient(
        Starlette(
            routes=[
                route
                for route in app_module.app.routes
                if isinstance(route, Route) and route.path in ("/api/minions/catalog", "/api/jobs/{job_id}/minions")
            ]
        )
    )
    try:
        listed = client.get("/api/minions/catalog", params={"job": "sv-bare"}).json()
        assert [(entry["name"], entry["attached"]) for entry in listed["minions"]] == [
            ("mend", False),
            ("rebase", False),
            ("review", True),
        ]
        attached = client.post("/api/jobs/sv-bare/minions", json={"minion": "rebase"})
        assert attached.status_code == 200 and attached.json()["minions"] == ["rebase"]
        assert client.post("/api/jobs/sv-bare/minions", json={"minion": "rebase"}).json()["minions"] == ["rebase"]
        refused = client.post("/api/jobs/sv-bare/minions", json={"minion": "nothing"})
        assert refused.status_code == 409 and "no minion called nothing" in refused.json()["error"]
    finally:
        runtime.store.db.close()
