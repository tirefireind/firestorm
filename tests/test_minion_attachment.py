"""A prime that starts bare and brings its minions online by reference: the catalog it reads, a
minion attached without losing its conversation, and a minion invoked on one item."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient
from test_supervise import WORKING, Rig, pull

from firestorm import app as app_module
from firestorm.bundles.manifest import Bundle, activate, write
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


def test_catalog_enumerates_only_pointer_deployments_in_order(tmp_path: Path) -> None:
    rig = Rig(tmp_path)

    def publish(deployments: dict[str, str], active: str) -> None:
        bundle = Bundle(
            {
                "layers": [],
                "flowsets": [
                    {"name": name, "flows": [{"name": target, "adapter": "review"}]}
                    for name, target in deployments.items()
                ],
            }
        )
        write(bundle, tmp_path / "bundles" / bundle.manifest_id.removeprefix("sha256:"))
        activate(tmp_path, active, bundle.manifest_id, "2026-12-20T00:00:00+00:00")

    publish({"b": "review-b", "a": "retired-a"}, active="b")
    publish({"a": "review-a", "c": "unpublished-c"}, active="a")
    entries = commands.minion_catalog(rig.web, "sv-netauth", tmp_path)
    assert [(entry["name"], entry["flowset"]) for entry in entries if "kind" in entry] == [
        ("review-a", "a"),
        ("review-b", "b"),
    ]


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
