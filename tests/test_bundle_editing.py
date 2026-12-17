"""An applied bundle is read and revised online: an actor bundle's prompt or model. Every revision is
a new content-addressed bundle checked as a build checks it; the one it replaces stays. A bundle holds
no goal: a storm's goal is its own, restated on the storm, never in the bundle it was invoked from."""

from __future__ import annotations

from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.bundles.binding import active_manifest, job_binding, resolve
from firestorm.bundles.editing import applied, bundle, revise_actor, revise_capacity
from firestorm.bundles.manifest import BundleError, build_stormfile, install
from firestorm.watch.commands import create_supervisor

STORMFILE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
SECRETS = {"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"}


@pytest.fixture
def instance(tmp_path: Path) -> Path:
    root = tmp_path / "instance"
    install(build_stormfile(STORMFILE), root, environ=SECRETS, read_1password=lambda _: True)
    return root


def critic(found: list[dict]) -> dict:
    [flowset] = found
    return next(actor for actor in flowset["actors"] if actor["target"] == "cl-review")


def test_an_applied_flowset_shows_every_actor(instance: Path) -> None:
    [flowset] = applied(instance)
    assert flowset["flowset"] == "contact-light" and flowset["revisions"] == []
    review = critic([flowset])
    assert (review["name"], review["model"]["model"], review["template"]["path"]) == (
        "critic",
        "gpt-6.1-sol",
        "prompts/critic.md.j2",
    )
    assert "{{ head_sha }}" in review["template"]["source"]
    assert "goals" not in flowset


def test_capacity_revision_uses_prime_capability_for_a_renamed_template(instance: Path) -> None:
    [active] = applied(instance)
    original = bundle(instance, active["manifest_id"])
    [flowset] = original.manifest["flowsets"]
    next(flow for flow in flowset["flows"] if flow["name"] == "cl-prime")["rule"] = "project_prime"
    install(original, instance, environ=SECRETS, read_1password=lambda _: True)

    revised = revise_capacity(
        instance, flowset="contact-light", target="cl-prime", slots=5, max_open=7,
        note="Reserve space for follow-ups", expected_manifest_id=original.manifest_id,
    )
    applied_prime = resolve(instance, "cl-prime")
    assert applied_prime.manifest_id == revised.manifest_id
    assert applied_prime.target["rule"] == "project_prime"
    tasks = applied_prime.targets[applied_prime.target["attr"]["minion_ref"]["ref"]]["attr"]
    assert (tasks["slots"], tasks["max_open"]) == (5, 7)


def test_a_revised_prompt_is_a_new_bundle_checked_against_its_rules_inputs(instance: Path) -> None:
    before = applied(instance)[0]["manifest_id"]
    source = critic(applied(instance))["template"]["source"]
    with pytest.raises(BundleError, match="uses head_plan, which review_minion does not pass its critic"):
        revise_actor(
            instance,
            flowset="contact-light",
            target="cl-review",
            note="x",
            template_source=source + "\nThe plan: {{ head_plan }}\n",
        )
    assert applied(instance)[0]["manifest_id"] == before  # a refused revision changes nothing
    revised = revise_actor(
        instance,
        flowset="contact-light",
        target="cl-review",
        note="Name the merge base.",
        template_source=source + "\nCompare against {{ merge_base }}.\n",
        model="openai/gpt-6-luna",
    )
    [flowset] = applied(instance)
    assert flowset["manifest_id"] == revised.manifest_id != before
    review = critic([flowset])
    assert review["template"]["source"].endswith("Compare against {{ merge_base }}.\n")
    assert review["model"]["model"] == "gpt-6-luna" and review["model"]["thinking"] == "high"
    assert flowset["revisions"] == [
        {
            "at": flowset["revisions"][0]["at"],
            "parent": before,
            "target": "cl-review",
            "attr": "critic",
            "note": "Name the merge base.",
        }
    ]
    # The bundle it replaced is still there, as anything started on it read it.
    assert critic_source(bundle(instance, before)) == source


def test_mid_flow_actor_mutation_reaches_job_binding_on_next_tick(instance: Path) -> None:
    before_ptr, source = active_manifest(instance), critic(applied(instance))["template"]["source"]
    revised = revise_actor(
        instance,
        flowset="contact-light",
        target="cl-review",
        note="Tune mid-flow",
        model="openrouter/google/gemini-4-neon",
        tier="fast",
        thinking="medium",
        budget_seconds=1800,
        timeouts={"default": 120, "bash": 300},
        template_source=source + "\nTuned {{ pr }}.\n",
    )
    assert active_manifest(instance) != before_ptr
    bound = job_binding(instance, "cl-review", ("critic",))
    p = bound["roles"]["critic"]["persona"]
    assert (bound["manifest_id"], p["provider"], p["model"], p["tier"], p["thinking"], p["budget"]) == (
        revised.manifest_id,
        "openrouter",
        "google/gemini-4-neon",
        "fast",
        "medium",
        {"max_elapsed_seconds": 1800},
    )
    assert bound["roles"]["critic"]["tool_timeouts"] == {"default": 120, "bash": 300}
    assert bound["roles"]["critic"]["template_source"].endswith("Tuned {{ pr }}.\n")


def critic_source(old) -> str:
    [flowset] = old.manifest["flowsets"]
    [review] = [flow for flow in flowset["flows"] if flow["name"] == "cl-review"]
    return old.layers[review["attr"]["critic"]["template"]["digest"]]


def test_the_console_reads_and_revises_an_applied_bundle_and_never_its_goal(
    instance: Path, tmp_path: Path, monkeypatch
) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(instance))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    create_supervisor(
        runtime.store,
        name="no-sim-godot",
        title="No sim",
        goal="The old goal.",
        project={
            "name": "contact-light/source",
            "forge": "https://git.tirefireind.us",
            "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
            "trusted_ref": "trunk",
        },
    )
    client = TestClient(
        Starlette(
            routes=[
                route
                for route in app_module.app.routes
                if isinstance(route, Route) and route.path.startswith("/api/bundles")
            ]
        )
    )
    try:
        listed = client.get("/api/bundles").json()
        assert [flowset["flowset"] for flowset in listed["flowsets"]] == ["contact-light"]
        one = client.get(f"/api/bundles/{listed['flowsets'][0]['manifest_id']}").json()
        assert (
            one["manifest_id"] == listed["flowsets"][0]["manifest_id"] and one["flowsets"][0]["name"] == "contact-light"
        )
        refused = client.post(
            "/api/bundles/actor",
            json={"flowset": "contact-light", "target": "cl-review", "note": "x", "template_source": "{{ nonsense }}"},
        )
        assert refused.status_code == 409 and "nonsense" in refused.json()["error"]
        # A storm's goal is restated on the storm (/api/jobs/<job>/goal): a bundle has none to revise.
        goal = client.post(
            "/api/bundles/goal",
            json={
                "flowset": "contact-light",
                "target": "cl-prime",
                "note": "Restated by the director.",
                "text": "The new goal.",
            },
        )
        assert goal.status_code in (404, 405)
        assert runtime.store.storm_configuration("sv-no-sim-godot")["options"]["goal"] == "The old goal."
        capacity = client.post(
            "/api/bundles/capacity",
            json={
                "flowset": "contact-light",
                "target": "sv-no-sim-godot",
                "note": "Available quota",
                "expected_manifest_id": one["manifest_id"],
                "slots": 20,
                "max_open": 20,
                "allocation": {"tokens": 21, "implementer": 20, "finisher": 20, "prime": 1},
            },
        )
        assert capacity.status_code == 200, capacity.json()
        revised = client.get(f"/api/bundles/{capacity.json()['manifest_id']}").json()
        assert revised["invocations"]["sv-no-sim-godot"]["slots"] == 20
    finally:
        runtime.store.db.close()
