"""An applied bundle is read and revised online: an actor bundle's prompt or model. Every revision is
a new content-addressed bundle checked as a build checks it; the one it replaces stays. A bundle holds
no goal: a storm's goal is its own, restated on the storm, never in the bundle it was invoked from."""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.bundles import editing
from firestorm.bundles.binding import active_manifest, job_binding, resolve
from firestorm.bundles.editing import applied, applied_payload, bundle, revise_actor, revise_capacity
from firestorm.bundles.manifest import Bundle, BundleError, activate, build_stormfile, digest, install
from firestorm.watch.commands import create_supervisor

STORMFILE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
SECRETS = {"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"}


@pytest.fixture
def instance(tmp_path: Path) -> Path:
    root = tmp_path / "instance"
    install(build_stormfile(STORMFILE), root, environ=SECRETS, read_1password=lambda _: True)
    return root


def critic(summary: dict) -> dict:
    return next(actor for actor in summary["actors"] if actor["target"] == "cl-review")


def test_an_applied_group_shows_every_actor(instance: Path) -> None:
    groups = applied(instance)
    assert list(groups) == ["contact-light"]
    summary = groups["contact-light"]
    assert summary["revisions"] == []
    review = critic(summary)
    assert (review["name"], review["model"]["model"], review["template"]["path"]) == (
        "critic",
        "gpt-6.1-sol",
        "prompts/critic.md.j2",
    )
    assert "{{ head_sha }}" in review["template"]["source"]
    assert "goals" not in summary


def test_applied_payload_lists_duplicates_but_revision_uses_the_last_local_target(tmp_path: Path) -> None:
    # Saved declarations can contain duplicates even though the compiler rejects new ones.
    source = "Review {{ pr }}.\n"
    key = digest(source)
    actor = {
        "role": "critic",
        "model": {"provider": "openai", "model": "gpt-6.1-sol"},
        "budget": {"seconds": 60},
        "timeouts": {},
        "template": {"path": "critic.md.j2", "digest": key},
    }

    def review(actor_name: str) -> dict:
        return {
            "name": "review",
            "rule": "review_minion",
            "inputs": {"critic": ["pr"]},
            "attr": {"critic": {"kind": "actor_bundle", "name": actor_name, "env": {}, **actor}},
        }

    original = Bundle(
        {
            "layers": [key],
            "modules": {},
            "secrets": [],
            "flowsets": [
                {"name": "selected", "flows": [review("first"), review("last")], "triggers": []},
                {"name": "sibling", "flows": [review("other")], "triggers": []},
            ],
        },
        {key: source},
    )
    old_dir = install(original, tmp_path, environ={})
    old_bytes = (old_dir / "manifest.json").read_bytes()

    def summary(name: str, *names: str) -> dict:
        return {
            "flowset": name,
            "manifest_id": original.manifest_id,
            "actors": [
                {
                    "target": "review",
                    "attr": "critic",
                    "name": actor_name,
                    **actor,
                    "template": {"path": "critic.md.j2", "digest": key, "source": source},
                }
                for actor_name in names
            ],
            "revisions": [],
        }

    assert applied_payload(applied(tmp_path)) == {
        "flowsets": [summary("selected", "first", "last"), summary("sibling", "other")]
    }
    now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
    revised = revise_actor(
        tmp_path, group_name="selected", target="review", note=" Tune review ", thinking="high", now=now
    )
    expected = json.loads(old_bytes)
    del expected["manifest_id"]
    expected["flowsets"][0]["flows"][1]["attr"]["critic"]["model"]["thinking"] = "high"
    expected["revisions"] = [
        {
            "at": now.isoformat(),
            "parent": original.manifest_id,
            "target": "review",
            "attr": "critic",
            "note": "Tune review",
        }
    ]
    assert revised.manifest_id == Bundle(expected).manifest_id
    revised_dir = tmp_path / "bundles" / revised.manifest_id.removeprefix("sha256:")
    assert (revised_dir / "manifest.json").read_bytes() == (
        json.dumps({"manifest_id": revised.manifest_id, **expected}, indent=1, sort_keys=True) + "\n"
    ).encode()
    assert (old_dir / "manifest.json").read_bytes() == old_bytes
    assert applied_payload(applied(tmp_path))["flowsets"][1] == summary("sibling", "other")


def test_capacity_revision_uses_prime_capability_for_a_renamed_template(instance: Path) -> None:
    active = applied(instance)["contact-light"]
    original = bundle(instance, active["manifest_id"])
    [deployment] = original.iter_deployments()
    next(target for target in deployment.targets if target["name"] == "cl-prime")["rule"] = "project_prime"
    install(original, instance, environ=SECRETS, read_1password=lambda _: True)

    revised = revise_capacity(
        instance,
        group_name="contact-light",
        target="cl-prime",
        slots=5,
        max_open=7,
        note="Reserve space for follow-ups",
        expected_manifest_id=original.manifest_id,
    )
    applied_prime = resolve(instance, "cl-prime")
    assert applied_prime.manifest_id == revised.manifest_id
    assert applied_prime.target["rule"] == "project_prime"
    tasks = applied_prime.targets[applied_prime.target["attr"]["minion_ref"]["ref"]]["attr"]
    assert (tasks["slots"], tasks["max_open"]) == (5, 7)


def test_a_revised_prompt_is_a_new_bundle_checked_against_its_rules_inputs(instance: Path) -> None:
    before = applied(instance)["contact-light"]["manifest_id"]
    source = critic(applied(instance)["contact-light"])["template"]["source"]
    paths = {path: path.read_bytes() for path in (instance / "bundles").rglob("*") if path.is_file()}
    with pytest.raises(BundleError, match="uses head_plan, which review_minion does not pass its critic"):
        revise_actor(
            instance,
            group_name="contact-light",
            target="cl-review",
            note="x",
            template_source=source + "\nThe plan: {{ head_plan }}\n",
        )
    assert {path: path.read_bytes() for path in (instance / "bundles").rglob("*") if path.is_file()} == paths
    now = datetime(2026, 12, 19, 12, tzinfo=timezone.utc)
    revised = revise_actor(
        instance,
        group_name="contact-light",
        target="cl-review",
        note="Name the merge base.",
        template_source=source + "\nCompare against {{ merge_base }}.\n",
        model="openai/gpt-6-luna",
        now=now,
    )
    summary = applied(instance)["contact-light"]
    assert summary["manifest_id"] == revised.manifest_id != before
    review = critic(summary)
    assert review["template"]["source"].endswith("Compare against {{ merge_base }}.\n")
    assert review["model"]["model"] == "gpt-6-luna" and review["model"]["thinking"] == "high"
    assert summary["revisions"] == [
        {
            "at": now.isoformat(),
            "parent": before,
            "target": "cl-review",
            "attr": "critic",
            "note": "Name the merge base.",
        }
    ]
    # The bundle it replaced is still there, as anything started on it read it.
    assert critic_source(bundle(instance, before)) == source


@pytest.mark.parametrize("duplicate", ["deployment", "actor attr"])
def test_edit_refuses_ambiguous_selection_before_writing(instance: Path, duplicate: str) -> None:
    original = bundle(instance, applied(instance)["contact-light"]["manifest_id"])
    if duplicate == "deployment":
        original.deployments.append(copy.deepcopy(original.deployments[0]))
        error, message = ValueError, "too many values to unpack"
    else:
        [deployment] = original.iter_deployments()
        attrs = deployment.target_index()["cl-review"]["attr"]
        attrs["extra_critic"] = copy.deepcopy(attrs["critic"])
        error, message = BundleError, "cl-review has 2 actor_bundle attrs; name the one to revise"
    install(original, instance, environ=SECRETS, read_1password=lambda _: True)
    before = {path: path.read_bytes() for path in (instance / "bundles").rglob("*") if path.is_file()}
    with pytest.raises(error, match=message):
        revise_actor(instance, group_name="contact-light", target="cl-review", note="Tune", thinking="high")
    assert {path: path.read_bytes() for path in (instance / "bundles").rglob("*") if path.is_file()} == before


def test_revision_cas_preserves_a_concurrent_publisher(instance: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pin = applied(instance)["contact-light"]["manifest_id"]
    replacement = bundle(instance, pin)
    replacement.manifest["independent_change"] = True
    at = "2026-12-19T12:00:00+00:00"
    replacement_dir = editing.write(replacement, instance / "bundles" / replacement.manifest_id.removeprefix("sha256:"))

    def race(root: Path, name: str, new_pin: str, now: str, *, expected: str) -> None:
        assert expected == pin
        activate(root, name, replacement.manifest_id, at)
        activate(root, name, new_pin, now, expected=expected)

    monkeypatch.setattr(editing, "activate", race)
    with pytest.raises(BundleError, match="the applied bundle changed; read its current manifest before revising"):
        revise_capacity(
            instance, group_name="contact-light", target="cl-review", slots=2, note="Tune", expected_manifest_id=pin
        )
    assert json.loads((instance / "bundles" / "active" / "contact-light.json").read_text()) == {
        "manifest_id": replacement.manifest_id,
        "installed_at": at,
    }
    assert (replacement_dir / "manifest.json").exists()
    assert bundle(instance, pin).manifest_id == pin


def test_mid_flow_actor_mutation_reaches_job_binding_on_next_tick(instance: Path) -> None:
    before_ptr, source = active_manifest(instance), critic(applied(instance)["contact-light"])["template"]["source"]
    revised = revise_actor(
        instance,
        group_name="contact-light",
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
    [deployment] = old.iter_deployments()
    [review] = [target for target in deployment.targets if target["name"] == "cl-review"]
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
    runtime.runner_root = tmp_path / "runners"
    activation = runtime.runner_root / "bundle-reader"
    activation.mkdir(parents=True)
    (activation / "activation.token").write_text("test-token")
    runtime.store.register_activation(
        activation_id=activation.name,
        job_id="sv-no-sim-godot",
        role="supervisor",
        task_ref="goal:sv-no-sim-godot",
        tasking="Read applied bundles",
    )
    client = TestClient(
        Starlette(
            routes=[
                route
                for route in app_module.app.routes
                if isinstance(route, Route)
                and (route.path.startswith("/api/bundles") or route.path in {"/api/agent/bundles", "/api/agent/look"})
            ]
        )
    )
    try:
        summary = applied(instance)["contact-light"]
        expected = {"flowsets": [{"flowset": "contact-light", **summary}]}
        assert client.get("/api/bundles").json() == expected
        headers = {"Authorization": "Bearer test-token"}
        read = client.post(
            "/api/agent/bundles", headers=headers, json={"activation_id": activation.name, "action": "read"}
        )
        assert read.status_code == 200 and read.json() == {"ok": True, **expected}
        look = client.post(
            "/api/agent/look", headers=headers, json={"activation_id": activation.name, "what": "bundles"}
        )
        assert look.status_code == 200 and look.json() == {"ok": True, "result": expected}
        denied = client.post(
            "/api/agent/bundles",
            headers=headers,
            json={"activation_id": activation.name, "action": "revise_actor", "flowset": "another-group"},
        )
        assert denied.status_code == 403
        assert denied.json() == {"error": "a prime revises only the flowset its own job is in"}
        manifest_id = summary["manifest_id"]
        one = client.get(f"/api/bundles/{manifest_id}").json()
        assert one == {"manifest_id": manifest_id, **bundle(instance, manifest_id).manifest}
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
        actor = client.post(
            "/api/agent/bundles",
            headers=headers,
            json={
                "activation_id": activation.name,
                "action": "revise_actor",
                "flowset": "contact-light",
                "target": "cl-review",
                "note": "Use the faster tier",
                "tier": "fast",
            },
        )
        assert actor.status_code == 200, actor.json()
        updated_id = applied(instance)["contact-light"]["manifest_id"]
        assert actor.json() == {"ok": True, "manifest_id": updated_id}
        assert updated_id != manifest_id
        capacity = client.post(
            "/api/bundles/capacity",
            json={
                "flowset": "contact-light",
                "target": "sv-no-sim-godot",
                "note": "Available quota",
                "expected_manifest_id": updated_id,
                "slots": 20,
                "max_open": 20,
                "allocation": {"tokens": 21, "implementer": 20, "finisher": 20, "prime": 1},
            },
        )
        assert capacity.status_code == 200, capacity.json()
        revised = client.get(f"/api/bundles/{capacity.json()['manifest_id']}").json()
        assert revised["invocations"]["sv-no-sim-godot"]["slots"] == 20
        assert client.get(f"/api/bundles/{manifest_id}").json() == one
    finally:
        runtime.store.db.close()
