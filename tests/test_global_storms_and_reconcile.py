"""Tests for global repo-parameterized storm graphs, trunk Stormfile reconciliation, and zero-storm projects."""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import subprocess
import uuid
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import add_job, seed_graph_job, supervisor_graph
from starlette.applications import Starlette
from starlette.testclient import TestClient

from firestorm import app as web
from firestorm.bundles.binding import available_templates, resolve
from firestorm.bundles.cli import main as bundle_cli
from firestorm.bundles.editing import revise_capacity
from firestorm.bundles.manifest import Bundle, BundleError, build_stormfile, install, read
from firestorm.bundles.personas import coordinator_actor_defaults
from firestorm.bundles.reconcile import _retire_standing_jobs, read_reconcile_state, reconcile_project_stormfile
from firestorm.driver.main import _register_applied_jobs
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.agent import session_allows
from firestorm.plugins.git import CheckoutError, ReviewCheckout
from firestorm.projects import describe
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.audit import ResourceAudit
from firestorm.watch.service import WatchService
from firestorm.watch.supervise import Records, Supervising

SECRETS = {"FIRESTORM_AUTHOR_TOKEN": "author-secret", "FIRESTORM_REVIEWER_TOKEN": "reviewer-secret"}

GLOBAL_STORMFILE = """\
load("//projects/firestorm/defs:minions.star", "mend_minion", "prime", "rebase_minion", "review_minion")

AUTHOR = storm.identity(
    login = "claude",
    token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"),
    name = "claude",
    email = "claude@claude.ai",
)
REVIEWER = storm.identity(
    login = "claude-reviewer",
    token = storm.env_secret("FIRESTORM_REVIEWER_TOKEN"),
)

critic = storm.actor(
    name = "global-critic",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/critic.md.j2"),
)
implementer = storm.actor(
    name = "global-implementer",
    role = "mender",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/implementer.md.j2"),
)
head = storm.actor(
    name = "global-prime",
    role = "prime",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "apex"),
    template = storm.prompt("prompts/prime.md.j2"),
)

g_rebase = rebase_minion(name = "global-rebase", identity = AUTHOR)
g_review = review_minion(name = "global-review", critic = critic, identity = REVIEWER)
g_tasks = mend_minion(
    name = "global-tasks",
    mender = implementer,
    identity = AUTHOR,
    review_ref = g_review,
    rebase_ref = g_rebase,
)
g_prime = prime(
    name = "standard-prime",
    head = head,
    minion_ref = g_tasks,
    review_ref = g_review,
    rebase_ref = g_rebase,
    allocation = storm.allocation(4, implementer = 4, finisher = 2, prime = 1),
)

storm.apply([storm.flowset(name = "global-storms", flows = [g_rebase, g_review, g_tasks, g_prime])])
"""

PROJECT_STORMFILE = """\
load("//projects/firestorm/defs:minions.star", "mend_minion", "prime", "rebase_minion", "review_minion")

REPO = storm.current_repo()
AUTHOR = storm.identity(
    login = "claude",
    token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"),
    name = "claude",
    email = "claude@claude.ai",
)
REVIEWER = storm.identity(
    login = "claude-reviewer",
    token = storm.env_secret("FIRESTORM_REVIEWER_TOKEN"),
)
critic = storm.actor(
    name = "proj-critic",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/critic.md.j2"),
)
implementer = storm.actor(
    name = "proj-impl",
    role = "mender",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/implementer.md.j2"),
)
head = storm.actor(
    name = "proj-prime",
    role = "prime",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "apex"),
    template = storm.prompt("prompts/prime.md.j2"),
)

p_rebase = rebase_minion(name = "acme-rebase", repo = REPO, identity = AUTHOR)
p_review = review_minion(name = "acme-review", repo = REPO, critic = critic, identity = REVIEWER)
p_tasks = mend_minion(
    name = "acme-tasks",
    repo = REPO,
    mender = implementer,
    identity = AUTHOR,
    review_ref = p_review,
    rebase_ref = p_rebase,
)
p_prime = prime(
    name = "acme-prime",
    repo = REPO,
    head = head,
    minion_ref = p_tasks,
    review_ref = p_review,
    rebase_ref = p_rebase,
    allocation = storm.allocation(4, implementer = 4, finisher = 2, prime = 1),
)

storm.apply([
    storm.flowset(
        name = "acme-widget",
        flows = [p_rebase, p_review, p_tasks, p_prime],
        triggers = [
            storm.trigger(
                target = p_review,
                source = source.forgejo_pulls(REPO, REVIEWER),
                on = [storm.timer(duration.minutes(5))],
            ),
        ],
    ),
])
"""


def _init_repo(path: Path, origin: str = "ssh://forgejo@git.example.com/acme/widget.git") -> Path:
    path.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(path), "init", "-q", "-b", "trunk"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.name", "test"], check=True)
    subprocess.run(["git", "-C", str(path), "config", "user.email", "test@example.com"], check=True)
    subprocess.run(["git", "-C", str(path), "remote", "add", "origin", origin], check=True)
    (path / "README.md").write_text("# widget\n")
    subprocess.run(["git", "-C", str(path), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(path), "commit", "-qm", "initial"], check=True)
    return path


def test_global_storm_graph_can_be_invoked_for_any_specific_repository(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    sf = tmp_path / "Stormfile"
    sf.write_text(GLOBAL_STORMFILE)
    bundle = build_stormfile(sf)
    install(bundle, instance, environ=SECRETS, read_1password=lambda _: True)

    repo_a = ("https://git.example.com", "acme/alpha")
    repo_b = ("https://git.example.com", "acme/beta")
    assert [t["name"] for t in available_templates(instance, repository=repo_a)] == ["standard-prime"]
    assert [t["scope"] for t in available_templates(instance, repository=repo_a)] == ["global"]

    # Global templates are NEVER implicitly bound without naming the template explicitly.
    assert resolve(instance, "sv-one", repository=repo_a, invoke=True) is None

    # Explicitly invoking the global template for acme/alpha binds acme/alpha onto the prime AND its minions.
    project_a = {
        "kind": "git_repo",
        "name": "alpha",
        "forge": "https://git.example.com",
        "repo": "acme/alpha",
        "clone": "ssh://forgejo@git.example.com/acme/alpha.git",
        "trusted_ref": "trunk",
    }
    found = resolve(
        instance,
        "sv-alpha",
        title="Alpha goal",
        repository=repo_a,
        project_repo=project_a,
        template="standard-prime",
        invoke=True,
    )
    assert found is not None
    assert found.target["attr"]["repo"]["repo"] == "acme/alpha"
    assert found.targets["global-tasks"]["attr"]["repo"]["repo"] == "acme/alpha"
    assert found.targets["global-review"]["attr"]["repo"]["repo"] == "acme/alpha"
    assert found.targets["global-rebase"]["attr"]["repo"]["repo"] == "acme/alpha"

    # Creating a storm via create_supervisor against repo_b with template="standard-prime" succeeds,
    # while omitting template fails cleanly (no silent fallback).
    store = Store(tmp_path / "web.sqlite3")
    try:
        checkout_b = _init_repo(tmp_path / "beta", origin="ssh://forgejo@git.example.com/acme/beta.git")
        proj_b = store.add_project(path=str(checkout_b))
        with pytest.raises(ValueError, match="no storm template is applied"):
            commands.create_supervisor(
                store, name="no-tpl", title="No tpl", goal="g", project=proj_b, instance_root=instance
            )
        made = commands.create_supervisor(
            store,
            name="beta-run",
            title="Beta run",
            goal="Ship beta",
            project=proj_b,
            template="standard-prime",
            instance_root=instance,
        )
        assert made["job_id"] == "sv-beta-run"
        assert store.job("sv-beta-run")["project"] == "acme/beta"
        assert commands.job_template(store, "sv-beta-run") == "standard-prime"
    finally:
        store.db.close()


def test_catalog_order_does_not_determine_the_resolved_target(tmp_path: Path) -> None:
    def publish(name: str, *targets: dict) -> str:
        deployment = {"name": name, "flows": list(targets), "triggers": []}
        bundle = Bundle({"flowsets": [deployment], "layers": [], "secrets": []})
        install(bundle, tmp_path, environ={})
        return bundle.manifest_id

    repo = {"forge": "https://git.example.com/", "repo": "acme/widget"}
    scope = ("https://git.example.com", "acme/widget")
    shared = {"name": "shared", "rule": "prime", "attr": {"repo": repo}}
    direct = {"name": "direct", "rule": "review_minion", "attr": {"repo": repo}}
    global_pin = publish("a-global", {**shared, "attr": {"repo": None}})
    custom = {**shared, "name": "custom", "rule": "project_rule", "template": True}
    project_pin = publish("b-project", shared, direct, custom)
    publish("c-later", {**direct, "name": "later"})

    assert available_templates(tmp_path, repository=scope) == [
        {"name": "shared", "scope": "global", "manifest_id": global_pin}
    ]
    invoked = resolve(tmp_path, "sv-new", repository=scope, template="shared")
    assert invoked is not None and invoked.manifest_id == project_pin
    assert invoked.target["name"] == "sv-new" and invoked.target["invoked_from"] == "shared"

    # An explicit template flag allows resolution but does not supply a catalog binding.
    explicit = resolve(tmp_path, "sv-custom", repository=scope, template="custom")
    assert explicit is not None and explicit.target["rule"] == "project_rule"

    standing = resolve(tmp_path, "direct", repository=scope, invoke=True)
    assert standing is not None and standing.target == direct

    default = resolve(tmp_path, "later", repository=scope, project_default=True, invoke=True)
    assert default is not None and default.manifest_id == project_pin and default.target == shared


def test_standing_trigger_rejects_global_target_without_concrete_repo(tmp_path: Path) -> None:
    sf = tmp_path / "Stormfile"
    sf.write_text(
        GLOBAL_STORMFILE.replace(
            'storm.apply([storm.flowset(name = "global-storms", flows = [g_rebase, g_review, g_tasks, g_prime])])',
            """\
REPO = storm.repo(name = "x", forge = "https://git.example.com", repo = "acme/x", clone = "ssh://git.example.com/acme/x.git")
storm.apply([storm.flowset(
    name = "global-storms",
    flows = [g_rebase, g_review, g_tasks, g_prime],
    triggers = [storm.trigger(target = g_review, source = source.forgejo_pulls(REPO, REVIEWER), on = [storm.timer(duration.minutes(5))])],
)])
""",
        )
    )
    with pytest.raises(BundleError, match="standing triggers require a target with a concrete repo"):
        build_stormfile(sf)


def test_trunk_stormfile_reconciliation_and_zero_storms_valid_state(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    checkout = _init_repo(tmp_path / "widget")
    store = Store(tmp_path / "web.sqlite3")
    try:
        project = store.add_project(path=str(checkout), stormfile_path="ops/Stormfile")
        assert project["stormfile_path"] == "ops/Stormfile"
        assert project["has_stormfile"] is False

        # 1. No Stormfile on trunk -> absent, 0 bundles, completely valid!
        first = reconcile_project_stormfile(project, instance, environ=SECRETS, read_1password=lambda _: True)
        assert first["status"] == "absent"
        assert available_templates(instance, repository=("https://git.example.com", "acme/widget")) == []

        # 2. Commit Stormfile using storm.current_repo() onto trunk -> reconciled & installed!
        (checkout / "ops").mkdir()
        (checkout / "ops" / "Stormfile").write_text(PROJECT_STORMFILE)
        subprocess.run(["git", "-C", str(checkout), "add", "ops/Stormfile"], check=True)
        subprocess.run(["git", "-C", str(checkout), "commit", "-qm", "add Stormfile"], check=True)

        second = reconcile_project_stormfile(project, instance, environ=SECRETS, read_1password=lambda _: True)
        assert second["status"] == "installed"
        assert second["flowsets"] == ["acme-widget"]
        templates = available_templates(instance, repository=("https://git.example.com", "acme/widget"))
        assert [(t["name"], t["scope"]) for t in templates] == [("acme-prime", "repo")]

        # 3. Second call at same trunk commit is a no-op.
        third = reconcile_project_stormfile(project, instance, environ=SECRETS, read_1password=lambda _: True)
        assert third["status"] == "unchanged"

        # 4. Removing Stormfile on trunk cleans up the project's active bundle pointer cleanly.
        subprocess.run(["git", "-C", str(checkout), "rm", "-q", "ops/Stormfile"], check=True)
        subprocess.run(["git", "-C", str(checkout), "commit", "-qm", "remove Stormfile"], check=True)
        fourth = reconcile_project_stormfile(project, instance, environ=SECRETS, read_1password=lambda _: True)
        assert fourth["status"] == "absent"
        assert available_templates(instance, repository=("https://git.example.com", "acme/widget")) == []
    finally:
        store.db.close()


def test_topic_trusted_tip_advances_without_a_stormfile_and_survives_restart(tmp_path: Path) -> None:
    remote = _init_repo(tmp_path / "upstream")
    checkout = _init_repo(tmp_path / "unrelated-local-tip")
    instance = tmp_path / "instance"
    project = {**describe(str(checkout)), "clone": str(remote)}
    path = tmp_path / "web.sqlite3"
    now = datetime(2026, 12, 16, tzinfo=UTC)

    def upstream_head():
        return subprocess.check_output(["git", "-C", str(remote), "rev-parse", "HEAD"], text=True).strip()

    def reconcile(store, seconds, **changes):
        return reconcile_project_stormfile(
            {**project, **changes}, instance, web_store=store, fetch=True, now=now + timedelta(seconds=seconds)
        )

    store = Store(path)
    try:
        add_job(store, "reader", "Reader", "test", project=project["name"], forge=project["forge"])
        first = reconcile(store, 0)
        assert first["status"] == "absent" and first["standing_targets"] == []
        assert not store.topics.digest("reader", now)
        baseline = upstream_head()
        subprocess.run(["git", "-C", str(remote), "commit", "--allow-empty", "-qm", "advance trunk"], check=True)
    finally:
        store.db.close()

    store = Store(path, migrate=False)
    try:
        advanced = reconcile(store, 1)
        assert advanced["status"] == "absent" and advanced["standing_targets"] == []
        reconcile(store, 2, clone=str(tmp_path / "offline"))  # don't regress to the host checkout
        reconcile(store, 3)
        [topic] = store.topics.digest("reader", now + timedelta(seconds=3))
        assert topic["kind"] == "trunk_advanced"
        assert baseline in topic["summary"] and upstream_head() in topic["summary"]
        assert not (instance / "mirrors").exists()
        assert available_templates(instance, repository=(project["forge"], project["name"])) == []
    finally:
        store.db.close()


def test_external_repo_at_firestorm_defs_mirror_fetch_and_standing_retirement(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "trunk", str(remote)], check=True)

    # User's host checkout (never pulled after initial commit)
    host_checkout = tmp_path / "host_checkout"
    subprocess.run(["git", "clone", "-q", str(remote), str(host_checkout)], check=True)
    subprocess.run(["git", "-C", str(host_checkout), "checkout", "-q", "-b", "trunk"], check=True)
    subprocess.run(["git", "-C", str(host_checkout), "config", "user.name", "test"], check=True)
    subprocess.run(["git", "-C", str(host_checkout), "config", "user.email", "test@example.com"], check=True)
    (host_checkout / "README.md").write_text("# external\n")
    subprocess.run(["git", "-C", str(host_checkout), "add", "README.md"], check=True)
    subprocess.run(["git", "-C", str(host_checkout), "commit", "-qm", "init"], check=True)
    subprocess.run(["git", "-C", str(host_checkout), "push", "-q", "-u", "origin", "trunk"], check=True)

    # Separate pusher simulating a PR landing on Forgejo trunk using @firestorm//defs:minions.star
    pusher = tmp_path / "pusher"
    subprocess.run(["git", "clone", "-q", str(remote), str(pusher)], check=True)
    subprocess.run(["git", "-C", str(pusher), "config", "user.name", "test"], check=True)
    subprocess.run(["git", "-C", str(pusher), "config", "user.email", "test@example.com"], check=True)
    external_sf = PROJECT_STORMFILE.replace(
        'load("//projects/firestorm/defs:minions.star"',
        'load("@firestorm//defs:minions.star"',
    )
    (pusher / "Stormfile").write_text(external_sf)
    subprocess.run(["git", "-C", str(pusher), "add", "Stormfile"], check=True)
    subprocess.run(["git", "-C", str(pusher), "commit", "-qm", "add Stormfile on remote trunk"], check=True)
    subprocess.run(["git", "-C", str(pusher), "push", "-q", "origin", "trunk"], check=True)

    project = {
        "path": str(host_checkout),
        "name": "acme/widget",
        "forge": "https://git.example.com",
        "clone": str(remote),
        "trusted_ref": "trunk",
        "stormfile_path": "Stormfile",
    }
    store = Store(tmp_path / "web.sqlite3")
    try:
        # Host checkout still has NO Stormfile, yet fetch=True reconciles from remote trunk via bare mirror!
        assert not (host_checkout / "Stormfile").exists()
        res = reconcile_project_stormfile(
            project, instance, web_store=store, fetch=True, environ=SECRETS, read_1password=lambda _: True
        )
        assert res["status"] == "installed" and res["source"] == "mirror"
        assert "acme-review" in res["standing_targets"]
        status = read_reconcile_state(instance)["acme/widget"]
        assert status["status"] == "installed" and status["error"] is None

        # Register the standing watch job, then remove Stormfile on remote trunk -> standing job retires!
        store.register_bundle_job(
            "acme-review", "Review", "forgejo:acme/widget", project="acme/widget", forge="https://git.example.com"
        )
        assert store.job("acme-review")["state"] == "running"

        subprocess.run(["git", "-C", str(pusher), "rm", "-q", "Stormfile"], check=True)
        subprocess.run(["git", "-C", str(pusher), "commit", "-qm", "retire storms"], check=True)
        subprocess.run(["git", "-C", str(pusher), "push", "-q", "origin", "trunk"], check=True)

        retired = reconcile_project_stormfile(
            project, instance, web_store=store, fetch=True, environ=SECRETS, read_1password=lambda _: True
        )
        assert retired["status"] == "absent"
        assert store.job("acme-review")["state"] == "stopped"

        # Broken Stormfile on trunk records the Starlark error cleanly in read_reconcile_state.
        (pusher / "Stormfile").write_text("this is not valid starlark (\n")
        subprocess.run(["git", "-C", str(pusher), "add", "Stormfile"], check=True)
        subprocess.run(["git", "-C", str(pusher), "commit", "-qm", "broken stormfile"], check=True)
        subprocess.run(["git", "-C", str(pusher), "push", "-q", "origin", "trunk"], check=True)
        errored = reconcile_project_stormfile(
            project, instance, web_store=store, fetch=True, environ=SECRETS, read_1password=lambda _: True
        )
        assert errored["status"] == "error" and errored["error"]
        assert read_reconcile_state(instance)["acme/widget"]["status"] == "error"
    finally:
        store.db.close()


def _write_stormfile_tree(checkout: Path) -> Path:
    tree = checkout / ".firestorm"
    (tree / "defs").mkdir(parents=True)
    (tree / "defs" / "helper.star").write_text("REPO = storm.current_repo()\n")
    review = PROJECT_STORMFILE.replace(
        'load("//projects/firestorm/defs:minions.star"', 'load("@firestorm//defs:minions.star"'
    ).replace("REPO = storm.current_repo()", 'load(".firestorm/defs/helper.star", "REPO")')
    (tree / "review.star").write_text(review)
    (tree / "mend.star").write_text(review.replace("acme-", "mend-"))
    (tree / "Stormfile").write_text(review.replace("acme-", "extra-"))
    (tree / "_ignored.star").write_text('fail("must not evaluate an underscored helper as an entrypoint")\n')
    (tree / "directory.star").mkdir()
    (tree / "directory.star" / "nested.star").write_text('fail("must not discover files recursively")\n')
    return tree


def _commit_stormfiles(checkout: Path) -> None:
    subprocess.run(["git", "-C", str(checkout), "add", "-A"], check=True)
    subprocess.run(["git", "-C", str(checkout), "commit", "-qm", "update Stormfiles"], check=True)


def test_stormfile_directory_reconciles_from_bare_mirror_and_retires_when_empty(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", "-q", "-b", "trunk", str(remote)], check=True)
    pusher = _init_repo(tmp_path / "pusher")
    host = _init_repo(tmp_path / "host")
    project = {**describe(str(host), stormfile_path=".firestorm/"), "clone": str(remote)}
    db_path = tmp_path / "web.sqlite3"
    store = Store(db_path)

    def reconcile():
        subprocess.run(["git", "-C", str(pusher), "push", "-q", str(remote), "trunk"], check=True)
        return reconcile_project_stormfile(project, instance, web_store=store, fetch=True, environ=SECRETS)

    try:
        missing = reconcile()
        assert missing["status"] == "absent" and missing["source"] == "mirror"
        tree = _write_stormfile_tree(pusher)
        assert not (host / ".firestorm").exists()
        _commit_stormfiles(pusher)

        installed = reconcile()
        assert installed["status"] == "installed" and installed["source"] == "mirror"
        assert installed["flowsets"] == ["extra-widget", "mend-widget", "acme-widget"]
        assert installed["published_flowsets"] == ["acme-widget", "extra-widget", "mend-widget"]
        assert installed["standing_targets"] == ["extra-review", "mend-review", "acme-review"]
        assert installed["targets"] == [
            f"{prefix}-{target}"
            for prefix in ("extra", "mend", "acme")
            for target in ("rebase", "review", "tasks", "prime")
        ]
        bundle_dir = instance / "bundles" / installed["manifest_id"].removeprefix("sha256:")
        manifest_bytes = (bundle_dir / "manifest.json").read_bytes()
        bundle = read(bundle_dir)
        assert ".firestorm/defs/helper.star" in bundle.manifest["modules"]
        assert all(
            target["attr"]["repo"]["repo"] == "acme/widget"
            for deployment in bundle.iter_deployments()
            for target in deployment.targets
        )
        assert reconcile()["status"] == "unchanged"
        store.register_bundle_job(
            "acme-review", "Review", "forgejo:acme/widget", project="acme/widget", forge="https://git.example.com"
        )

        # Export rules may omit one entrypoint or the entire directory. Neither is a deletion.
        active_dir = instance / "bundles" / "active"
        pointers = {path.name: path.read_bytes() for path in active_dir.glob("*.json")}
        standing_state = store.job("acme-review")["state"]
        for pattern in ("/.firestorm/review.star", "/.firestorm"):
            (pusher / ".gitattributes").write_text(f"{pattern} export-ignore\n")
            _commit_stormfiles(pusher)
            failed = reconcile()
            assert failed["status"] == "error" and failed["source"] == "mirror"
            assert "git archive omitted committed Stormfile entrypoints" in failed["error"]
            assert ".firestorm/review.star" in failed["error"]
            assert failed["manifest_id"] == installed["manifest_id"]
            assert {path.name: path.read_bytes() for path in active_dir.glob("*.json")} == pointers
            assert store.job("acme-review")["state"] == standing_state

        # Reopen using only the persisted state and verify the previous pin is still readable.
        store.db.close()
        store = Store(db_path, migrate=False)
        name = project["name"]
        snapshot = read_reconcile_state(instance)[name]
        assert snapshot["status"] == "error" and snapshot["manifest_id"] == installed["manifest_id"]
        assert snapshot["deployments"] == installed["flowsets"]
        assert snapshot["published_deployments"] == installed["published_flowsets"]
        assert snapshot["standing_targets"] == installed["standing_targets"]
        state_file = instance / "bundles" / "project_reconcile.json"
        expected = {name: {key: value for key, value in failed.items() if key != "project"}}
        assert state_file.read_text() == json.dumps(expected, indent=1, sort_keys=True) + "\n"
        assert (bundle_dir / "manifest.json").read_bytes() == manifest_bytes
        assert read(bundle_dir).manifest_id == installed["manifest_id"]
        assert store.job("acme-review")["state"] == standing_state

        # Even with the export rule still in place, real deletions retire the storms.
        for name in ("Stormfile", "mend.star", "review.star"):
            (tree / name).unlink()
        _commit_stormfiles(pusher)
        empty = reconcile()
        assert empty["status"] == "absent" and empty["error"] is None
        assert empty["targets"] == [] and empty["manifest_id"] is None
        assert list((instance / "bundles" / "active").glob("*.json")) == []
        assert store.job("acme-review")["state"] == "stopped"
    finally:
        store.db.close()


@pytest.mark.parametrize(
    ("replacement_uses_same_repo", "previous_pin_available"), [(False, True), (True, True), (False, False)]
)
def test_retirement_only_removes_the_previous_publishers_jobs_and_pointers(
    tmp_path: Path, replacement_uses_same_repo: bool, previous_pin_available: bool
) -> None:
    instance = tmp_path / "instance"
    original = _init_repo(tmp_path / "original")
    replacement = _init_repo(tmp_path / "replacement", "ssh://forgejo@git.example.com/acme/replacement.git")
    tree = _write_stormfile_tree(original)
    explicit_repo = (
        'storm.repo(name = "bound", forge = "https://git.bound.example.com", repo = "acme/bound", '
        'clone = "ssh://git.bound.example.com/acme/bound.git")'
    )
    (tree / "defs" / "helper.star").write_text(f"REPO = {explicit_repo}\n")
    # Replace the first pointer in dispatch discovery order, retaining the same job ID.
    replacement_source = PROJECT_STORMFILE
    if replacement_uses_same_repo:
        replacement_source = replacement_source.replace("storm.current_repo()", explicit_repo)
    (replacement / "Stormfile").write_text(replacement_source)
    for checkout in (original, replacement):
        _commit_stormfiles(checkout)
    project = describe(str(original), stormfile_path=".firestorm")
    other = describe(str(replacement), stormfile_path="Stormfile")
    installed = reconcile_project_stormfile(project, instance, environ=SECRETS)
    assert installed["status"] == "installed"
    assert reconcile_project_stormfile(other, instance, environ=SECRETS)["status"] == "installed"
    revised = revise_capacity(
        instance,
        group_name="mend-widget",
        target="mend-review",
        slots=2,
        note="live capacity change",
        expected_manifest_id=installed["manifest_id"],
    )
    active = instance / "bundles" / "active"
    replacement_pointer = (active / "acme-widget.json").read_bytes()

    # An older snapshot lacks an explicit publication list. It must still retire its own pointers.
    state_file = instance / "bundles" / "project_reconcile.json"
    state = json.loads(state_file.read_text())
    del state[project["name"]]["published_flowsets"]
    state_file.write_text(json.dumps(state, indent=1, sort_keys=True) + "\n")

    store = Store(instance / "web.sqlite3")
    try:
        _register_applied_jobs(store, instance)
        bound_scope = ("acme/bound", "https://git.bound.example.com")
        bound_job = store.job("mend-review")
        assert (bound_job["project"], bound_job["project_forge"]) == bound_scope
        assert bound_job["state"] == "running"
        replacement_job = store.job("acme-review")
        expected_scope = bound_scope if replacement_uses_same_repo else (other["name"], other["forge"])
        assert (replacement_job["project"], replacement_job["project_forge"]) == expected_scope
        assert replacement_job["state"] == "running"

        if not previous_pin_available:
            # The prior scope cannot be inferred from job ID or from the publisher alone.
            (instance / "bundles" / installed["manifest_id"].removeprefix("sha256:") / "manifest.json").unlink()
        retired = reconcile_project_stormfile({**project, "stormfile_path": ""}, instance, web_store=store)
        assert retired["status"] == "absent"
        assert not (active / "mend-widget.json").exists()  # live revision of the old pin
        assert not (active / "extra-widget.json").exists()  # unmodified old pin
        assert (active / "acme-widget.json").read_bytes() == replacement_pointer
        expected_state = "stopped" if previous_pin_available else "running"
        assert store.job("mend-review")["state"] == expected_state
        assert store.job("extra-review")["state"] == expected_state
        assert store.job("acme-review")["state"] == "running"
        # Retirement only removes the pointers; a live reader can still use its pinned bundle.
        assert read(instance / "bundles" / revised.manifest_id.removeprefix("sha256:")).manifest_id == revised.manifest_id
    finally:
        store.db.close()


@pytest.mark.parametrize("live_matches", [False, True])
def test_retirement_resolves_the_prior_pin_bundle_wide_but_surviving_pointers_locally(
    tmp_path: Path, live_matches: bool
) -> None:
    forge = "https://git.example.com"
    job_id = "shared-review"

    def deployment(name: str, repo: str, *, standing: bool = True, declared: bool = False) -> dict:
        target = {"name": job_id, "attr": {"repo": {"forge": f"{forge}/", "repo": repo}}}
        if declared:
            target["declared_scope"] = [forge, "acme/bound"]
        trigger = {"target": job_id, "source": {"kind": "forgejo_pulls"}}
        return {"name": name, "flows": [target], "triggers": [trigger] if standing else []}

    # The last declaration in the historical pin supplies the scope even though only
    # the first deployment has a standing trigger. Build rejects these duplicates today.
    prior = Bundle(
        {
            "layers": [],
            "secrets": [],
            "flowsets": [
                deployment("old", "acme/other"),
                deployment("old-sibling", "acme/other", standing=False, declared=True),
            ],
        }
    )
    install(prior, tmp_path, environ={}, publish_deployments=set())
    live_repo, sibling_repo = ("acme/bound", "acme/other") if live_matches else ("acme/other", "acme/bound")
    surviving = Bundle(
        {
            "layers": [],
            "secrets": [],
            "flowsets": [deployment("live", live_repo), deployment("not-published", sibling_repo)],
        }
    )
    install(surviving, tmp_path, environ={}, publish_deployments={"live"})
    store = Store(tmp_path / "state.sqlite3")
    try:
        add_job(store, job_id, "Shared review", "forgejo:acme/bound", project="acme/bound", forge=forge)
        store.set_job_state(job_id, "running")
        _retire_standing_jobs(store, tmp_path, {job_id}, previous_pin=prior.manifest_id)
        assert store.job(job_id)["state"] == ("running" if live_matches else "stopped")
    finally:
        store.db.close()


@pytest.mark.parametrize("duplicate", ["flow target", "flowset"])
def test_duplicate_names_across_stormfiles_cannot_activate_a_bundle(tmp_path: Path, duplicate: str) -> None:
    checkout = _init_repo(tmp_path / "checkout")
    tree = checkout / ".firestorm"
    tree.mkdir()
    (tree / "review.star").write_text(PROJECT_STORMFILE)
    _commit_stormfiles(checkout)
    project = describe(str(checkout), stormfile_path=".firestorm")
    instance = tmp_path / "instance"
    installed = reconcile_project_stormfile(project, instance, environ=SECRETS)
    assert installed["status"] == "installed"
    pointer = instance / "bundles" / "active" / "acme-widget.json"
    original = pointer.read_bytes()

    if duplicate == "flow target":
        extra = PROJECT_STORMFILE.replace('"acme-widget"', '"different-flowset"')
        name = "acme-rebase"
    else:
        extra = PROJECT_STORMFILE.replace("acme-", "new-").replace('"new-widget"', '"acme-widget"')
        name = "acme-widget"
    (tree / "mend.star").write_text(extra)
    _commit_stormfiles(checkout)
    error = reconcile_project_stormfile(project, instance, environ=SECRETS)
    assert error["status"] == "error"
    assert f"duplicate {duplicate} name '{name}' in mend.star and review.star" in error["error"]
    assert pointer.read_bytes() == original
    assert list(pointer.parent.glob("*.json")) == [pointer]


@pytest.mark.parametrize("source", ["Stormfile", ".firestorm/review.star", ".firestorm"])
def test_single_stormfiles_work_and_empty_path_never_discovers_them(tmp_path: Path, source: str) -> None:
    checkout = _init_repo(tmp_path / "checkout")
    (checkout / "Stormfile").write_text(PROJECT_STORMFILE)
    tree = checkout / ".firestorm"
    tree.mkdir()
    # In directory mode, Stormfile is valid even without peers; single-file mode ignores it.
    (tree / "Stormfile").write_text(PROJECT_STORMFILE.replace("acme-", "legacy-"))
    if source != ".firestorm":
        (tree / "review.star").write_text(PROJECT_STORMFILE)
    _commit_stormfiles(checkout)
    instance = tmp_path / "instance"
    project = describe(str(checkout), stormfile_path=source)
    assert project["has_stormfile"] is True
    installed = reconcile_project_stormfile(project, instance, environ=SECRETS)
    assert installed["status"] == "installed"
    assert installed["flowsets"] == ["legacy-widget" if source == ".firestorm" else "acme-widget"]

    if source == "Stormfile":
        (checkout / ".gitattributes").write_text("/Stormfile export-ignore\n")
        _commit_stormfiles(checkout)
        error = reconcile_project_stormfile(project, instance, environ=SECRETS)
        assert error["status"] == "error"
        assert "git archive omitted committed Stormfile entrypoints: Stormfile" in error["error"]
        assert error["manifest_id"] == installed["manifest_id"]
        assert (instance / "bundles" / "active" / "acme-widget.json").is_file()

    unset = describe(str(checkout), stormfile_path="")
    assert unset["has_stormfile"] is False
    empty = reconcile_project_stormfile(unset, instance, fetch=True, environ=SECRETS)
    assert empty["status"] == "absent" and empty["stormfile_path"] == ""
    assert empty["flowsets"] == [] and empty["manifest_id"] is None
    assert list((instance / "bundles" / "active").glob("*.json")) == []


def test_bundle_cli_checks_and_applies_a_stormfile_directory(tmp_path: Path, monkeypatch) -> None:
    tree = _write_stormfile_tree(_init_repo(tmp_path / "checkout"))
    for key, value in SECRETS.items():
        monkeypatch.setenv(key, value)
    instance = tmp_path / "instance"
    assert bundle_cli(["check", str(tree) + "/"]) == 0
    assert bundle_cli(["apply", str(tree), "--instance", str(instance)]) == 0
    assert sorted(path.stem for path in (instance / "bundles" / "active").glob("*.json")) == [
        "acme-widget",
        "extra-widget",
        "mend-widget",
    ]


@pytest.fixture
def fork_parent(tmp_path: Path, request):
    """Real SQLite stores, a real Git worktree, and Pi's append-only transcript format."""
    instance = tmp_path / "instance"
    checkout = _init_repo(tmp_path / "source")
    store = Store(instance / "web.sqlite3")
    dispatch = DispatchStore(instance / "dispatch.sqlite3")
    cid, activation = "conv-parent", "parent-head"
    options = commands._supervisor_options(
        job_id=cid,
        title="Parent",
        goal="Original task",
        project={"name": "acme/widget", "forge": "https://git.example.com", "clone": str(checkout)},
        interactive=True,
        apex=False,
        minions=[],
        tokens=1,
    )
    if getattr(request, "param", None) == "graph":
        # A supervisor saved as a graph revision, never imported into storm settings.
        graph_options = commands._supervisor_options(
            job_id=cid,
            title="Parent",
            goal="Original task",
            project={"name": "acme/widget", "forge": "https://git.example.com", "clone": str(checkout)},
        )
        seed_graph_job(store, cid, "Parent", "goal:acme/widget", supervisor_graph(cid, graph_options))
        assert store.storm_configuration(cid) is None
    else:
        store.register_conversation_config(
            cid, "Parent", "implementer", options=options, defaults=coordinator_actor_defaults()
        )
    parent_root = instance / "watch" / cid
    git = ReviewCheckout(parent_root, str(checkout))
    git.ensure_clone()
    initial = git._git("rev-parse", "trunk")
    head = git.checkout_session(parent_root / "head", "arrdem/parent-work", initial)
    git._git("config", "user.name", "test")
    git._git("config", "user.email", "test@example.com")
    (head / "committed.txt").write_text("Parent's later commit\n")
    git._git("add", "committed.txt", cwd=head)
    git._git("commit", "-qm", "later parent commit", cwd=head)
    current = git._git("rev-parse", "HEAD", cwd=head)
    (head / "README.md").write_text("dirty parent edits must remain untouched\n")
    (head / "untracked.txt").write_text("untracked parent edits\n")
    now = datetime.now(UTC)
    records = Records(dispatch.watches)
    records.start_head(cid, activation, activation, now, "parent-goal-digest")
    records.add_branch(cid, "arrdem/parent-work", "trunk", initial, now)
    store.register_activation(
        activation_id=activation, job_id=cid, role="supervisor", task_ref=f"goal:{cid}", tasking="Parent"
    )
    pi_id = str(uuid.uuid4())
    pi = instance / "activations" / activation / "pi-session"
    pi.mkdir(parents=True)
    transcript = pi / f"date_{pi_id}.jsonl"
    header = {"type": "session", "version": 3, "id": pi_id, "cwd": str(head)}
    entries = [
        {"type": "model_change", "id": "e0", "parentId": None, "provider": "test", "modelId": "model"},
        *[
            {
                "type": "message",
                "id": f"e{i}",
                "parentId": f"e{i - 1}",
                "message": {
                    "role": "user" if i % 2 else "assistant",
                    "timestamp": i,
                    "content": [{"type": "text", "text": f"message {i}"}],
                },
            }
            for i in range(1, 5)
        ],
    ]
    transcript.write_text("\n".join(json.dumps(item) for item in [header, *entries]) + "\n")
    store.append(activation, cid, "runner_ready", {"pi": {"sessionId": pi_id, "sessionFile": str(transcript)}})
    seqs = {}
    for entry in entries:
        seqs[entry["id"]] = store.append(activation, cid, "entry_appended", {"entry": entry})["seq"]
        if "message" in entry:
            seqs[f"message-{entry['id']}"] = store.append(
                activation, cid, "message_end", {"message": entry["message"]}
            )["seq"]
    ledger = instance / "ledgers" / cid
    ledger.mkdir(parents=True)
    (ledger / "plan.jsonl").write_text('{"op":"queue","item":"a"}\n')
    (ledger / "plan.rows.json").write_text('{"rows":["acceptance"]}\n')
    (ledger / "debt").mkdir()
    (ledger / "debt" / "receipt.txt").write_text("ledger receipt")
    try:
        yield SimpleNamespace(
            instance=instance,
            store=store,
            dispatch=dispatch,
            records=records,
            cid=cid,
            activation=activation,
            options=options,
            git=git,
            head=head,
            initial=initial,
            current=current,
            transcript=transcript,
            ledger=ledger,
            entries=entries,
            seqs=seqs,
            pi_id=pi_id,
        )
    finally:
        dispatch.db.close()
        store.db.close()


def _fork_files(parent, made):
    bootstrap = parent.records.heads(made["job_id"])[-1]
    files = list((parent.instance / "activations" / bootstrap.session_root / "pi-session").glob("*.jsonl"))
    assert len(files) == 1
    return files[0], [json.loads(line) for line in files[0].read_text().splitlines()]


def _fork_http(parent, *, at_seq=None, collection="conversations"):
    from starlette.requests import Request

    from firestorm.watch.web import watch_routes

    runtime = SimpleNamespace(store=parent.store, driver_path=parent.instance / "dispatch.sqlite3")
    parameter = "conversation_id" if collection == "conversations" else "job_id"
    route = next(route for route in watch_routes(lambda: runtime, None, None)
                 if route.path == f"/api/{collection}/{{{parameter}}}/fork")

    async def receive():
        return {"type": "http.request", "body": json.dumps({"at_seq": at_seq}).encode()}

    request = Request({
        "type": "http", "method": "POST", "headers": [], "path_params": {parameter: parent.cid},
    }, receive)
    response = asyncio.run(route.endpoint(request))
    return response.status_code, json.loads(response.body)


def _parent_state(parent):
    return (
        parent.git._git("status", "--porcelain", cwd=parent.head),
        parent.git._git("show-ref"),
        parent.transcript.read_bytes(),
        [
            (path.relative_to(parent.ledger), path.read_bytes())
            for path in sorted(parent.ledger.rglob("*"))
            if path.is_file()
        ],
        parent.store.job(parent.cid),
        parent.store.console_session(parent.activation),
        [asdict(row) for row in parent.records.heads(parent.cid)],
    )


def test_fork_live_head_copies_independent_context_ledgers_and_provenance(fork_parent) -> None:
    p = fork_parent
    # Pi has written ahead of ingestion, including an incomplete final line. Neither may leak.
    with p.transcript.open("a") as stream:
        stream.write(
            json.dumps(
                {
                    "type": "message",
                    "id": "unobserved",
                    "parentId": "e4",
                    "message": {"role": "user", "content": "not yet persisted"},
                }
            )
            + "\n{partial"
        )
    before = _parent_state(p)
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    assert made["conversation_id"] == made["job_id"] != p.cid
    assert made["branch_source"] == "parent_head" and made["commit_sha"] == p.current
    assert made["forked_from_seq"] == p.seqs["message-e4"]
    namespace = p.options["repair"]["branch_prefix"].rpartition("/")[0] + "/"
    assert made["branch"].startswith(namespace + "fork-")
    assert made["branch"].startswith(commands.job_settings(p.store, made["job_id"]).policy.branch_prefix)
    copied_file, transcript = _fork_files(p, made)
    assert transcript[0]["id"] != p.pi_id
    assert transcript[0]["cwd"] == str(p.instance / "watch" / made["job_id"] / "head")
    assert transcript[1:] == p.entries
    assert copied_file.stat().st_ino != p.transcript.stat().st_ino
    fork_head = p.instance / "watch" / made["job_id"] / "head"
    assert commands._fork_git(fork_head, "rev-parse", "HEAD") == p.current
    assert commands._fork_git(fork_head, "symbolic-ref", "--short", "HEAD") == made["branch"]
    assert commands._fork_git(fork_head, "status", "--porcelain") == ""
    assert not (fork_head.parent / "repo.git" / "objects" / "info" / "alternates").exists()
    fork_ledger = p.instance / "ledgers" / made["job_id"]
    assert (fork_ledger / "plan.jsonl").read_bytes() == (p.ledger / "plan.jsonl").read_bytes()
    assert (fork_ledger / "debt" / "receipt.txt").read_text() == "ledger receipt"
    (fork_ledger / "plan.jsonl").write_text("fork only")
    assert (p.ledger / "plan.jsonl").read_text() != "fork only"
    assert _parent_state(p) == before
    assert p.store.conversation(made["job_id"])["parent_job_id"] == p.cid
    assert p.store.job(made["job_id"])["forked_from_seq"] == made["forked_from_seq"]
    assert p.store.storm_configuration(made["job_id"]) is None
    assert p.store.graph_bundle(made["job_id"]) is None
    assert [row["status"] for row in p.store.console_sessions(made["job_id"])] == ["archived"]
    assert p.records.heads(made["job_id"])[-1].state == "lost"
    # Reopening the DB preserves provenance and the nested-fork restriction.
    reopened = Store(p.instance / "web.sqlite3", migrate=False)
    try:
        assert reopened.fork_metadata(made["job_id"]) == p.store.fork_metadata(made["job_id"])
        with pytest.raises(ValueError, match="nested forks"):
            commands.fork_conversation(reopened, made["job_id"], instance_root=p.instance)
        assert _fork_files(p, made)[1][1:] == p.entries
    finally:
        reopened.db.close()


@pytest.mark.parametrize("entrypoint", ["conversation", "storm", "http"])
def test_nested_fork_is_rejected_before_host_git_or_staging(fork_parent, monkeypatch, entrypoint):
    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    if entrypoint == "storm":
        # Cover a fork promoted by an older version, too.
        with monkeypatch.context() as legacy:
            legacy.setattr(p.store, "fork_metadata", lambda _: {})
            p.store.promote_conversation(made["job_id"])
    before = _parent_state(p)
    roots = [p.instance / name for name in ("watch", "ledgers", "activations")]
    artifacts = [set(root.iterdir()) for root in roots]
    changes = p.store.db.total_changes
    # The source fork's config and environment cannot be trusted by host Git.
    config = p.instance / "watch" / made["job_id"] / "repo.git" / "config"
    with config.open("a") as stream:
        stream.write('\n[remote "untrusted"]\n\tpromisor = true\n\turl = https://invalid.test/repo.git\n')
    monkeypatch.setenv("GIT_SSH_COMMAND", "untrusted-helper")
    def forbidden(*a, **kw):
        pytest.fail("nested fork executed host Git")
    monkeypatch.setattr(commands.subprocess, "run", forbidden)
    if entrypoint == "http":
        status, result = _fork_http(SimpleNamespace(store=p.store, instance=p.instance, cid=made["job_id"]))
        assert status == 409 and "nested forks" in result["error"]
    else:
        fork = commands.fork_conversation if entrypoint == "conversation" else commands.fork_storm
        with pytest.raises(ValueError, match="nested forks"):
            fork(p.store, made["job_id"], instance_root=p.instance)
    assert p.store.db.total_changes == changes
    assert [set(root.iterdir()) for root in roots] == artifacts
    monkeypatch.undo()
    assert _parent_state(p) == before


def test_fork_brings_the_files_its_history_names_by_path(fork_parent) -> None:
    """A large attachment is kept beside the transcript and named in it by path: the fork gets its own copy of each one
    its history names, and none from after the point it forks at."""
    p = fork_parent
    kept = (p.instance / "activations" / p.activation / "files").resolve()
    (kept / "attachments").mkdir(parents=True)
    named = {}
    for entry, name in (("1", "0123abcd-early.log"), ("3", "4567cdef-later.log")):
        (kept / "attachments" / name).write_text(f"the whole {name}\n")
        named[entry] = f'<attached_file name="{name}" path="{kept}/attachments/{name}" bytes="20">'
        text = p.transcript.read_text().replace(f'message {entry}"', named[entry].replace('"', '\\"') + '"')
        p.transcript.write_text(text)

    made = commands.fork_conversation(p.store, p.cid, at_seq=p.seqs["message-e2"], instance_root=p.instance)
    copied_file, transcript = _fork_files(p, made)
    fork_kept = (copied_file.parent.parent / "files").resolve()
    assert (fork_kept / "attachments" / "0123abcd-early.log").read_text() == "the whole 0123abcd-early.log\n"
    assert not (fork_kept / "attachments" / "4567cdef-later.log").exists(), "attached after the fork point"
    [text] = [entry["message"]["content"][0]["text"] for entry in transcript[1:] if entry["id"] == "e1"]
    assert text == named["1"].replace(str(kept), str(fork_kept)), "its history names the fork's copy"
    assert {entry["id"] for entry in transcript[1:]} == {"e0", "e1", "e2"}
    assert (kept / "attachments" / "4567cdef-later.log").is_file(), "the parent keeps its own"


@pytest.mark.parametrize("marker", ["e2", "message-e2"])
def test_fork_inclusive_seq_is_event_mapping_not_line_number(fork_parent, marker) -> None:
    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, at_seq=p.seqs[marker], instance_root=p.instance)
    assert made["forked_from_seq"] == p.seqs[marker]
    assert _fork_files(p, made)[1][1:] == p.entries[:3]
    # Ordinary legacy histories have no Git checkpoint: explicit, inspectable HEAD fallback.
    assert made["branch_source"] == "parent_head" and made["commit_sha"] == p.current


def test_fork_ordinary_message_events_without_entry_notifications(fork_parent) -> None:
    p = fork_parent
    # Stock Pi journals may forward message_end without entry_appended notifications.
    p.store.q.delete_fork_events(job_id=p.cid)
    p.store.db.commit()
    p.store.append(p.activation, p.cid, "runner_ready", {"pi": {"sessionId": p.pi_id}})
    cutoff = p.store.append(p.activation, p.cid, "message_end", {"message": p.entries[2]["message"]})["seq"]
    made = commands.fork_conversation(p.store, p.cid, at_seq=cutoff, instance_root=p.instance)
    assert _fork_files(p, made)[1][1:] == p.entries[:3]
    assert made["branch_source"] == "parent_head"


@pytest.mark.parametrize("ambiguous", [False, True])
def test_fork_http_at_redacted_image_prompt_keeps_complete_pi_entry_without_journaling_image_bytes(fork_parent, ambiguous):
    p = fork_parent
    image = {
        "type": "message", "id": "image", "parentId": "e4",
        "message": {"role": "user", "timestamp": 5, "content": [
            {"type": "text", "text": "inspect this"},
            {"type": "image", "mimeType": "image/png", "data": "aW1hZ2UtYnl0ZXM="},
        ]},
    }
    with p.transcript.open("a") as stream:
        stream.write(json.dumps(image) + "\n")
        if ambiguous:
            duplicate = json.loads(json.dumps(image))
            duplicate.update(id="duplicate-image", parentId="image")
            duplicate["message"]["content"][1]["data"] = "b3RoZXItaW1hZ2U="
            stream.write(json.dumps(duplicate) + "\n")
    # This is exactly the runner's intentional user-image journal projection.
    redacted = json.loads(json.dumps(image["message"]))
    redacted["content"][1].pop("data")
    cutoff = p.store.append(p.activation, p.cid, "message_end", {"message": redacted})["seq"]
    before = _parent_state(p)
    code, made = _fork_http(p, at_seq=cutoff)
    if ambiguous:
        assert code == 409
        assert _parent_state(p) == before
        return
    assert code == 201, made
    assert _fork_files(p, made)[1][1:] == [*p.entries, image]
    bootstrap = p.records.heads(made["job_id"])[-1].activation_id
    assert not p.store.events(bootstrap)
    assert "aW1hZ2UtYnl0ZXM=" not in json.dumps(p.store.fork_snapshot(p.cid, cutoff)["events"])
    with pytest.raises(ValueError, match="nested forks"):
        commands.fork_conversation(p.store, made["job_id"], instance_root=p.instance)
    assert _fork_files(p, made)[1][-1] == image
    assert _parent_state(p) == before


def test_fork_http_before_and_after_compaction_preserves_the_exact_boundary(fork_parent):
    p = fork_parent
    compaction = {
        "type": "compaction", "id": "compacted", "parentId": "e4",
        "summary": "Settled work and remaining task", "firstKeptEntryId": "e3", "tokensBefore": 100000,
    }
    with p.transcript.open("a") as stream:
        stream.write(json.dumps(compaction) + "\n")
    # Stock Pi can emit this without an entry_appended notification.
    cutoff = p.store.append(p.activation, p.cid, "compaction_end", {
        "aborted": False, "reason": "overflow", "willRetry": True,
        "result": {key: value for key, value in compaction.items() if key not in {"type", "id", "parentId"}},
    })["seq"]
    before = _parent_state(p)
    code, earlier = _fork_http(p, at_seq=p.seqs["message-e4"])
    assert code == 201, earlier
    assert _fork_files(p, earlier)[1][1:] == p.entries
    for at_seq in (cutoff, None):
        code, later = _fork_http(p, at_seq=at_seq)
        assert code == 201, later
        assert later["forked_from_seq"] == cutoff
        assert _fork_files(p, later)[1][1:] == [*p.entries, compaction]
        with pytest.raises(ValueError, match="nested forks"):
            commands.fork_conversation(p.store, later["job_id"], instance_root=p.instance)
        assert _fork_files(p, later)[1][-1] == compaction
    assert _parent_state(p) == before


@pytest.mark.parametrize("mapping", ["absent-result", "missing-entry", "ambiguous-entry"])
def test_fork_http_rejects_unmappable_compaction_instead_of_restoring_old_context(fork_parent, mapping):
    p = fork_parent
    result = {"summary": "compacted", "firstKeptEntryId": "e3", "tokensBefore": 100000}
    if mapping == "ambiguous-entry":
        with p.transcript.open("a") as stream:
            for number in range(2):
                stream.write(json.dumps({
                    "type": "compaction", "id": f"c{number}", "parentId": "e4" if number == 0 else "c0", **result,
                }) + "\n")
    p.store.append(p.activation, p.cid, "compaction_end", {
        "aborted": False, "result": None if mapping == "absent-result" else result,
    })
    before = _parent_state(p)
    assert _fork_http(p)[0] == 409
    assert _parent_state(p) == before
    assert [row["id"] for row in p.store.conversations()] == [p.cid]


def test_fork_live_non_apex_session_cannot_read_parent_or_revise_other_flowsets(fork_parent, monkeypatch):
    from starlette.requests import Request

    from firestorm.bundles import editing
    from firestorm.watch.web import watch_routes

    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    activation = "fork-live-head"
    p.store.register_activation(
        activation_id=activation, job_id=made["job_id"], role="implementer",
        task_ref=f"goal:{made['job_id']}", tasking="live fork",
    )
    session = p.store.console_session(activation)
    assert not commands.job_settings(p.store, made["job_id"]).apex
    from firestorm.bundles.prompt_fragments import fragment
    prompt = fragment("prime_conversation", None, kind="implementer", repo="acme/widget",
                      checkout="/fork/head", branch=made["branch"], goal="fork", local_only=True)
    assert "non-Apex, local-only fork" in prompt and "do not publish" in prompt
    runtime = SimpleNamespace(store=p.store, driver_path=p.instance / "dispatch.sqlite3")

    def authenticate(request, activation_id, grant):
        assert activation_id == activation and session_allows(session["session_class"], session["status"], grant)
        return session, None

    routes = {route.path: route for route in watch_routes(lambda: runtime, authenticate, None)}

    def call(path, **body):
        async def receive():
            return {"type": "http.request", "body": json.dumps({"activation_id": activation, **body}).encode()}
        request = Request({"type": "http", "method": "POST", "headers": []}, receive)
        response = asyncio.run(routes[path].endpoint(request))
        return response.status_code, json.loads(response.body)

    assert call("/api/agent/look", what="self")[1]["result"]["job_id"] == made["job_id"]
    for what, arguments in (
        ("sessions", {"job_id": p.cid}), ("session", {"session_id": p.activation}),
        ("transcript", {"session_id": p.activation}), ("storm", {"job_id": p.cid}),
        ("overview", {}), ("watch", {"watch_id": p.cid}),
    ):
        assert call("/api/agent/look", what=what, arguments=arguments)[0] == 403
    monkeypatch.setattr(editing, "applied", lambda _: [{"flowset": "parent-flowset", "manifest_id": "parent"}])

    def forbidden(*args, **kwargs):
        pytest.fail("fork reached an instance-wide mutation")

    monkeypatch.setattr(editing, "revise_actor", forbidden)
    monkeypatch.setattr(editing, "revise_capacity", forbidden)
    for action in ("revise_actor", "revise_capacity"):
        assert call("/api/agent/bundles", action=action, flowset="parent-flowset", target=p.cid, slots=5)[0] == 403
    for action, payload in (("edit_pull", {"pr": 1, "title": "overwrite parent"}),
                            ("create_branch", {"branch": "arrdem/parent-work"})):
        with pytest.raises(ValueError, match="unavailable (in this conversation|to a local-only fork)"):
            commands.submit(p.store, dispatch_path=p.instance / "dispatch.sqlite3", command_id=action,
                            activation_id=activation, action=action, payload=payload)
    assert not p.store.wq.pending_job_commands(job_id=made["job_id"]).fetchall()


def test_fork_queued_inputs_and_usage_are_not_replayed(fork_parent) -> None:
    p = fork_parent
    p.store.queue_director_message(p.cid, p.activation, "queued-parent-input", "Do not dispatch this in the fork")
    message = {**p.entries[4]["message"], "usage": {"input": 100, "output": 200, "cost": {"total": 3.0}}}
    p.entries[4]["message"] = message
    rows = [json.loads(line) for line in p.transcript.read_text().splitlines()]
    rows[-1]["message"] = message
    p.transcript.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    p.store.append(p.activation, p.cid, "message_end", {"message": message})
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    bootstrap = p.records.heads(made["job_id"])[-1].activation_id
    assert not p.store.pending_session_messages(bootstrap)
    assert len(p.store.pending_session_messages(p.activation)) == 1
    # A migration/reopen must not bill the copied assistant event as a new model call.
    reopened = Store(p.instance / "web.sqlite3")
    try:
        assert not reopened.uq.model_calls_since(job_id=made["job_id"], since="2000-01-01").fetchall()
        with pytest.raises(ValueError, match="nested forks"):
            commands.fork_conversation(reopened, made["job_id"], instance_root=p.instance)
        assert _fork_files(p, made)[1][-1]["message"] == message
    finally:
        reopened.db.close()


@pytest.mark.parametrize("entrypoint", ["store", "command", "http"])
def test_local_only_fork_cannot_be_promoted(fork_parent, monkeypatch, entrypoint) -> None:
    from starlette.requests import Request

    from firestorm.watch.web import watch_routes

    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    cid = made["job_id"]
    before = (p.store.conversation(cid), p.store.conversation_configuration(cid), p.store.job(cid))
    changes = p.store.db.total_changes
    monkeypatch.setattr(commands, "resolve", lambda *a, **kw: pytest.fail("fork promotion reached template binding"))
    if entrypoint == "http":
        runtime = SimpleNamespace(store=p.store, driver_path=p.instance / "dispatch.sqlite3")
        routes = {route.path: route for route in watch_routes(lambda: runtime, None, None)}
        async def receive():
            return {"type": "http.request", "body": b'{"template":"parent-only-template"}'}
        request = Request({"type": "http", "method": "POST", "headers": [],
                           "path_params": {"conversation_id": cid}}, receive)
        response = asyncio.run(routes["/api/conversations/{conversation_id}/promote"].endpoint(request))
        assert response.status_code == 409
        assert "local-only fork" in json.loads(response.body)["error"]
    else:
        with pytest.raises(ValueError, match="local-only fork"):
            if entrypoint == "store":
                p.store.promote_conversation(cid, template="parent-only-template")
            else:
                commands.promote_conversation(p.store, cid, template="parent-only-template", instance_root=p.instance)
    assert p.store.db.total_changes == changes
    assert (p.store.conversation(cid), p.store.conversation_configuration(cid), p.store.job(cid)) == before
    assert p.store.storm_configuration(cid) is None
    assert commands.job_settings(p.store, cid).interactive


def test_previously_promoted_local_only_fork_cannot_enter_an_autonomous_sweep(fork_parent, monkeypatch):
    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    cid = made["job_id"]
    provenance = p.store.fork_metadata(cid)
    # Reconstruct the persisted state allowed by the old promotion implementation.
    with monkeypatch.context() as legacy:
        legacy.setattr(p.store, "fork_metadata", lambda _: {})
        p.store.promote_conversation(cid)
    config = commands.job_settings(p.store, cid)
    assert not config.interactive
    runtime = object.__new__(Supervising)
    runtime.service = SimpleNamespace(config=config, conversation=None, web_store=p.store)
    def forbidden(*a, **kw):
        pytest.fail("local-only fork reached autonomous tasks or host Git")
    runtime.tasks = SimpleNamespace(sweep=forbidden)
    runtime.checkout = SimpleNamespace(fetch_ref=forbidden)
    with pytest.raises(ValueError, match="local-only fork cannot run autonomous work"):
        asyncio.run(runtime.sweep(datetime.now(UTC), {}))
    commands.demote_storm(p.store, cid, instance_root=p.instance)
    restored = commands.job_settings(p.store, cid)
    assert restored.interactive and not restored.apex and not restored.agent_token
    assert p.store.fork_metadata(cid) == provenance


def test_fork_origin_does_not_inherit_embedded_writer_credentials(fork_parent):
    p = fork_parent
    p.store.promote_conversation(p.cid)
    cfg = p.store.storm_configuration(p.cid)
    p.store.revise_storm_configuration(
        p.cid, expected_revision=cfg["revision"], note="parent authenticated origin",
        options={**cfg["options"],
                 "clone": "https://author:parent-writer@git.example.com/acme/widget.git?token=parent-writer#parent-writer",
                 "forge": "https://author:parent-writer@git.example.com?token=parent-writer#parent-writer"},
    )
    made = commands.fork_storm(p.store, p.cid, instance_root=p.instance)
    fork = p.instance / "watch" / made["job_id"] / "repo.git"
    config = commands.job_settings(p.store, made["job_id"])
    assert config.clone_url == "https://git.example.com/acme/widget.git"
    assert config.forgejo_url == "https://git.example.com"
    assert "parent-writer" not in json.dumps(p.store.conversation_configuration(made["job_id"]))
    assert commands._fork_git(fork, "remote", "get-url", "origin") == config.clone_url
    assert "parent-writer" not in commands._fork_git(fork, "config", "--local", "--list")
    assert commands._fork_git(fork, "config", "user.name") == config.author_name
    assert commands._fork_git(fork, "config", "user.email") == config.author_email


@pytest.mark.parametrize("fork_parent", ["conversation", "storm", "graph"], indirect=True)
@pytest.mark.parametrize("cleanup", [False, True])
@pytest.mark.parametrize("checkpoint", [False, True])
def test_fork_saved_owner_through_endpoint(fork_parent, request, cleanup, checkpoint) -> None:
    from starlette.requests import Request

    from firestorm.watch.web import watch_routes

    p = fork_parent
    kind = request.node.callspec.params["fork_parent"]
    if kind == "storm":
        p.store.promote_conversation(p.cid, template="parent-template")
    cut = p.store.append(p.activation, p.cid, "git_checkpoint", {"commit": p.initial})["seq"] if checkpoint else None
    if cleanup:
        if kind == "conversation":
            p.store.close_conversation(p.cid)
        else:
            with p.store.db:
                p.store.q.set_job_state(job_id=p.cid, state="done")
        runtime = object.__new__(Supervising)
        runtime.service = SimpleNamespace(
            config=commands.job_settings(p.store, p.cid), web_store=p.store, conversation=p.store.conversation(p.cid),
        )
        runtime.root, runtime.storm_root = p.head.parent, p.head.parent
        runtime.checkout, runtime.records = p.git, p.records
        runtime.searches = runtime.refreshes = SimpleNamespace(case=lambda _: None)
        runtime.finish(p.activation, "stopped", now=datetime.now(UTC))
        runtime.free(p.activation)
        # Chat release now retains its cwd. Explicit worktree-only cleanup still
        # must preserve the committed snapshot in the retained mirror.
        if p.head.exists():
            p.git.remove_worktree(p.head)
        assert not p.head.exists()
    snapshot, transcript = p.store.fork_snapshot(p.cid, None), p.transcript.read_bytes()
    configuration = p.store.storm_configuration(p.cid), p.store.current_graph_bundle(p.cid)
    refs = p.git._git("show-ref")
    parameter, collection = ("conversation_id", "conversations") if kind == "conversation" else ("job_id", "jobs")
    routes = watch_routes(lambda: SimpleNamespace(store=p.store, driver_path=p.instance / "dispatch.sqlite3"), None, None)
    route = next(r for r in routes if r.path == f"/api/{collection}/{{{parameter}}}/fork")

    async def receive():
        return {"type": "http.request", "body": json.dumps({"at_seq": cut}).encode()}

    response = asyncio.run(route.endpoint(Request({
        "type": "http", "method": "POST", "headers": [], "path_params": {parameter: p.cid},
    }, receive)))
    assert response.status_code == 201, response.body
    made = json.loads(response.body)
    assert made["commit_sha"] == (p.initial if checkpoint else p.current)
    assert made["branch_source"] == ("checkpoint" if checkpoint else "parent_head")
    assert _fork_files(p, made)[1][1:] == p.entries
    assert p.store.fork_snapshot(p.cid, None) == snapshot and p.transcript.read_bytes() == transcript
    assert (p.store.storm_configuration(p.cid), p.store.current_graph_bundle(p.cid)) == configuration
    assert p.git._git("show-ref") == refs and p.head.exists() is not cleanup
    assert len(p.records.heads(p.cid)) == 1
    cfg = commands.job_settings(p.store, made["job_id"])
    assert cfg.interactive and not cfg.apex and not cfg.agent_token and not cfg.minions
    assert p.store.graph_bundle(made["job_id"]) is None


@pytest.mark.parametrize("cleanup", [False, True])
@pytest.mark.parametrize("point", ["latest", "checkpoint", "chat-history", "resumed-head", "inherited-checkpoint"])
@pytest.mark.parametrize("record_start", [False, True], ids=["legacy-header", "recorded-start"])
def test_fork_promoted_storm_uses_the_selected_heads_git_store(fork_parent, cleanup, point, record_start):
    p = fork_parent
    p.store.promote_conversation(p.cid)
    now = datetime.now(UTC)
    p.records.finish_head(p.activation, "rotated", "Promotion starts a fresh storm head", now)
    p.store.set_session_status(p.activation, "archived")
    storm_root = p.head.parent / "storm"
    storm = ReviewCheckout(storm_root, p.options["clone"])
    storm_head = storm.checkout_at(storm_root / "head", storm.fetch_ref("trunk"))

    def commit(text):
        (storm_head / "storm-only.txt").write_text(text)
        storm._git("add", "storm-only.txt", cwd=storm_head)
        storm._git("-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-qm", text, cwd=storm_head)
        return storm._git("rev-parse", "HEAD", cwd=storm_head)

    checkpoint = commit("storm checkpoint")
    activation, pi_id = "promoted-storm-head", str(uuid.uuid4())
    p.records.start_head(p.cid, activation, activation, now, "storm-goal")
    p.store.register_activation(
        activation_id=activation, job_id=p.cid, role="supervisor", task_ref=f"goal:{p.cid}", tasking="Storm",
    )
    entries = [
        {"type": "message", "id": "storm-user", "parentId": None,
         "message": {"role": "user", "timestamp": 100, "content": [{"type": "text", "text": "storm task"}]}},
        {"type": "message", "id": "storm-answer", "parentId": "storm-user",
         "message": {"role": "assistant", "timestamp": 101, "content": [{"type": "text", "text": "storm result"}]}},
    ]
    transcript = p.instance / "activations" / activation / "pi-session" / f"date_{pi_id}.jsonl"
    transcript.parent.mkdir(parents=True)
    header = {"type": "session", "version": 3, "id": pi_id, "cwd": str(storm_head)}
    transcript.write_text("\n".join(json.dumps(item) for item in [header, *entries]) + "\n")
    if record_start:
        p.store.append(activation, p.cid, "runner_started", {"cwd": str(storm_head)})
    p.store.append(activation, p.cid, "runner_ready", {"pi": {"sessionId": pi_id, "sessionFile": str(transcript)}})
    p.store.append(activation, p.cid, "entry_appended", {"entry": entries[0]})
    seq = p.store.append(activation, p.cid, "git_checkpoint", {"commit": checkpoint})["seq"]
    current = commit("later storm commit")
    p.store.append(activation, p.cid, "entry_appended", {"entry": entries[1]})
    resumed_seq = None
    if point in {"resumed-head", "inherited-checkpoint"}:
        # Demotion resumes the storm transcript in the old chat checkout. Its Pi
        # header still names storm/head; the new activation's runner event wins.
        p.store.demote_storm(p.cid)
        resumed = "resumed-chat-head"
        p.records.start_head(p.cid, resumed, activation, now, "chat-goal")
        p.store.register_activation(
            activation_id=resumed, job_id=p.cid, role="implementer", task_ref=f"goal:{p.cid}", tasking="Chat",
        )
        p.store.append(resumed, p.cid, "runner_started", {"cwd": str(p.head)})
        entry = {"type": "message", "id": "resumed-user", "parentId": "storm-answer",
                 "message": {"role": "user", "timestamp": 102, "content": [{"type": "text", "text": "take over"}]}}
        with transcript.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        entries.append(entry)
        resumed_seq = p.store.append(resumed, p.cid, "entry_appended", {"entry": entry})["seq"]
    assert len({p.current, checkpoint, current}) == 3
    # Neither storm commit is available from the original chat's retained mirror.
    for sha in (checkpoint, current):
        with pytest.raises(ValueError):
            commands._fork_git(p.head.parent / "repo.git", "cat-file", "-e", f"{sha}^{{commit}}")
    if cleanup:
        storm.remove_worktree(storm_head)
        assert not storm_head.exists() and p.head.is_dir()
    before = _parent_state(p), storm._git("show-ref"), transcript.read_bytes(), p.store.events(activation)
    cut = {"checkpoint": seq, "chat-history": p.seqs["e2"], "inherited-checkpoint": resumed_seq}.get(point)
    collection = "conversations" if resumed_seq is not None else "jobs"
    status, made = _fork_http(p, at_seq=cut, collection=collection)
    assert status == 201, made
    expected = {
        "latest": current, "checkpoint": checkpoint, "chat-history": p.current,
        "resumed-head": p.current, "inherited-checkpoint": checkpoint,
    }[point]
    assert made["commit_sha"] == expected
    assert made["branch_source"] == ("checkpoint" if point in {"checkpoint", "inherited-checkpoint"} else "parent_head")
    expected_entries = entries[:1] if point == "checkpoint" else p.entries[:3] if point == "chat-history" else entries
    assert _fork_files(p, made)[1][1:] == expected_entries
    fork_head = p.instance / "watch" / made["job_id"] / "head"
    assert commands._fork_git(fork_head, "rev-parse", "HEAD") == expected
    assert (_parent_state(p), storm._git("show-ref"), transcript.read_bytes(), p.store.events(activation)) == before


@pytest.mark.parametrize("case", [
    "resumed-chat", "resumed-storm", "missing-start", "unrelated-start",
    "unknown-cwd", "missing-store", "symlink-store",
])
def test_fork_source_git_requires_matching_activation_provenance(tmp_path, case):
    owner = tmp_path / "watch" / "owner"
    for root in (owner, owner / "storm"):
        (root / "repo.git").mkdir(parents=True)
    cwd = owner / "head" if case == "resumed-chat" else owner / "storm" / "head"
    header_cwd = owner / "storm" / "head" if case == "resumed-chat" else owner / "head"
    starts = [{"session_id": "resumed", "kind": "runner_started", "body": {"cwd": str(cwd)}}]
    if case == "missing-start":
        starts = []
    elif case == "unrelated-start":
        starts[0]["session_id"] = "another-head"
    elif case == "unknown-cwd":
        starts[0]["body"]["cwd"] = str(tmp_path / "unrelated-project" / "head")
    elif case in {"missing-store", "symlink-store"}:
        (owner / "storm" / "repo.git").rmdir()
        if case == "symlink-store":
            (owner / "storm" / "repo.git").symlink_to(owner / "repo.git", target_is_directory=True)

    def resolve():
        return commands._fork_source_git(
            tmp_path, "owner", session_id="resumed", session_root="original",
            events=starts, transcript_cwd=str(header_cwd),
        )

    if case in {"resumed-chat", "resumed-storm"}:
        assert resolve() == (cwd, cwd.parent / "repo.git")
    else:
        # Never use the other clone or a stale Pi header to rescue missing,
        # mismatched, or unsafe source provenance.
        with pytest.raises(ValueError):
            resolve()


@pytest.mark.parametrize("registry", ["state.sqlite3", "custom/console.sqlite3"], ids=["standard-state", "explicit-override"])
def test_project_stormfile_replay_cli_and_http_are_read_only(tmp_path, monkeypatch, capsys, registry):
    from starlette.requests import Request

    from firestorm.statechart import StateChart
    from firestorm.watch.web import watch_routes

    checkout = _init_repo(tmp_path / "source")
    candidate = checkout / "Stormfile"
    candidate.write_text(PROJECT_STORMFILE)
    instance = tmp_path / "instance"
    web, dispatch = Store(instance / registry), DispatchStore(instance / "dispatch.sqlite3")
    registry_args = [] if registry == "state.sqlite3" else ["--web-state", str(web.path)]
    try:
        project = web.add_project(path=str(checkout))
        chart = StateChart.from_defs("review_turn.star")
        result = chart.decide({"number": 1, "draft": True}, {})
        dispatch.watches.record_decision("acme-review", "pr:1", "sha", chart.trace(result), datetime.now(UTC),
                                        target_scope=(project["forge"], project["name"]))
        before = web.db.total_changes, dispatch.db.total_changes, candidate.read_bytes()
        run = subprocess.run
        def local_reads_only(args, *a, **kw):
            assert not {"fetch", "push", "clone", "checkout", "reset", "worktree"}.intersection(args)
            return run(args, *a, **kw)
        monkeypatch.setattr(subprocess, "run", local_reads_only)
        assert bundle_cli([
            "replay", str(candidate), "--instance", str(instance), "--project", project["name"], *registry_args,
        ]) == 0
        assert json.loads(capsys.readouterr().out)["counts"]["unchanged"] == 1
        routes = watch_routes(lambda: SimpleNamespace(store=web, driver_path=instance / "dispatch.sqlite3"), None, None)
        route = next(r for r in routes if r.path == "/api/bundles/replay")
        async def receive():
            return {"type": "http.request", "body": json.dumps({
                "stormfile": str(candidate), "project": project["name"],
            }).encode()}
        response = asyncio.run(route.endpoint(Request({
            "type": "http", "method": "POST", "headers": [],
        }, receive)))
        assert response.status_code == 200, response.body
        assert json.loads(response.body)["report"]["counts"]["unchanged"] == 1
        assert bundle_cli([
            "replay", str(candidate), "--instance", str(instance), "--project", "unknown/repo", *registry_args,
        ]) == 1
        assert "registered project" in capsys.readouterr().err
        assert (web.db.total_changes, dispatch.db.total_changes, candidate.read_bytes()) == before
        assert not (instance / "bundles").exists()
        assert not (instance / "web.sqlite3").exists()
        if registry_args:
            assert not (instance / "state.sqlite3").exists()
    finally:
        dispatch.db.close()
        web.db.close()


def test_fork_historical_checkpoint_is_used_when_available(fork_parent) -> None:
    p = fork_parent
    seq = p.store.append(p.activation, p.cid, "git_checkpoint", {"commit": p.initial})["seq"]
    made = commands.fork_conversation(p.store, p.cid, at_seq=seq, instance_root=p.instance)
    assert made["branch_source"] == "checkpoint" and made["commit_sha"] == p.initial
    assert commands._fork_git(p.instance / "watch" / made["job_id"] / "head", "rev-parse", "HEAD") == p.initial
    assert _fork_files(p, made)[1][1:] == p.entries


def test_fork_storm_drops_autonomous_graph_bundle_and_minion_authority(fork_parent) -> None:
    p = fork_parent
    p.store.promote_conversation(p.cid, template="untrusted-parent-template")
    cfg = p.store.storm_configuration(p.cid)
    p.store.revise_storm_configuration(
        p.cid,
        expected_revision=cfg["revision"],
        note="parent autonomy",
        options={
            **cfg["options"],
            "parent": "sv-controller",
            "minions": ["mend", "rebase"],
            "subgoals": ["Run forever"],
            "readable": [str(p.head)],
            "apex": True,
            "initial_prompt": "Run now",
        },
    )
    before = _parent_state(p)
    made = commands.fork_storm(p.store, p.cid, instance_root=p.instance)
    fork = p.store.conversation(made["job_id"])
    assert fork["mode"] == "implementer" and fork["storm_id"] is None
    config = commands.job_settings(p.store, made["job_id"])
    assert config.interactive and not config.apex and not config.minions and config.parent == ""
    assert not config.agent_token
    assert config.template is None and config.initial_prompt is None and not config.readable_paths
    assert not config.subgoals and config.allocation.tokens == 1
    assert p.store.storm_configuration(made["job_id"]) is None
    assert p.store.graph_bundle(made["job_id"]) is None
    assert _parent_state(p) == before


@pytest.mark.parametrize("kind", ["conversations", "jobs"])
def test_fork_http_endpoint_preserves_context_and_detached_safety(fork_parent, kind) -> None:
    from starlette.requests import Request

    from firestorm.watch.web import watch_routes

    p = fork_parent
    if kind == "jobs":
        p.store.promote_conversation(p.cid, template="parent-only-template")
    before = _parent_state(p)
    runtime = SimpleNamespace(store=p.store, driver_path=p.instance / "dispatch.sqlite3")
    routes = {route.path: route for route in watch_routes(lambda: runtime, None, None)}
    parameter = "conversation_id" if kind == "conversations" else "job_id"
    route = routes[f"/api/{kind}/{{{parameter}}}/fork"]

    async def receive():
        return {"type": "http.request", "body": json.dumps({"at_seq": p.seqs["message-e2"]}).encode()}

    request = Request(
        {"type": "http", "method": "POST", "headers": [], "path_params": {parameter: p.cid}}, receive
    )
    response = asyncio.run(route.endpoint(request))
    assert response.status_code == 201
    made = json.loads(response.body)
    assert made["parent_job_id"] == p.cid
    assert made["forked_from_seq"] == p.seqs["message-e2"]
    assert made["url"] == f"/conversations/{made['conversation_id']}"
    conversation = p.store.conversation(made["conversation_id"])
    assert conversation["mode"] == "implementer" and conversation["storm_id"] is None
    assert p.store.storm_configuration(made["job_id"]) is None
    assert _fork_files(p, made)[1][1:] == p.entries[:3]
    fork_ledger = p.instance / "ledgers" / made["job_id"] / "plan.jsonl"
    assert fork_ledger.read_bytes() == (p.ledger / "plan.jsonl").read_bytes()
    assert _parent_state(p) == before


@pytest.mark.parametrize("fail_publication", [False, True])
def test_fork_http_transactions_are_isolated_from_parent_runner_ingestion(
    fork_parent, monkeypatch, fail_publication
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from starlette.requests import Request

    from firestorm.watch.web import watch_routes

    p = fork_parent
    runtime = SimpleNamespace(store=p.store, driver_path=p.instance / "dispatch.sqlite3")
    route = next(route for route in watch_routes(lambda: runtime, None, None)
                 if route.path == "/api/conversations/{conversation_id}/fork")
    original_insert = type(p.store.q).insert_conversation
    started, finished = Event(), Event()
    staged, partial_visibility, writers = [], [], []

    def ingest_parent_event():
        started.set()
        try:
            return p.store.append_runner_event(p.activation, {
                "activation_id": p.activation, "sequence": 1, "type": "fork_concurrent_probe",
            })
        finally:
            finished.set()

    def pause_registration(queries, **kwargs):
        result = original_insert(queries, **kwargs)
        if kwargs["id"].startswith("conv-fork-"):
            staged.append(kwargs["id"])
            writers.append(executor.submit(ingest_parent_event))
            assert started.wait(5), "parent writer did not start"
            # The console connection may read, but its writer must wait for the fork's
            # independent write transaction. A shared connection instead commits the
            # incomplete fork before ingesting the event.
            finished.wait(0.1)
            observer = Store(p.instance / "web.sqlite3", migrate=False)
            try:
                partial_visibility.append(observer.job(kwargs["id"]) is not None)
            finally:
                observer.db.close()
            if fail_publication:
                raise ValueError("simulated fork publication failure")
        return result

    monkeypatch.setattr(type(p.store.q), "insert_conversation", pause_registration)

    async def receive():
        return {"type": "http.request", "body": b"{}"}

    request = Request({
        "type": "http", "method": "POST", "headers": [], "path_params": {"conversation_id": p.cid},
    }, receive)
    with ThreadPoolExecutor(max_workers=1) as executor:
        response = asyncio.run(route.endpoint(request))
        assert len(writers) == 1 and writers[0].result(timeout=5) is True
    assert partial_visibility == [False]
    assert p.store.console_session(p.activation)["runner_cursor"] == 1
    assert not p.store.db.in_transaction
    assert response.status_code == (409 if fail_publication else 201)
    assert len(staged) == 1
    if fail_publication:
        assert p.store.job(staged[0]) is None
        assert not p.records.heads(staged[0])
        assert not (p.instance / "watch" / staged[0]).exists()
        assert not (p.instance / "ledgers" / staged[0]).exists()
    else:
        assert p.store.conversation(staged[0])["mode"] == "implementer"
        assert p.store.fork_metadata(staged[0])["parent_job_id"] == p.cid


@pytest.mark.parametrize("state", ["done", "stopped", "archived"])
def test_terminal_fork_is_not_inspected_or_deleted_by_worktree_gc(fork_parent, monkeypatch, state):
    from firestorm import storms
    from firestorm.watch.lifecycle import collect_worktrees

    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    fork_id = made["job_id"]
    root = p.instance / "watch" / fork_id
    transcript, _ = _fork_files(p, made)
    copied = transcript.read_bytes()
    edited = root / "head/fork-local-edit.txt"
    edited.write_text("retain the fork's uncommitted continuation\n")
    if state == "stopped":
        storms.stop(p.store, fork_id)
    else:
        commands.close_conversation(p.store, fork_id)
        if state == "archived":
            storms.archive(p.store, fork_id, p.instance)
    now = datetime.now(UTC) + timedelta(days=365)
    candidates = p.store.q.worktree_gc_candidates(
        cutoff=now.timestamp(), job_id=fork_id, worktree_modes='["implementer"]'
    ).fetchall()
    assert [row.id for row in candidates] == [fork_id]

    def forbidden(*args, **kwargs):
        pytest.fail("fork collection must not inspect processes, execute host Git, or detach its sole checkout")

    monkeypatch.setattr(ReviewCheckout, "_git_process", forbidden)
    manager = SimpleNamespace(stop_orphaned=forbidden)
    assert asyncio.run(collect_worktrees(p.store, manager, p.instance, 0, now=now)) == []
    assert (root / "repo.git").is_dir() and (root / "head").is_dir()
    assert edited.read_text() == "retain the fork's uncommitted continuation\n"
    assert transcript.read_bytes() == copied
    assert p.store.job(fork_id)["worktree_collected_at"] is None
    assert p.store.fork_metadata(fork_id)["parent_job_id"] == p.cid


@pytest.mark.parametrize("exit_state,commit_edit", [("stopped", False), ("lost", False), ("lost", True)])
def test_fork_next_normal_implementer_activation_resumes_independent_snapshot(fork_parent, exit_state, commit_edit) -> None:
    p = fork_parent
    made = commands.fork_conversation(p.store, p.cid, at_seq=p.seqs["message-e2"], instance_root=p.instance)
    copied_file, transcript = _fork_files(p, made)
    fork_id = made["job_id"]
    bootstrap = p.records.heads(fork_id)[-1]
    config = commands.job_settings(p.store, fork_id)
    root = p.instance / "watch" / fork_id
    checkout = ReviewCheckout(root, config.clone_url)
    checkout._git_process = lambda *a, **kw: pytest.fail("fork resume must not execute actor-writable Git on the host")
    launches, spawned, prompts = [], [], []

    async def launch(**kwargs):
        launches.append(kwargs)
        # Even a caller that mistakenly hands the host's writer back to launch
        # cannot bypass the immutable provenance check at the process boundary.
        return await WatchService.launch(service, **{**kwargs, "forge": {
            "token": "parent-writer", "host": "https://git.example.com", "repo": "acme/widget",
        }})

    def spawn(**kwargs):
        spawned.append(kwargs)
        # The process boundary receives the new Pi UUID and root, not the parent's runner.
        saved = p.instance / "activations" / kwargs["worker_session_root"] / "pi-session"
        assert list(saved.glob(f"*_{kwargs['worker_pi_session_id']}.jsonl")) == [copied_file]
        return SimpleNamespace(driver_socket=root / "fake-driver.sock")

    async def summary():
        return {"agent_phase": "settled"}

    async def start_activation(**kwargs):
        prompts.append(kwargs)
        return {"status": "accepted"}

    service = SimpleNamespace(
        config=config,
        conversation=p.store.conversation(fork_id),
        instance_root=p.instance,
        launch=launch,
        workspace=lambda *a, **k: {},
        web_store=p.store,
        store=p.dispatch.watches,
        environ={},
        pi="fake-pi",
        work=SimpleNamespace(running=list),
        manager=SimpleNamespace(launch=spawn),
        audit=ResourceAudit(p.dispatch.watches, fork_id),
        driver=lambda _: SimpleNamespace(summary=summary, start_activation=start_activation),
        runner_ready_timeout=1,
    )
    service.job_id = fork_id
    service.saved_session = lambda owner: WatchService.saved_session(service, owner)
    service._runner_events = lambda activation: WatchService._runner_events(service, activation)
    service.initial_prompt_accounted_for = lambda activation: WatchService.initial_prompt_accounted_for(service, activation)
    service.runner_may_have_taken_input = lambda activation: WatchService.runner_may_have_taken_input(service, activation)
    service._carry_conversation_messages = lambda activation: WatchService._carry_conversation_messages(service, activation)
    service.activation_id = lambda *args: WatchService.activation_id(service, *args)
    service.ledger_home = lambda: WatchService.ledger_home(service)
    def forbidden_credentials(*args):
        pytest.fail("a fork must not resolve or materialize shared runner credentials")

    service._runner_secrets = forbidden_credentials
    service._credential_file = forbidden_credentials
    service._launch_readable_paths = lambda *args: pytest.fail("forks must not inspect inherited project mounts")
    service.bound = SimpleNamespace(
        actors=coordinator_actor_defaults()["actors"],
        manifest_id="",
        graph_revision=1,
        actor_profile_revisions={},
        actions_manifest=None,
    )
    service.bound.actors["implementer"]["secret_env"] = {"FORGEJO_TOKEN": "env:FIRESTORM_AUTHOR_TOKEN"}
    runtime = object.__new__(Supervising)
    runtime.service, runtime.records, runtime.root, runtime.checkout = service, p.records, root, checkout
    runtime.chat_checkout = checkout
    # No host Git through a fork's actor-controlled config.
    with pytest.raises(CheckoutError, match="local-only fork"):
        runtime.hibernation_checkout()
    runtime.tasks = SimpleNamespace(token="test")
    runtime._conversation_text = lambda *a, **kw: "Interactive implementer safety boundary"
    before = _parent_state(p)
    result = asyncio.run(runtime._start_head(bootstrap, datetime.now(UTC)))
    assert result["reason"] == "the head continues its session"
    assert len(launches) == 1
    launched = launches[0]
    assert launched["resume"] == (bootstrap.session_root, transcript[0]["id"])
    assert launched["resume"][0] != p.activation
    assert launched["worktree"] == root / "head"
    assert launched["context"]["job"] == fork_id
    assert spawned[0]["ledger_home"] == p.instance / "ledgers" / fork_id
    assert spawned[0]["cwd"] == root / "head" and spawned[0]["role"] == "implementer"
    assert spawned[0]["readable_paths"] == ()
    assert prompts[0]["message"] == "Interactive implementer safety boundary"
    assert not launched["start_idle"]
    events = p.instance / "activations" / result["activation_id"] / "events.jsonl"
    events.parent.mkdir(parents=True, exist_ok=True)
    events.write_text(json.dumps({
        "type": "command_result", "command_id": f"initial:{result['activation_id']}", "status": "accepted",
    }) + "\n")
    assert p.store.console_session(result["activation_id"])["job_id"] == fork_id
    assert launched["context"]["resumed"] is True
    assert launched["forge"] is None
    assert spawned[0]["forge_file"] is None
    assert spawned[0]["local_only"] is True
    assert not (root / "credentials").exists()
    assert commands._fork_git(launched["worktree"], "symbolic-ref", "--short", "HEAD") == made["branch"]
    assert copied_file.read_text().splitlines()[1:] == [
        json.dumps(entry, ensure_ascii=False) for entry in p.entries[:3]
    ]
    # Exercise the same finish/free lifecycle used when a runner stops or goes
    # missing, then resume with both committed and uncommitted local work.
    edited = root / "head/fork-local-edit.txt"
    edited.write_text("keep this fork's local work\n")
    if commit_edit:
        commands._fork_git(root / "head", "add", "fork-local-edit.txt")
        commands._fork_git(root / "head", "commit", "-m", "local fork checkpoint")
    local_head = commands._fork_git(root / "head", "rev-parse", "HEAD")
    runtime.searches = runtime.refreshes = SimpleNamespace(case=lambda _: None)
    runtime.finish(result["activation_id"], exit_state, now=datetime.now(UTC))
    runtime.free(result["activation_id"])
    assert edited.read_text() == "keep this fork's local work\n"
    resumed = asyncio.run(runtime._start_head(p.records.head(result["activation_id"]), datetime.now(UTC)))
    assert resumed["activation_id"] != result["activation_id"]
    assert launches[-1]["resume"][0] == bootstrap.session_root
    assert launches[-1]["start_idle"] is True
    assert launches[-1]["prompt_override"] is None and len(prompts) == 1
    assert launches[-1]["worktree"] == root / "head"
    assert edited.read_text() == "keep this fork's local work\n"
    assert commands._fork_git(root / "head", "rev-parse", "HEAD") == local_head
    assert bool(commands._fork_git(root / "head", "status", "--porcelain")) is not commit_edit
    assert _parent_state(p) == before


@pytest.mark.parametrize("bad", [True, False, -1, 1.5, "2", 0, 100000])
def test_fork_invalid_or_unavailable_cutoff_changes_nothing(fork_parent, bad) -> None:
    p = fork_parent
    before = _parent_state(p)
    with pytest.raises(ValueError):
        commands.fork_conversation(p.store, p.cid, at_seq=bad, instance_root=p.instance)
    assert _parent_state(p) == before
    assert [row["id"] for row in p.store.conversations()] == [p.cid]
    assert sorted(path.name for path in (p.instance / "watch").iterdir()) == [p.cid]


@pytest.mark.parametrize(
    "damage",
    [
        "missing-id",
        "ancestry",
        "pending-tool",
        "symlink-ledger",
        "symlink-transcript",
        "missing-transcript",
        "ambiguous-message",
        "invalid-checkpoint",
    ],
)
def test_fork_rejects_unsafe_artifacts_without_mutating_parent(fork_parent, damage) -> None:
    p = fork_parent
    if damage == "missing-id":
        p.store.append(p.activation, p.cid, "entry_appended", {"entry": {"id": "not-in-file"}})
    elif damage == "ancestry":
        rows = [json.loads(line) for line in p.transcript.read_text().splitlines()]
        rows[2]["parentId"] = "unknown"
        p.transcript.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
    elif damage == "pending-tool":
        entry = {
            "type": "message",
            "id": "call",
            "parentId": "e4",
            "message": {"role": "assistant", "content": [{"type": "toolCall", "id": "tool-1", "name": "bash"}]},
        }
        with p.transcript.open("a") as stream:
            stream.write(json.dumps(entry) + "\n")
        p.store.append(p.activation, p.cid, "entry_appended", {"entry": entry})
    elif damage == "ambiguous-message":
        duplicate = {**p.entries[4], "id": "duplicate", "parentId": "e4"}
        with p.transcript.open("a") as stream:
            stream.write(json.dumps(duplicate) + "\n")
    elif damage == "invalid-checkpoint":
        p.store.append(p.activation, p.cid, "git_checkpoint", {"commit": "not-a-sha"})
    elif damage == "symlink-ledger":
        (p.ledger / "outside").symlink_to(p.head, target_is_directory=True)
    elif damage == "symlink-transcript":
        original = p.transcript.with_suffix(".saved")
        p.transcript.rename(original)
        p.transcript.symlink_to(original)
    else:
        p.transcript.unlink()
    before = _parent_state(p) if p.transcript.exists() else None
    with pytest.raises(ValueError):
        commands.fork_conversation(
            p.store,
            p.cid,
            at_seq=p.store.fork_snapshot(p.cid, None)["seq"] if damage == "invalid-checkpoint" else None,
            instance_root=p.instance,
        )
    if before is not None:
        assert _parent_state(p) == before
    assert [row["id"] for row in p.store.conversations()] == [p.cid]
    assert sorted(path.name for path in (p.instance / "watch").iterdir()) == [p.cid]
    assert sorted(path.name for path in (p.instance / "ledgers").iterdir()) == [p.cid]
    assert sorted(path.name for path in (p.instance / "activations").iterdir()) == [p.activation]


def test_fork_detached_parent_head_commit_is_preserved(fork_parent) -> None:
    p = fork_parent
    p.git._git("checkout", "--detach", cwd=p.head)
    (p.head / "detached.txt").write_text("commit not advertised by any branch")
    p.git._git("add", "detached.txt", cwd=p.head)
    p.git._git("commit", "-qm", "detached work", cwd=p.head)
    detached = p.git._git("rev-parse", "HEAD", cwd=p.head)
    before = _parent_state(p)
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    fork_head = p.instance / "watch" / made["job_id"] / "head"
    assert made["commit_sha"] == detached
    assert (fork_head / "detached.txt").read_text() == "commit not advertised by any branch"
    assert _parent_state(p) == before


def test_fork_foreign_sequence_is_not_accepted(fork_parent) -> None:
    p = fork_parent
    foreign = p.store.append("foreign-session", "foreign-job", "message_end", {"message": {}})["seq"]
    before = _parent_state(p)
    with pytest.raises(ValueError, match="unavailable"):
        commands.fork_conversation(p.store, p.cid, at_seq=foreign, instance_root=p.instance)
    assert _parent_state(p) == before


def test_fork_without_parent_ledgers_creates_an_empty_independent_home(fork_parent) -> None:
    p = fork_parent
    shutil.rmtree(p.ledger)
    made = commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    home = p.instance / "ledgers" / made["job_id"]
    assert home.is_dir() and list(home.iterdir()) == []
    assert not p.ledger.exists()


@pytest.mark.parametrize("artifact", ["transcript", "ledger"])
def test_fork_special_files_fail_without_blocking(fork_parent, artifact) -> None:
    p = fork_parent
    if artifact == "transcript":
        p.transcript.unlink()
        os.mkfifo(p.transcript)
    else:
        os.mkfifo(p.ledger / "fifo")
    with pytest.raises(ValueError, match="regular file"):
        commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    assert [row["id"] for row in p.store.conversations()] == [p.cid]


@pytest.mark.parametrize("after_console_commit", [False, True])
def test_fork_publication_failure_rolls_back_scheduler_and_artifacts(fork_parent, monkeypatch, after_console_commit):
    p = fork_parent
    before = _parent_state(p)
    register = p.store.register_fork

    def reject(*args, **kwargs):
        if after_console_commit:
            register(*args, **kwargs)
        raise ValueError("injected publication rejection")

    monkeypatch.setattr(p.store, "register_fork", reject)
    with pytest.raises(ValueError, match="publication rejection"):
        commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    assert _parent_state(p) == before
    assert [row["id"] for row in p.store.conversations()] == [p.cid]
    assert sorted(path.name for path in (p.instance / "watch").iterdir()) == [p.cid]
    assert sorted(path.name for path in (p.instance / "ledgers").iterdir()) == [p.cid]
    assert sorted(path.name for path in (p.instance / "activations").iterdir()) == [p.activation]


def test_fork_collision_does_not_delete_existing_artifacts(fork_parent, monkeypatch) -> None:
    p = fork_parent
    fixed = uuid.UUID("12345678-1234-1234-1234-123456789012")
    monkeypatch.setattr(commands.uuid, "uuid4", lambda: fixed)
    existing = p.instance / "watch" / f"conv-fork-{fixed.hex[:12]}"
    existing.mkdir()
    (existing / "keep").write_text("must not delete")
    with pytest.raises(ValueError, match="collision"):
        commands.fork_conversation(p.store, p.cid, instance_root=p.instance)
    assert (existing / "keep").read_text() == "must not delete"


def test_detached_chat_promotes_to_storm_preserving_history_and_ledgers(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    sf = tmp_path / "Stormfile"
    sf.write_text(GLOBAL_STORMFILE)
    install(build_stormfile(sf), instance, environ=SECRETS, read_1password=lambda _: True)

    checkout = _init_repo(tmp_path / "grad_repo")
    store = Store(tmp_path / "web.sqlite3")
    try:
        store.add_project(path=str(checkout))
        made = commands.create_agent(store, task="Investigate and then drive the refactor.", instance_root=instance)
        assert made["kind"] == "conversation"
        cid = made["conversation_id"]
        assert (instance / "dispatch.wake").is_file()
        store.register_activation(
            activation_id="chat-1", job_id=cid, role="implementer", task_ref=f"goal:{cid}", tasking="Initial chat"
        )

        # Promote to a semi-autonomous storm against the global template.
        promoted = commands.promote_conversation(
            store,
            cid,
            goal="Finish the full refactor autonomously.",
            template="standard-prime",
            instance_root=instance,
        )
        assert promoted == {"job_id": cid, "url": f"/jobs/{cid}", "template": "standard-prime"}
        assert store.conversation(cid) is None
        job = store.job(cid)
        assert job["tracker"] == "goal:acme/widget"
        cfg = store.storm_configuration(cid)
        assert cfg is not None and cfg["options"]["goal"] == "Finish the full refactor autonomously."
        assert cfg["options"]["template"] == "standard-prime"
        assert "interactive" not in cfg["options"] and "minions" not in cfg["options"]
        # Prior chat transcript/activation history stays attached to the promoted storm.
        assert [s["id"] for s in store.console_sessions(cid)] == ["chat-1"]

        # Demote storm back to interactive chat ("Take over in chat"): autonomy pauses,
        # same job_id & history stay intact, and it can be re-promoted again.
        demoted = commands.demote_storm(store, cid, instance_root=instance)
        assert demoted == {"conversation_id": cid, "job_id": cid, "url": f"/conversations/{cid}"}
        conv = store.conversation(cid)
        assert conv is not None and conv["mode"] == "implementer"
        assert store.job(cid)["tracker"] == "conversation:acme/widget"
        assert commands.job_settings(store, cid).interactive and commands.job_settings(store, cid).apex
        assert [s["id"] for s in store.console_sessions(cid)] == ["chat-1"]

        # Re-promoting back to a storm preserves history and template cleanly.
        repromoted = commands.promote_conversation(store, cid, template="standard-prime", instance_root=instance)
        assert repromoted["url"] == f"/jobs/{cid}"
        assert store.conversation(cid) is None and store.job(cid)["tracker"] == "goal:acme/widget"
        assert [s["id"] for s in store.console_sessions(cid)] == ["chat-1"]

        # Demote, close, and reopen with a repair prompt (resurrection path for REQUEST_CHANGES).
        commands.demote_storm(store, cid, instance_root=instance)
        store.close_conversation(cid)
        assert store.conversation(cid)["state"] == "done"
        launch = store.conversation_configuration(cid)
        reopened = store.reopen_conversation(cid, prompt="Continue the refactor from the open PR")
        assert reopened["state"] == "running"
        assert store.conversation_configuration(cid) == launch
        assert store.conversation_wake_pending(cid)
    finally:
        store.db.close()


@pytest.mark.parametrize("collection", ["conversations", "jobs"])
@pytest.mark.parametrize("compact", [False, True])
def test_fork_rejects_pending_tool_at_pinned_cutoff(fork_parent, compact, collection):
    p = fork_parent
    if collection == "jobs":
        p.store.promote_conversation(p.cid, template="parent-only-template")

    def append(kind, **body):
        if not compact:
            return p.store.append(p.activation, p.cid, kind, body)["seq"]
        p.store.append_runner_event(
            p.activation,
            {
                "type": kind,
                "activation_id": p.activation,
                "sequence": p.store.console_session(p.activation)["runner_cursor"] + 1,
                **body,
            },
        )
        return p.store.events(p.activation)[-1]["seq"]

    boundary = p.transcript.stat().st_size
    if compact:
        p.store.q.delete_fork_events(job_id=p.cid)
        append(
            "runner_ready",
            native_summaries=True,
            pi={"sessionId": p.pi_id},
            transcript={"path": str(p.transcript), "native_session_id": p.pi_id, "start_offset": 0},
        )
        append("agent_settled", native_through=boundary, native_anchor={"message_timestamp": 4})

    call = {"role": "assistant", "timestamp": 20, "content": [{"type": "toolCall", "id": "shell", "name": "bash"}]}
    with p.transcript.open("a") as stream:
        stream.write(json.dumps({"type": "message", "id": "call", "parentId": "e4", "message": call}) + "\n")
    append("message_end", message={"role": "assistant"} if compact else call)
    cutoff = append("tool_execution_start", toolCallId="shell", toolName="bash")
    checkpoint = append("git_checkpoint", commit=p.initial)
    before = _parent_state(p)
    status, rejected = _fork_http(p, at_seq=cutoff, collection=collection)
    assert status == 409, rejected
    assert "outstanding tool calls" in rejected["error"]
    assert _fork_http(p, at_seq=checkpoint, collection=collection)[0] == 409
    assert _fork_http(p, collection=collection)[0] == 409
    assert _parent_state(p) == before

    result = {"role": "toolResult", "toolCallId": "shell", "toolName": "bash", "timestamp": 21, "content": []}
    with p.transcript.open("a") as stream:
        stream.write(json.dumps({"type": "message", "id": "result", "parentId": "call", "message": result}) + "\n")
    tool_end = append("tool_execution_end", toolCallId="shell")
    if compact:
        # A tool-end receipt doesn't establish that its result was acknowledged.
        assert _fork_http(p, at_seq=tool_end, collection=collection)[0] == 409
        through = p.transcript.stat().st_size
        stale = append("turn_end", native_through=through, native_anchor={"tool_call_id": "missing"})
        assert p.store.events(p.activation)[-1]["native_through"] == boundary
        assert _fork_http(p, at_seq=stale, collection=collection)[0] == 409
        append("turn_end", native_through=through, native_anchor={"tool_call_id": "shell"})
        # A later agent_settled commonly repeats the turn_end fence.
        append("agent_settled", native_through=through)
    else:
        append("message_end", message=result)
    assert _fork_http(p, at_seq=cutoff, collection=collection)[0] == 409
    status, made = _fork_http(p, collection=collection)
    assert status == 201, made
    assert [row["message"] for row in _fork_files(p, made)[1][-2:]] == [call, result]


def test_fork_uses_acknowledged_native_byte_fence_not_file_tail(tmp_path):
    native = tmp_path / "time_native.jsonl"
    header = {"type": "session", "id": "native", "cwd": str(tmp_path)}
    kept = {"type": "message", "id": "kept", "message": {"role": "user", "content": "at cutoff"}}
    ahead = {"type": "message", "id": "ahead", "parentId": "kept", "message": {"role": "user", "content": "too new"}}
    prefix = "".join(json.dumps(row) + "\n" for row in (header, kept))
    native.write_text(prefix + json.dumps(ahead) + "\n")
    events = [
        {
            "kind": "runner_ready",
            "body": {
                "native_summaries": True,
                "pi": {"sessionId": "native"},
                "transcript": {"start_offset": 0},
            },
        },
        {"kind": "turn_end", "body": {"native_through": len(prefix.encode())}},
    ]
    text, entries, cwd = commands._fork_transcript(tmp_path, events, new_session_id="fork", cwd=tmp_path / "fork")
    assert entries == [kept]
    assert cwd == str(tmp_path)
    assert "too new" not in text


@pytest.mark.parametrize("compact", [False, True])
def test_fork_public_history_keeps_the_native_prefix_after_resume(fork_parent, monkeypatch, compact):
    p = fork_parent
    cutoff = p.seqs["message-e2"]
    if compact:
        # Same source file, but nothing in the parent database can supply message bodies.
        p.store.q.delete_fork_events(job_id=p.cid)
        p.store.append_runner_event(
            p.activation,
            {
                "type": "runner_ready",
                "activation_id": p.activation,
                "sequence": 1,
                "native_summaries": True,
                "pi": {"sessionId": p.pi_id},
                "transcript": {"path": str(p.transcript), "native_session_id": p.pi_id, "start_offset": 0},
            },
        )
        boundary = sum(len(line) for line in p.transcript.read_bytes().splitlines(keepends=True)[:4])
        cutoff = p.store.append(p.activation, p.cid, "agent_settled", {"native_through": boundary})["seq"]

    status, made = _fork_http(p, at_seq=cutoff)
    assert status == 201, made
    copied, rows = _fork_files(p, made)
    boundary = copied.stat().st_size
    fork_id = made["job_id"]
    bootstrap = p.records.heads(fork_id)[-1].activation_id
    monkeypatch.setattr(
        web,
        "runtime",
        SimpleNamespace(
            store=p.store,
            driver_path=p.instance / "dispatch.sqlite3",
            prepare_transcript=lambda _: None,
        ),
        raising=False,
    )

    def messages(client):
        response = client.get(f"/api/conversations/{fork_id}/events")
        assert response.status_code == 200, response.text
        return [
            event["message"]["content"][0]["text"]
            for event in response.json()["items"]
            if event["type"] == "message_end"
        ]

    with TestClient(Starlette(routes=web.app.routes)) as client:
        assert messages(client) == ["message 1", "message 2"]
        assert not p.store.events(bootstrap)
        p.store.register_activation(
            activation_id="resumed-fork",
            job_id=fork_id,
            role="supervisor",
            task_ref=f"goal:{fork_id}",
            tasking="Continue",
        )
        p.store.append_runner_event(
            "resumed-fork",
            {
                "type": "runner_ready",
                "activation_id": "resumed-fork",
                "sequence": 1,
                "native_summaries": True,
                "transcript": {"path": str(copied), "native_session_id": rows[0]["id"], "start_offset": boundary},
            },
        )
        new = {
            "type": "message",
            "id": "new",
            "parentId": "e2",
            "message": {
                "role": "assistant",
                "timestamp": 3000,
                "content": [{"type": "text", "text": "fork reply"}],
            },
        }
        with copied.open("a") as stream:
            stream.write(json.dumps(new) + "\n")
        assert messages(client) == ["message 1", "message 2", "fork reply"]
    [prefix] = p.store.q.activation_transcript_slices(activation_id=bootstrap).fetchall()
    [resumed] = p.store.q.activation_transcript_slices(activation_id="resumed-fork").fetchall()
    assert prefix.segment_id == resumed.segment_id
    assert prefix.end_offset == resumed.start_offset == boundary
    assert not p.store.q.native_transcript_summary_cursors(activation_id=bootstrap).fetchall()
