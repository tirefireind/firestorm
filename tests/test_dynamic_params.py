"""Stormfile parameter contracts, durable overrides, and the settings console."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm import app as console
from firestorm.bundles import editing
from firestorm.bundles.binding import job_binding, resolve
from firestorm.bundles.manifest import BundleError, build_stormfile
from firestorm.bundles.reconcile import reconcile_projects
from firestorm.bundles.stormfile import StormfileError
from firestorm.instance import load_policy, packaged_policy
from firestorm.store import Store
from firestorm.watch import commands, service
from firestorm.watch.cases import WatchStore
from firestorm.watch.config import REVIEW
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.tuner import Advisor, observe_slots

REPO = ("https://git.example.com", "acme/widget")
REPO_SPEC = {
    "kind": "git_repo",
    "name": "widget",
    "forge": REPO[0],
    "repo": REPO[1],
    "clone": "ssh://forgejo@git.example.com/acme/widget.git",
    "trusted_ref": "trunk",
}
SECRETS = {"TEST_TOKEN": "fake-test-token"}
DEFAULT_MODEL = {"ref": "openai/test-model", "thinking": "high"}
ALTERNATE_MODEL = {"ref": "other/test-model", "thinking": "medium"}
STORMFILE = """\
load("@firestorm//defs:minions.star", "mend_minion", "prime", "review_minion")
REPO = storm.current_repo()
IDENTITY = storm.identity("tester", storm.env_secret("TEST_TOKEN"))
SLOTS = storm.param("slots", "int", 3, max = 12, doc = "Concurrent review turns.")
MODEL = storm.param(
    "engine", "model", storm.model("openai/test-model", thinking = "high", tier = "workhorse"),
    allowed = ["openai/test-model", storm.model("other/test-model", thinking = "medium")],
)
DRY_RUN = storm.param("dry-run", "bool", False)
MODE = storm.param("mode", "string", "steady", allowed = ["steady", "burst"])
WEIGHT = storm.param("weight", "float", 1, min = 0.5, max = 2)
TOKENS = storm.param("tokens", "int", 4, min = 2, max = 12)
critic = storm.actor("critic", "critic", model = MODEL, template = storm.prompt("prompts/critic.md.j2"))
review = review_minion(name = "review", repo = REPO, critic = critic, identity = IDENTITY, slots = SLOTS, dry_run = DRY_RUN)
mender = storm.actor("mender", "mender", model = storm.model("openai/test-model"), template = storm.prompt("prompts/implementer.md.j2"))
mend = mend_minion(name = "mend", repo = REPO, identity = IDENTITY, mender = mender, review_ref = review, slots = SLOTS)
head = storm.actor("head", "prime", model = MODEL, template = storm.prompt("prompts/prime.md.j2"))
plan = prime(name = "prime", repo = REPO, head = head, minion_ref = mend, review_ref = review, allocation = storm.allocation(TOKENS, finisher = 2))
options = storm.rule(name = "options", adapter = "example", attrs = {
    "repo": attr.repo(), "mode": attr.string(tunable = True), "weight": attr.float(tunable = True),
})(name = "other", repo = REPO, mode = MODE, weight = WEIGHT)
storm.apply([storm.flowset("example", [plan, mend, review, options], triggers = [
    storm.trigger(target = review, source = source.forgejo_pulls(REPO, IDENTITY), on = [storm.timer(duration.minutes(5))]),
])])
"""


def compile_source(tmp_path: Path, source: str = STORMFILE):
    path = tmp_path / "Stormfile"
    path.write_text(source)
    return build_stormfile(path, current_repo=REPO_SPEC)


def test_compiles_plain_defaults_with_parameter_schemas_and_bindings(tmp_path: Path) -> None:
    manifest = compile_source(tmp_path).manifest
    flows = {flow["name"]: flow for flow in manifest["flowsets"][0]["flows"]}
    assert flows["review"]["attr"]["slots"] == 3
    assert flows["mend"]["attr"]["slots"] == 3
    assert flows["review"]["attr"]["dry_run"] is False
    assert flows["review"]["attr"]["critic"]["model"]["tier"] == "workhorse"
    assert flows["prime"]["attr"]["allocation"]["tokens"] == 4
    assert flows["other"]["attr"]["mode"] == "steady"
    assert flows["other"]["attr"]["weight"] == 1.0
    assert {b["name"]: b["path"] for b in flows["review"]["param_bindings"]} == {
        "engine": ["critic", "model"],
        "slots": ["slots"],
        "dry-run": ["dry_run"],
    }
    schema = manifest["params"]
    assert schema["slots"] == {
        "name": "slots",
        "kind": "int",
        "default": 3,
        "min": 1,
        "max": 12,
        "allowed": None,
        "doc": "Concurrent review turns.",
    }
    assert schema["engine"]["default"] == DEFAULT_MODEL
    assert schema["engine"]["allowed"] == [{"ref": "openai/test-model"}, ALTERNATE_MODEL]
    assert manifest["bounded_params"] == ["tokens", "weight"]  # Slots get their minimum from the field.
    assert schema["dry-run"]["default"] is False
    assert schema["mode"]["allowed"] == ["steady", "burst"]
    assert schema["weight"]["min"] == 0.5


def test_directory_entrypoints_can_share_a_parameter_from_a_library(tmp_path: Path) -> None:
    (tmp_path / "_params.star").write_text('SLOTS = storm.param("slots", "int", 2, min = 1, max = 5)\n')
    for name in ("one", "two"):
        (tmp_path / f"{name}.star").write_text(f"""\
load(":_params.star", "SLOTS")
rule = storm.rule(name = "worker", adapter = "example", attrs = {{"slots": attr.int(tunable = True)}})
storm.apply([storm.flowset("{name}", [rule(name = "{name}", slots = SLOTS)])])
""")
    manifest = build_stormfile(tmp_path).manifest
    assert list(manifest["params"]) == ["slots"]
    for flowset in manifest["flowsets"]:
        [target] = flowset["flows"]
        assert target["attr"]["slots"] == 2
        assert target["param_bindings"] == [{"name": "slots", "path": ["slots"]}]


def test_model_binding_inside_a_review_panel(tmp_path: Path) -> None:
    source = STORMFILE.replace(
        "critic = critic, identity = IDENTITY, slots = SLOTS",
        "critic = critic, identity = IDENTITY, slots = SLOTS, "
        'workflow_options = struct(reviewers = [struct(name = "primary", actor = critic)])',
    )
    manifest = compile_source(tmp_path, source).manifest
    review = next(flow for flow in manifest["flowsets"][0]["flows"] if flow["name"] == "review")
    assert {
        "name": "engine",
        "path": ["workflow_options", "fields", "reviewers", 0, "fields", "actor", "model"],
    } in review["param_bindings"]


@pytest.mark.parametrize(
    ("declaration", "message"),
    [
        ('"int", True', "expected an int"),
        ('"int", 3, min = True', "expected an int"),
        ('"int", 3, min = 9, max = 4', "min must not exceed max"),
        ('"int", 3, max = 1', "outside max"),
        ('"float", False', "expected a float"),
        ('"bool", 1', "expected a bool"),
        ('"bool", True, min = 0', "only numeric"),
        ('"string", "steady", allowed = []', "nonempty list"),
        ('"string", "steady", allowed = ["burst"]', "not in the declared allowed set"),
        ('"model", "openai/test-model"', "storm.model"),
        ('"model", storm.model("openai/test-model", thinking = "unlimited")', "model thinking"),
        (
            '"model", storm.model("openai/test-model"), allowed = ["other/test-model"]',
            "not in the declared allowed set",
        ),
    ],
)
def test_rejects_invalid_declarations(tmp_path: Path, declaration: str, message: str) -> None:
    with pytest.raises(BundleError, match=message.replace(".", r"\.")):
        compile_source(tmp_path, STORMFILE.replace("REPO =", f'X = storm.param("invalid", {declaration})\nREPO ='))


@pytest.mark.parametrize(
    ("before", "after", "message"),
    [
        (
            "storm.current_repo()",
            'storm.repo("widget", "https://git.example.com", "acme/widget", "x", trusted_ref = storm.param("ref", "string", "trunk"))',
            "cannot use a dynamic parameter",
        ),
        ("slots = SLOTS, dry_run = DRY_RUN", "slots = DRY_RUN", "does not accept this dynamic parameter"),
        (
            "slots = SLOTS, dry_run = DRY_RUN",
            'slots = SLOTS, mounts = [storm.param("mount", "string", "/tmp")]',
            "must be a list of host_mount",
        ),
        ("finisher = 2", "finisher = 5", "outside min"),
        (
            'DRY_RUN = storm.param("dry-run", "bool", False)',
            'DRY_RUN = storm.param("slots", "bool", False)',
            "declared twice",
        ),
    ],
)
def test_rejects_unsafe_or_incompatible_bindings(tmp_path: Path, before: str, after: str, message: str) -> None:
    with pytest.raises((StormfileError, BundleError), match=message):
        compile_source(tmp_path, STORMFILE.replace(before, after))


class Rig:
    def __init__(self, tmp: Path, monkeypatch: pytest.MonkeyPatch):
        self.repo = tmp / "repo"
        self.repo.mkdir()
        self.git("init", "-qb", "trunk")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.com")
        self.git("remote", "add", "origin", REPO_SPEC["clone"])
        self.instance = tmp / "instance"
        self.state = self.instance / "state.sqlite3"
        monkeypatch.setenv("FIRESTORM_STATE", str(self.state))
        monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(self.instance))
        self.runtime = console.Runtime()
        self.store = self.runtime.store
        monkeypatch.setattr(console, "runtime", self.runtime, raising=False)
        self.commit(STORMFILE)
        self.project = self.store.add_project(path=str(self.repo), stormfile_path="Stormfile")
        self.reconcile()
        for job in ("review", "peer", "other"):
            self.store.register_bundle_job(job, job.title(), "forgejo:acme/widget", project=REPO[1], forge=REPO[0])

    def git(self, *args: str) -> None:
        subprocess.run(["git", "-C", str(self.repo), *args], check=True)

    def commit(self, source: str) -> None:
        (self.repo / "Stormfile").write_text(source)
        self.git("add", "Stormfile")
        self.git("commit", "-qm", "update Stormfile")

    def reconcile(self) -> None:
        [result] = reconcile_projects(self.store, self.instance, environ=SECRETS)
        assert result["status"] == "installed", result

    def resolve(self, job: str = "review", *, overrides: bool = True, **kwargs):
        found = resolve(
            self.instance,
            job,
            repository=REPO,
            overrides=self.store.tunable_overrides(job) if overrides else None,
            **kwargs,
        )
        assert found is not None
        return found

    def change(self, job: str, values: dict, *, expires_at: str | None = None) -> None:
        schemas = {name: state["schema"] for name, state in self.resolve(job, overrides=False).param_states({}).items()}
        self.store.set_tunable_overrides(
            job, schemas, values, updated_by="tester", reason="test change", expires_at=expires_at
        )

    def client(self) -> TestClient:
        routes = [
            route
            for route in console.app.routes
            if isinstance(route, Route)
            and (
                route.path.startswith("/api/jobs/{job_id}/params")
                or route.path in {"/jobs/{job_id}/settings", "/api/bundles/capacity"}
            )
        ]
        return TestClient(Starlette(routes=routes))


@pytest.fixture
def rig(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    made = Rig(tmp_path, monkeypatch)
    yield made
    made.store.db.close()


def test_trunk_reconciliation_clamps_invalidates_and_preserves_overrides(rig: Rig) -> None:
    rig.change("review", {"slots": 10, "engine": ALTERNATE_MODEL, "dry-run": True})
    rig.change("other", {"mode": "burst", "weight": 1.8})
    before = rig.store.tunable_overrides("review")
    assert rig.resolve().target["attr"]["slots"] == 10
    assert rig.resolve(overrides=False).target["attr"]["slots"] == 3
    assert rig.resolve().target["attr"]["critic"]["model"]["tier"] == "workhorse"
    # A working branch's policy isn't reconciled, even while checked out.
    rig.git("checkout", "-qb", "work")
    rig.commit(STORMFILE.replace("max = 12", "max = 4"))
    [result] = reconcile_projects(rig.store, rig.instance, environ=SECRETS)
    assert result["status"] == "unchanged"
    assert rig.resolve().target["attr"]["slots"] == 10
    rig.git("checkout", "-q", "trunk")
    rig.commit(
        STORMFILE.replace("max = 12", "max = 5")
        .replace(', storm.model("other/test-model", thinking = "medium")', "")
        .replace("dry_run = DRY_RUN", "dry_run = False")
        .replace('"steady", "burst"', '"steady"')
        .replace("max = 2)", "max = 1.5)")
    )
    rig.reconcile()
    reopened = Store(rig.state, migrate=False)
    try:
        assert reopened.tunable_overrides("review") == before
    finally:
        reopened.db.close()
    assert rig.resolve().target["attr"]["slots"] == 5
    assert rig.resolve().target["attr"]["critic"]["model"]["provider"] == "openai"
    states = rig.resolve().param_states(before)
    assert states["slots"]["status"] == "clamped" and states["slots"]["effective"] == 5
    assert states["engine"]["status"] == "clamped" and states["engine"]["effective"] == DEFAULT_MODEL
    assert states["dry-run"]["status"] == "orphaned" and states["dry-run"]["schema"] is None
    assert rig.resolve("other").target["attr"]["mode"] == "steady"
    assert rig.resolve("other").target["attr"]["weight"] == 1.5
    rig.commit(STORMFILE)
    rig.reconcile()
    assert rig.resolve().target["attr"]["slots"] == 10
    assert rig.resolve().target["attr"]["dry_run"] is True


def test_empty_stormfile_path_retires_targets_without_a_trusted_commit(rig: Rig) -> None:
    rig.change("review", {"slots": 8})
    rig.git("branch", "-m", "work")
    rig.store.update_project_stormfile(path=str(rig.repo), stormfile_path="")
    [result] = reconcile_projects(rig.store, rig.instance, fetch=True, environ=SECRETS)
    assert result["status"] == "absent" and result["standing_targets"] == []
    assert rig.store.job("review")["state"] == "stopped"
    assert resolve(rig.instance, "review", repository=REPO) is None
    with rig.client() as client:
        override = client.get("/api/jobs/review/params").json()["params"]["slots"]
    assert override["status"] == "orphaned" and override["override"]["value"] == 8


def test_prime_invocation_tunes_its_own_allocation_and_attached_minion(rig: Rig) -> None:
    made = commands.create_supervisor(
        rig.store,
        name="tune-me",
        title="Tune me",
        goal="Example",
        project=rig.project,
        template="prime",
        instance_root=rig.instance,
    )
    job = made["job_id"]
    initial = rig.resolve(job, invoke=True, template="prime", minions=("mend",))
    schemas = {name: state["schema"] for name, state in initial.param_states({}).items()}
    assert "mode" not in schemas  # A neighbor in the flowset, not a dependency.
    rig.store.set_tunable_overrides(
        job, schemas, {"slots": 7, "engine": ALTERNATE_MODEL, "tokens": 6}, updated_by="tester", reason="more compute"
    )
    bound = job_binding(
        rig.instance,
        job,
        ("supervisor",),
        repository=REPO,
        invoke=True,
        template="prime",
        overrides=rig.store.tunable_overrides(job),
    )
    assert bound["roles"]["supervisor"]["persona"]["provider"] == "other"
    config = commands.job_settings(rig.store, job, instance_root=rig.instance)
    assert config.slots == 7 and config.allocation.tokens == 6
    assert rig.resolve().target["attr"]["slots"] == 3
    assert rig.client().get(f"/api/jobs/{job}/params").json()["params"]["tokens"]["effective"] == 6


def test_live_allocation_revision_leaves_durable_task_capacity_alone(rig: Rig) -> None:
    # Like the source bundle, task slots are tunable, but the allocation is static.
    rig.commit(STORMFILE.replace("storm.allocation(TOKENS, finisher = 2)", "storm.allocation(4, finisher = 2)"))
    rig.reconcile()
    job = commands.create_supervisor(
        rig.store,
        name="allocation",
        title="Allocation",
        goal="Example",
        project=rig.project,
        template="prime",
        instance_root=rig.instance,
    )["job_id"]
    pin = rig.resolve(job, invoke=True, template="prime")
    schemas = {name: state["schema"] for name, state in pin.param_states({}).items()}
    rig.store.set_tunable_overrides(job, schemas, {"slots": 7}, updated_by="tester", reason="Adjust workers")

    request = {"flowset": "example", "target": job, "expected_manifest_id": pin.manifest_id, "note": "Add a token"}
    endpoint = "/api/bundles/capacity"
    allocation = {"tokens": 5, "implementer": 3, "finisher": 2, "prime": 1}
    with rig.client() as client:
        refused = client.post(endpoint, json={**request, "slots": 7, "allocation": allocation})
        assert refused.status_code == 409 and "Dynamic parameters" in refused.json()["error"]
        incomplete = client.post(endpoint, json={**request, "allocation": {"finisher": 2}})
        assert incomplete.status_code == 409 and "explicit tokens" in incomplete.json()["error"]
        revised = client.post(endpoint, json={**request, "allocation": allocation})
    assert revised.status_code == 200, revised.json()
    bound = rig.resolve(job, invoke=True, template="prime")
    assert bound.bundle.manifest["invocations"][job].keys() == {"allocation"}
    config = commands.job_settings(rig.store, job, instance_root=rig.instance)
    assert config.slots == 7
    assert config.allocation.tokens == 5
    assert config.allocation.limits == {"implementer": 3, "finisher": 2, "supervisor": 1}


def test_dispatch_rebinds_on_write_expiry_and_reset_without_bundle_revision(rig: Rig, monkeypatch) -> None:
    # Refresh binds the Forgejo source, but this test never polls it.
    monkeypatch.setitem(service.WORK, REVIEW, lambda *_: SimpleNamespace(forgejo=object()))
    watch_store = WatchStore(sqlite3.connect(rig.instance / "dispatch.sqlite3"))
    watch = service.WatchService(
        "review", store=watch_store, web_store=rig.store, manager=None, instance_root=rig.instance
    )
    now = datetime.now(UTC)
    assert watch.refresh(now) is None
    manifest = watch.bound.manifest_id
    assert watch.config.slots == 3
    rig.change("review", {"slots": 8, "engine": ALTERNATE_MODEL}, expires_at=(now + timedelta(minutes=1)).isoformat())
    assert watch.refresh(now) is None and watch.config.slots == 8
    assert watch.bound.actors["critic"]["thinking"] == "medium"
    assert watch.refresh(now + timedelta(minutes=1)) is None and watch.config.slots == 3
    rig.change("review", {"slots": 7})
    assert watch.refresh(now) is None and watch.config.slots == 7
    rig.store.reset_tunable_override("review", "slots")
    assert watch.refresh(now) is None and watch.config.slots == 3
    assert watch.bound.manifest_id == manifest


def test_advisor_samples_only_live_slots_from_explicit_trusted_bounds(rig: Rig, monkeypatch) -> None:
    cases = [SimpleNamespace(slot=i, kind="review", activation_id=f"case-{i}") for i in range(3)]
    monkeypatch.setitem(
        service.WORK,
        REVIEW,
        lambda *_: SimpleNamespace(forgejo=object(), running=lambda: cases, request_class=lambda _: "review"),
    )
    watch_store = WatchStore(sqlite3.connect(rig.instance / "dispatch.sqlite3"))
    scheduler = Scheduler(policy=load_policy(packaged_policy()), revision=1)
    watch = service.WatchService(
        "review",
        store=watch_store,
        web_store=rig.store,
        manager=None,
        instance_root=rig.instance,
        scheduler=scheduler,
    )
    services = {"review": watch}
    now = datetime.now(UTC)
    assert watch.refresh(now) is None
    assert list(observe_slots(rig.instance, rig.store, services, scheduler, now)) == []  # No explicit min.

    rig.commit(STORMFILE.replace('"slots", "int", 3, max = 12', '"slots", "int", 3, min = 2, max = 4'))
    rig.reconcile()
    assert watch.refresh(now) is None
    [sample] = observe_slots(rig.instance, rig.store, services, scheduler, now)
    assert (sample.param_name, sample.minimum, sample.maximum, sample.current) == ("slots", 2, 4, 3)

    async def must_not_start(*_):
        pytest.fail("the workers already hold all three slots")

    waiting = Request("review", "pr:4", "review", "critic", "needs review", must_not_start)
    watch.offer([waiting], now)
    scheduler.policy = load_policy("capacity(compute = 3)\n")
    asyncio.run(scheduler.grant(services, now))
    assert waiting.held == "no free slot" and not waiting.slots_only_wait  # Another slot wouldn't help.
    scheduler.policy = load_policy(packaged_policy())
    advisor = Advisor(rig.store)
    for at in (now, now + timedelta(seconds=60)):
        asyncio.run(scheduler.grant(services, at))
        advisor.run(
            scheduler.policy,
            scheduler.revision,
            at,
            lambda: observe_slots(rig.instance, rig.store, services, scheduler, at),
        )
    proposal = rig.store.q.last_tuner_proposal(target_id="review", param_name="slots")
    assert (proposal.before_value, proposal.proposed_value, proposal.rollback_of) == (3, 4, None)
    assert json.loads(proposal.evidence)["current"]["signals"]["slot_wait"]["review"] == 1
    assert rig.store.tunable_overrides("review") == {} and watch.config.slots == 3
    assert watch.scheduler.waiting[("review", "pr:4")] is waiting

    rig.store.update_project_stormfile(path=str(rig.repo), stormfile_path="")
    [retired] = reconcile_projects(rig.store, rig.instance, environ=SECRETS)
    assert retired["status"] == "absent"
    assert list(observe_slots(rig.instance, rig.store, services, scheduler, now)) == []
    watch_store.db.close()


def test_api_and_settings(rig: Rig) -> None:
    prefix = "/api/jobs/review/params"
    with rig.client() as client:
        assert client.get("/api/jobs/missing/params").status_code == 404
        before = client.get(prefix).json()["params"]
        assert before["slots"]["effective"] == 3 and before["slots"]["override"] is None
        assert client.get("/api/jobs/peer/params").json()["params"] == {}
        for values in (
            {"trusted_ref": "work"},
            {"slots": 15},
            {"slots": 0},
            {"slots": True},
            {"engine": {"ref": "other/test-model", "thinking": "high"}},
            {"engine": {**DEFAULT_MODEL, "tier": "apex"}},
            {"dry-run": 1},
            {"slots": 6, "mounts": ["/tmp"]},
        ):
            assert client.patch(prefix, json={"values": values}).status_code == 422
        assert client.patch(prefix, json={"values": {"slots": 6}, "expires_at": "2020-01-01"}).status_code == 422
        assert client.patch("/api/jobs/other/params", json={"values": {"mode": "novel"}}).status_code == 422
        assert client.get(prefix).json()["params"] == before
        revision = rig.resolve().manifest_id
        saved = client.patch(
            prefix, json={"values": {"slots": 9, "engine": ALTERNATE_MODEL, "dry-run": True}, "reason": "Trial"}
        )
        assert saved.status_code == 200, saved.json()
        state = saved.json()["params"]["slots"]
        assert state["effective"] == 9 and state["override"]["reason"] == "Trial"
        assert state["override"]["updated_by"] == "director"
        assert rig.resolve().manifest_id == revision and (rig.instance / "dispatch.wake").exists()
        page = client.get("/jobs/review/settings")
        assert page.status_code == 200, page.text
        for fragment in (
            "Dynamic parameters",
            "Concurrent review turns.",
            'type="number" step="1" value="9"',
            'max="12"',
            'type="checkbox"',
            "other/test-model",
            "Reset to trunk default",
            "Trial",
        ):
            assert fragment in page.text
        assert 'name="thinking"' in page.text
        other = client.get("/jobs/other/settings").text
        assert '<option value="burst">' in other and 'step="any"' in other
        rig.commit(STORMFILE.replace("max = 12", "max = 5").replace("dry_run = DRY_RUN", "dry_run = False"))
        rig.reconcile()
        after = client.get("/jobs/review/settings").text
        assert "Clamped." in after and "Orphaned." in after
        assert client.delete(prefix + "/dry-run").json()["params"].get("dry-run") is None
        reset = client.delete(prefix + "/slots").json()["params"]["slots"]
        assert reset["effective"] == 3 and reset["override"] is None
        assert client.delete(prefix + "/trusted_ref").status_code == 404


def test_legacy_revisions_cannot_replace_managed_fields(rig: Rig) -> None:
    with pytest.raises(BundleError, match="Dynamic parameters"):
        editing.revise_actor(rig.instance, group_name="example", target="review", note="test", model="other/test-model")
    with pytest.raises(BundleError, match="Dynamic parameters"):
        editing.revise_capacity(
            rig.instance,
            group_name="example",
            target="review",
            note="test",
            slots=14,
            expected_manifest_id=rig.resolve().manifest_id,
        )
