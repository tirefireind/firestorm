"""Webhook authentication and the durable ingress handoff."""

import hashlib
import hmac
import json
import os
import sqlite3
import subprocess
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest
from saved_fixture import build_saved_fixture
from starlette.applications import Starlette
from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from firestorm.bundles.manifest import Bundle, BundleError, build_stormfile, install
from firestorm.bundles.reconcile import reconcile_project_stormfile, reconcile_projects
from firestorm.bundles.topology import analyze_bundle
from firestorm.bundles.webhooks import WebhookBinding, find_webhook
from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store
from firestorm.watch import commands, webhook
from firestorm.watch.timer_service import TimerService
from firestorm.watch.web import watch_routes
from firestorm.watch.webhook import authorized
from firestorm.watch.webhook_service import WebhookService

# Reads the monorepo itself through Bazel's runfiles, so it has nothing to check
# in Firestorm's exported repo.
_MONOREPO = pytest.mark.skipif("TEST_SRCDIR" not in os.environ, reason="needs the monorepo's Bazel runfiles")

FORGE = "https://forge.test"
FORGEJO_GRAPH = 'storm.graph_ref("//projects/firestorm/defs:forgejo_webhook.star", "receive_forgejo")'
LOCAL_GRAPH = 'storm.graph_ref(":receive.star", "receive")'
COROUTINE = 'storm.function(":receive.star", "receive")'
FLOW = """
def plan(event, attrs):
    payload = event["payload"]
    if event["payload_encoding"] == "json":
        payload = payload["fields"]["value"]
    return {"hints": [], "completion": {
        "repo": attrs["repo"]["repo"], "key": event["key"], "kind": event["kind"],
        "source": event["source"], "payload": payload, "manifest_id": event["manifest_id"],
    }}
_Dict = storm.provider("dict")
receive = storm.rule(name = "receive", arguments = [_Dict, _Dict], graph = {"run": storm.node(plan, _Dict)})
"""

TARGET = """
repo = storm.current_repo()
rule = storm.rule(name = "receiver", implementation = storm.graph_ref(":receive.star", "receive"),
                  attrs = {"repo": attr.repo()})
flow = rule(name = "event-receiver", repo = repo)
"""


def _stormfile(project: str, verify: str, env: str, *, on: str = "", ref: str = LOCAL_GRAPH) -> str:
    return (
        TARGET.replace(LOCAL_GRAPH, ref)
        + f"""
hook = source.webhook(name = "notice", path = "/api/webhooks/{project}/notice",
                      secret_ref = storm.env_secret("{env}"), verify = "{verify}")
storm.apply([storm.flowset(name = "default", flows = [flow],
                          triggers = [storm.trigger(target = flow, source = hook{on})])])
"""
    )


def _git(root: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=Test", "-c", "user.email=test@example.test", *args],
        check=True,
        capture_output=True,
    )


def _commit_project(root: Path, origin: str, stormfile: str, implementation: str = FLOW) -> None:
    root.mkdir()
    _git(root, "init", "-b", "trunk")
    _git(root, "remote", "add", "origin", origin)
    (root / "Stormfile").write_text(stormfile)
    (root / "receive.star").write_text(implementation)
    _git(root, "add", ".")
    _git(root, "commit", "-m", "Trusted event declaration")


def _install(
    root: Path,
    instance: Path,
    store: Store,
    project: str,
    mode: str,
    env: str,
    secret: str,
    *,
    implementation: str = FLOW,
    ref: str = LOCAL_GRAPH,
) -> str:
    _commit_project(root, f"{FORGE}/{project}.git", _stormfile(project, mode, env, ref=ref), implementation)
    registered = store.add_project(path=str(root), stormfile_path="Stormfile")
    with pytest.MonkeyPatch.context() as patch:
        if ref == COROUTINE:
            # Seed a pre-gate pin, then exercise the same reconcile and delivery transport.
            patch.setattr("firestorm.bundles.reconcile.build_stormfile", build_saved_fixture)
        outcome = reconcile_project_stormfile(registered, instance, web_store=store, environ={env: secret})
    assert outcome["status"] == "installed", outcome
    assert outcome["published_flowsets"] == outcome["standing_targets"] == []
    return outcome["manifest_id"]


def _console(instance: Path, store: Store) -> TestClient:
    runtime = SimpleNamespace(store=store, driver_path=instance / "dispatch.sqlite3")
    return TestClient(Starlette(routes=watch_routes(lambda: runtime, None, None)))


def _events(store: Store, project: str) -> list:
    return store.q.ingress_events_after(
        project=project, forge=FORGE, source="notice", after_id=0, batch_size=10
    ).fetchall()


@pytest.mark.parametrize(
    ("verify", "headers", "accepted"),
    [
        ("bearer", {"Authorization": "Bearer secret"}, True),
        ("bearer", {"Authorization": "Bearer wrong"}, False),
        ("bearer", {"Authorization": "Bearer ¬secret"}, False),
        ("bearer", {"X-Forgejo-Signature": "wrong"}, False),
        ("hmac_sha256", {"Authorization": "Bearer secret"}, False),
        ("hmac_sha256", {"X-Hub-Signature-256": "sha256=wrong"}, False),
        ("bearer", {}, False),
        ("unsupported", {"Authorization": "Bearer secret"}, False),
    ],
)
def test_verifier_does_not_fall_back(verify: str, headers: dict[str, str], accepted: bool) -> None:
    supplied = Headers(headers)
    assert authorized(verify, "secret", b"raw payload", supplied) is accepted
    assert not authorized(verify, "", b"raw payload", supplied)


@pytest.mark.parametrize("header", ["X-Hub-Signature-256", "X-Forgejo-Signature", "X-Gitea-Signature"])
def test_verify_hmac_over_exact_wire_bytes(header: str) -> None:
    body = b'{ "count": 1 }\n'
    signature = hmac.new(b"secret", body, hashlib.sha256).hexdigest()
    value = f"sha256={signature}" if header == "X-Hub-Signature-256" else signature
    headers = Headers({header: value})
    assert authorized("hmac_sha256", "secret", body, headers)
    assert not authorized("hmac_sha256", "secret", body.rstrip(), headers)
    assert not authorized("hmac_sha256", "other", body, headers)
    assert not authorized("bearer", "secret", body, headers)


def test_native_forgejo_signatures_commit_one_receipt(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    instance = tmp_path / "instance"
    monkeypatch.setenv("HOOK", "secret")
    with closing((store := Store(tmp_path / "web.sqlite3")).db):
        _install(tmp_path / "checkout", instance, store, "acme/repo", "hmac_sha256", "HOOK", "secret")
        body = b'{ "action": "opened" }\n'
        signature = hmac.new(b"secret", body, hashlib.sha256).hexdigest()
        headers = {
            "X-Forgejo-Signature": signature,
            "X-Gitea-Signature": signature,
            "X-Hub-Signature-256": f"sha256={signature}",
        }
        route = "/api/webhooks/acme/repo/notice"
        with _console(instance, store) as client:
            for invalid in (
                headers | {"X-Gitea-Signature": "0" * 64},
                headers | {"X-Hub-Signature-256": signature},
            ):
                assert client.post(route, content=body, headers=invalid).status_code == 401
            assert not _events(store, "acme/repo")
            accepted = client.post(route, content=body, headers=headers)
            assert accepted.status_code == 202
        with closing((reader := Store(tmp_path / "web.sqlite3", migrate=False)).db):
            [receipt] = _events(reader, "acme/repo")
            assert (receipt.id, receipt.payload) == (accepted.json()["event_id"], body)


def test_webhook_lookup_joins_only_local_edges_and_checks_forge_before_selecting() -> None:
    project = "acme/repo"

    def target(forge: str) -> dict:
        return {
            "name": "receiver",
            "attr": {"repo": {"kind": "git_repo", "repo": project, "forge": forge}},
            "implementation": "receive",
        }

    def deployment(name: str, forge: str, secret: str) -> dict:
        return {
            "name": name,
            "flows": [target(forge)],
            "triggers": [
                {
                    "target": "receiver",
                    "on": [],
                    "source": {
                        "kind": "ingress_webhook",
                        "path": f"/api/webhooks/{project}/notice",
                        "name": "notice",
                        "verify": "bearer",
                        "secret_ref": f"<SECRET:env:{secret}>",
                    },
                },
            ],
        }

    first = deployment("first", "https://other.test", "OTHER")
    intended = deployment("intended", FORGE + "/", "INTENDED")
    later = deployment("later", FORGE, "LATER")
    stored = Bundle({"flowsets": [first, intended, later]})
    bound, selected = find_webhook(stored, project=project, forge=FORGE, name="notice")
    assert (bound.credential, bound.manifest_id, selected) == ("env:INTENDED", stored.manifest_id, target(FORGE + "/"))
    assert find_webhook(stored, project=project, forge=FORGE, name="unknown") is None

    dangling = Bundle({"flowsets": [intended | {"flows": []}, later]})
    with pytest.raises(KeyError, match="receiver"):
        find_webhook(dangling, project=project, forge=FORGE, name="notice")


@_MONOREPO
def test_source_stormfile_binds_forgejo_without_provisioning_the_web_secret(tmp_path: Path) -> None:
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    bundle = build_stormfile(root / ".firestorm" / "Stormfile")
    bound, target = find_webhook(bundle, project="arrdem/source", forge="https://git.tirefireind.us", name="forgejo")
    assert target["implementation"]["kind"] == "graph_ref"
    assert (bound.verify, bound.credential) == ("hmac_sha256", "env:FIRESTORM_WEBHOOK_SECRET_ARRDEM_SOURCE")
    with pytest.raises(BundleError, match="no FIRESTORM_AUTHOR_TOKEN"):
        install(bundle, tmp_path, environ={})
    assert install(bundle, tmp_path, environ={"FIRESTORM_AUTHOR_TOKEN": "author", "FIRESTORM_REVIEWER_TOKEN": "review"})


@_MONOREPO
@pytest.mark.parametrize(
    ("stormfile", "review", "count"),
    [
        (".firestorm/Stormfile", "source-review", 6),
        ("projects/firestorm/storms/full.Stormfile", "widget-review", 6),
        ("projects/firestorm/storms/review.Stormfile", "widget-review", 1),
    ],
)
def test_running_stormfile_declares_topology_without_inferring_ingress_authority(stormfile, review, count) -> None:
    root = Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]
    bundle = build_stormfile(root / stormfile)
    topology = analyze_bundle(bundle)
    assert len(topology.targets) == count
    doc = topology.document()["targets"]
    assert doc[review]["triggers"][0]["source"]["kind"] == "forgejo_pulls"
    assert doc[review]["unknown"] == "native review semantics unknown"
    assert any(slot["path"] == ["decisions", "turn"] and slot["graph"] for slot in doc[review]["slots"])
    if count > 1:
        targets = {target["rule"]: target for group in bundle.iter_deployments() for target in group.targets}
        tasks = targets["mend_minion"]
        assert tasks["inputs"]["mender"] == tasks["inputs"]["finisher"]
        assert targets["prime"]["roles"]["finisher"] == ["minion_ref", "finisher"]
        mender, finisher = (tasks["attr"][key] for key in ("mender", "finisher"))
        for actor, model in ((mender, "gpt-6.2-sol"), (finisher, "gpt-6.1-terra")):
            settings = actor["model"]
            assert (actor["role"], settings["provider"], settings["model"], settings["thinking"], settings["tier"]) == (
                "mender", "openai", model, "high", "workhorse",
            )
        assert all(mender[key] == finisher[key] for key in ("template", "budget", "timeouts"))
        ingress = doc["forgejo-events"]
        assert ingress["triggers"][0]["source"]["kind"] == "ingress_webhook"
        assert "secret_ref" not in ingress["triggers"][0]["source"]
        assert not ingress["references"]  # A watch name in attrs is not a declared target Ref.
        assert set(topology.reaches("forgejo-events")) == {"forgejo-events"}
        [slot] = ingress["slots"]
        assert slot["path"] == ["implementation"]
        requirements = slot["graph"]["requirements"]
        assert requirements.keys() == {"ingress_trigger_watch", "ingress_wake_pr_owner"}
        assert {req["grant"] for req in requirements.values()} == {"queue_ingress_hint"}


def _stock_stormfile(project: str) -> str:
    return (
        _stormfile(project, "hmac_sha256", "HOOK", ref=FORGEJO_GRAPH)
        .replace('"repo": attr.repo()', '"repo": attr.repo(), "watch": attr.string()')
        .replace("repo = repo)", 'repo = repo, watch = "review")')
    )


@pytest.mark.parametrize(
    ("event", "data", "pr", "wake_kind", "normalized_event"),
    [
        ("pull_request_approved", {"number": 17}, 17, None, "pull_request_review"),
        ("pull_request_rejected", {"number": 17}, 17, "changes_requested", "pull_request_review"),
        (
            "pull_request",
            {"number": 17, "action": "closed", "pull_request": {"merged": True}},
            17,
            "merged",
            "pull_request",
        ),
        (
            "pull_request",
            {"number": 17, "action": "closed", "pull_request": {"merged": False}},
            17,
            "closed",
            "pull_request",
        ),
        (
            "workflow_job_failure",
            {"run": {"event": "pull_request", "prettyref": "#17"}},
            17,
            "ci_failure",
            "action_run_job",
        ),
        (
            "workflow_run_failure",
            {"run": {"event": "pull_request", "prettyref": "#17"}},
            17,
            "ci_failure",
            "workflow_run",
        ),
        (
            "action_run_failure",
            {"run": {"event": "pull_request", "prettyref": "#17"}},
            17,
            "ci_failure",
            "workflow_run",
        ),
        ("workflow_run_success", {"run": {"event": "push", "prettyref": "#17"}}, None, None, "workflow_run"),
        ("status", {"context": "actions/test", "state": "failure"}, None, "ci_failure", "status"),
        ("check_run", {"check_run": {"pull_requests": [{"number": 1}, {"number": 2}]}}, None, None, "check_run"),
        ("status", {"context": "firestorm/ready", "state": "failure"}, None, "Firestorm projection", None),
        (
            "push",
            {"repository": {"full_name": "acme/repo", "html_url": "https://other.test/acme/repo"}},
            None,
            "signed repository does not match the bound project",
            None,
        ),
        ("ping", {}, None, "unsupported event", None),
    ],
)
def test_pinned_forgejo_policy_uses_native_wire_events(
    tmp_path, monkeypatch, event, data, pr, wake_kind, normalized_event
):
    project, instance = "acme/repo", tmp_path / "instance"
    repo = {"full_name": project, "html_url": f"{FORGE}/{project}"}
    raw = {**data, "run": {**data["run"], "repository": repo}} if "run" in data else {"repository": repo, **data}
    root = tmp_path / "checkout"
    _commit_project(root, f"{FORGE}/{project}.git", _stock_stormfile(project))
    monkeypatch.delenv("HOOK", raising=False)
    with closing((store := Store(tmp_path / "web.sqlite3")).db):
        registered = store.add_project(path=str(root), stormfile_path="Stormfile")
        # Reconciliation pins a reference, even before the operator provisions its secret.
        outcome = reconcile_project_stormfile(registered, instance, web_store=store, environ={})
        assert outcome["status"] == "installed", outcome.get("error")
        store.register_bundle_job("review", "Review", f"forgejo:{project}", project=project, forge=FORGE)
        body = json.dumps(raw).encode()
        headers = {"X-Gitea-Event": event, "X-Gitea-Signature": hmac.new(b"secret", body, hashlib.sha256).hexdigest()}
        with _console(instance, store) as client:
            path = f"/api/webhooks/{project}/notice"
            assert client.post(path, content=body, headers=headers).status_code == 503
            monkeypatch.setenv("HOOK", "secret")
            assert client.post(path, content=body, headers={"X-Gitea-Event": event}).status_code == 401
            assert client.post(path, content=body, headers=headers).status_code == 202
        [receipt] = _events(store, project)
        assert json.loads(receipt.headers_json) == {"x-gitea-event": event}
        assert (instance / "dispatch.wake").is_file()
        assert not store.take_watch_triggers("review")  # Neither policy nor dispatch runs in HTTP ingress.
        (instance / "dispatch.wake").unlink()
        service = WebhookService(store, instance)
        assert service.run_once() == [{"ingress_event": receipt.id, "status": "completed"}]
        completion = json.loads(_events(store, project)[0].result_json)
        if normalized_event is None:
            assert completion == {"ignored": wake_kind}
            assert not store.take_watch_triggers("review")
            assert not (instance / "dispatch.wake").exists()
        else:
            [trigger] = store.take_watch_triggers("review")
            assert (trigger["source"], trigger["retry"]) == ("ingress:notice", [pr] if pr else [])
            assert completion == {"event": normalized_event, "pr": pr, "wake": wake_kind}
            assert trigger["reason"] == (f"Verify PR status: {wake_kind}" if wake_kind else "Project webhook")
            assert (instance / "dispatch.wake").is_file()
        assert service.run_once() == []


def _hint_graph(compute: str, *, effect: str = "ingress_wake_pr_owner") -> str:
    return (
        compute
        + f"""
_Dict = storm.provider("dict")
receive = storm.rule(name = "receive", arguments = [_Dict, _Dict], graph = {{
    "run": storm.node(plan, _Dict, handoffs = {{"trigger_watch": "trigger", "wake_pr_owner": "wake"}}),
    "trigger": storm.effect("ingress_trigger_watch"),
    "wake": storm.effect("{effect}"),
}})
"""
    )


@pytest.mark.parametrize("effect", ["spawn_actor", "post"])
def test_webhook_graph_rejects_actor_and_publication_handoffs_at_build(tmp_path, effect):
    project = "acme/repo"
    root = tmp_path / "checkout"
    _commit_project(
        root,
        f"{FORGE}/{project}.git",
        _stormfile(project, "bearer", "HOOK", ref=LOCAL_GRAPH),
        _hint_graph('def plan(event, attrs):\n    return {"completion": {}, "hints": []}\n', effect=effect),
    )
    repo = {
        "kind": "git_repo",
        "name": "repo",
        "repo": project,
        "forge": FORGE,
        "clone": f"{FORGE}/{project}.git",
        "trusted_ref": "trunk",
    }
    with pytest.raises(BundleError, match=f"{effect}: effect requires"):
        build_stormfile(root / "Stormfile", current_repo=repo)


@pytest.mark.parametrize("typed", [False, True])
def test_webhook_effects_cannot_escape_project_or_partially_commit(tmp_path, monkeypatch, typed):
    instance = tmp_path / "instance"
    monkeypatch.setenv("HOOK", "secret")
    project = "acme/repo"
    flow = """
def receive(ctx):
    ctx.actions.trigger_watch("same-repo")
    ctx.actions.wake_pr_owner("other-forge", "ci_failure", pr = 17)
    ctx.actions.done({})
"""
    if typed:
        flow = _hint_graph("""
def plan(event, attrs):
    return {"completion": {}, "hints": [
        {"action": "trigger_watch", "watch": "same-repo", "retry": []},
        {"action": "wake_pr_owner", "watch": "other-forge", "event_kind": "ci_failure", "pr": 17},
    ]}
""")
    with closing((store := Store(tmp_path / "web.sqlite3")).db):
        _install(
            tmp_path / "checkout",
            instance,
            store,
            project,
            "bearer",
            "HOOK",
            "secret",
            implementation=flow,
            ref=LOCAL_GRAPH if typed else COROUTINE,
        )
        for name, forge in (("same-repo", FORGE), ("other-forge", "https://another.test")):
            store.register_bundle_job(name, name, f"forgejo:{project}", project=project, forge=forge)
        with _console(instance, store) as client:
            response = client.post(f"/api/webhooks/{project}/notice", headers={"Authorization": "Bearer secret"})
        assert response.status_code == 202
        assert WebhookService(store, instance).run_once()[0]["status"] == "failed"
        assert "bound project and forge" in _events(store, project)[0].failure
        assert not store.take_watch_triggers("same-repo") and not store.take_watch_triggers("other-forge")


def test_graph_receipt_and_hint_commit_together_after_restart(tmp_path, monkeypatch):
    project = "acme/repo"
    instance, db_path = tmp_path / "instance", tmp_path / "web.sqlite3"
    root = tmp_path / "checkout"
    _commit_project(root, f"{FORGE}/{project}.git", _stock_stormfile(project))
    monkeypatch.setenv("HOOK", "secret")
    with closing((store := Store(db_path)).db):
        registered = store.add_project(path=str(root), stormfile_path="Stormfile")
        outcome = reconcile_project_stormfile(registered, instance, web_store=store, environ={})
        assert outcome["status"] == "installed", outcome
        store.register_bundle_job("review", "Review", f"forgejo:{project}", project=project, forge=FORGE)
        body = json.dumps(
            {"repository": {"full_name": project, "html_url": f"{FORGE}/{project}"}, "number": 17}
        ).encode()
        headers = {
            "X-Forgejo-Event": "pull_request_rejected",
            "X-Forgejo-Signature": hmac.new(b"secret", body, hashlib.sha256).hexdigest(),
        }
        with _console(instance, store) as client:
            accepted = client.post(f"/api/webhooks/{project}/notice", content=body, headers=headers)
        assert accepted.status_code == 202
        event_id = accepted.json()["event_id"]
        (instance / "dispatch.wake").unlink()
        enqueue = store.wq.insert_watch_trigger

        def interrupted(**kwargs):
            enqueue(**kwargs)
            raise sqlite3.OperationalError("interrupted before commit")

        with monkeypatch.context() as m:
            m.setattr(store.wq, "insert_watch_trigger", interrupted)
            with pytest.raises(sqlite3.OperationalError, match="interrupted before commit"):
                WebhookService(store, instance).run_once()
    with closing((store := Store(db_path, migrate=False)).db):
        [pending] = _events(store, project)
        assert (pending.completed_at, pending.result_json, pending.failure) == (None, None, None)
        assert not store.take_watch_triggers("review")
        assert not (instance / "dispatch.wake").exists()
        service = WebhookService(store, instance)
        assert service.run_once() == [{"ingress_event": event_id, "status": "completed"}]
        [completed] = _events(store, project)
        assert completed.manifest_id == outcome["manifest_id"]
        assert json.loads(completed.result_json) == {
            "event": "pull_request_review",
            "pr": 17,
            "wake": "changes_requested",
        }
        assert service.run_once() == []
        [hint] = store.take_watch_triggers("review")
        assert (hint["source"], hint["reason"], hint["retry"]) == (
            "ingress:notice",
            "Verify PR status: changes_requested",
            [17],
        )


@pytest.mark.parametrize(
    ("name", "path", "secret", "verify", "message"),
    [
        ("../notice", "/api/webhooks/acme/repo/notice", 'storm.env_secret("HOOK")', "bearer", "valid name"),
        ("notice", "/other", 'storm.env_secret("HOOK")', "bearer", "source path"),
        ("notice", "/api/webhooks/acme/repo/notice", '"plaintext"', "bearer", "must be a secret"),
        ("notice", "/api/webhooks/acme/repo/notice", 'storm.env_secret("HOOK")', "auto", "must verify"),
    ],
)
def test_invalid_webhook_declarations_fail_bundle_build(
    tmp_path: Path,
    name: str,
    path: str,
    secret: str,
    verify: str,
    message: str,
) -> None:
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(
        f"HOOK = source.webhook(name={name!r}, path={path!r}, secret_ref={secret}, verify={verify!r})\n"
        'storm.apply([storm.flowset(name="empty", flows=[])])\n'
    )
    with pytest.raises(BundleError, match=message):
        build_stormfile(stormfile)


def test_ingress_log_reopens_with_raw_bytes_and_scoped_cursors(tmp_path: Path) -> None:
    db_path = tmp_path / "web.sqlite3"
    mine = {"project": "alice/repo", "forge": "https://forge.example", "source": "notice"}
    payload = b"\xff raw payload\x00"
    with closing((writer := Store(db_path)).db):
        first = writer.record_ingress_event(**mine, manifest_id="sha256:one", payload=b"first")
        writer.record_ingress_event(**(mine | {"project": "bob/repo"}), manifest_id="sha256:two", payload=b"other")
        writer.record_ingress_event(
            **(mine | {"forge": "https://other.example"}),
            manifest_id="sha256:three",
            payload=b"other forge",
        )
        last = writer.record_ingress_event(**mine, manifest_id="sha256:four", payload=payload)
    with closing((reader := Store(db_path)).db):
        [event] = reader.q.ingress_events_after(**mine, after_id=first, batch_size=10).fetchall()
        assert (event.id, event.manifest_id, event.payload) == (last, "sha256:four", payload)


def test_only_committed_receipts_wake_dispatcher(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "web.sqlite3"
    scope = {"project": "acme/repo", "forge": "https://forge.example", "source": "notice"}
    binding = WebhookBinding(**scope, manifest_id="sha256:test", credential="env:HOOK", verify="bearer")
    monkeypatch.setenv("HOOK", "secret")
    writer = Store(db_path)

    async def endpoint(request: Request) -> JSONResponse:
        return await webhook.accept(request, writer, tmp_path, binding)

    client = TestClient(Starlette(routes=[Route("/notice", endpoint, methods=["POST"])]))
    wakes = []

    def wake(instance: Path) -> None:
        assert instance == tmp_path
        reader = Store(db_path, migrate=False)
        with closing(reader.db):
            [row] = reader.q.ingress_events_after(**scope, after_id=0, batch_size=10).fetchall()
        assert row.payload == b"exact payload"
        wakes.append(row.id)

    def fail_write(**_: object) -> int:
        raise sqlite3.OperationalError("simulated commit failure")

    monkeypatch.setattr(commands, "wake_dispatcher", wake)
    headers = {"Authorization": "Bearer secret"}
    with closing(writer.db):
        with monkeypatch.context() as m:
            m.setattr(writer, "record_ingress_event", fail_write)
            assert client.post("/notice", content=b"not committed", headers=headers).status_code == 503
            assert not wakes
        assert client.post("/notice", content=b"x" * (webhook.MAX_BODY_BYTES + 1), headers=headers).status_code == 413
        assert not wakes
        response = client.post("/notice", content=b"exact payload", headers=headers)
        assert response.status_code == 202
        assert wakes == [response.json()["event_id"]]


def test_trigger_needs_same_project_and_no_second_schedule(tmp_path: Path) -> None:
    source = tmp_path / "Stormfile"
    (tmp_path / "receive.star").write_text(FLOW)
    repo = {
        "kind": "git_repo",
        "name": "repo",
        "repo": "acme/repo",
        "forge": FORGE,
        "clone": f"{FORGE}/acme/repo.git",
        "trusted_ref": "trunk",
    }
    source.write_text(_stormfile("acme/repo", "bearer", "HOOK").replace("/acme/repo/notice", "/evil/repo/notice"))
    with pytest.raises(BundleError, match="must name the target's repository"):
        build_stormfile(source, current_repo=repo)
    source.write_text(_stormfile("acme/repo", "bearer", "HOOK", on=", on = storm.timer(duration.minutes(1))"))
    with pytest.raises(BundleError, match="omit on"):
        build_stormfile(source, current_repo=repo)


def test_project_isolation_and_starlark_delivery_across_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path, instance = tmp_path / "state.sqlite3", tmp_path / "instance"
    alpha, beta = tmp_path / "alpha", tmp_path / "beta"
    monkeypatch.setenv("HOOK_ALPHA", "secret-alpha")
    monkeypatch.setenv("HOOK_BETA", "secret-beta")
    monkeypatch.setenv("FIRESTORM_WATCH_SECRET", "global-secret")
    writer = Store(path)
    with closing(writer.db):
        manifest_alpha = _install(alpha, instance, writer, "alice/shared", "hmac_sha256", "HOOK_ALPHA", "secret-alpha")
        manifest_beta = _install(beta, instance, writer, "bob/shared", "bearer", "HOOK_BETA", "secret-beta")
        client = _console(instance, writer)
        left, right = "/api/webhooks/alice/shared/notice", "/api/webhooks/bob/shared/notice"
        body = b'{ "kind": "starlark_struct", "fields": {"value": "from alpha"} }\n'
        signature = hmac.new(b"secret-alpha", body, hashlib.sha256).hexdigest()
        auth_alpha = {"X-Hub-Signature-256": f"sha256={signature}"}
        auth_beta = {"Authorization": "Bearer secret-beta"}
        assert client.post(left, content=body, headers=auth_beta).status_code == 401
        assert client.post(left, content=body.rstrip(), headers=auth_alpha).status_code == 401
        assert client.post(right, content=body, headers=auth_alpha).status_code == 401
        assert client.post(right, headers={"Authorization": "Bearer global-secret"}).status_code == 401
        assert client.post("/api/webhooks/unknown/shared/notice", headers=auth_beta).status_code == 404
        assert client.post("/api/webhooks/alice/shared/not-declared", headers=auth_alpha).status_code == 404
        assert not (instance / "dispatch.wake").exists()
        assert not _events(writer, "alice/shared") and not _events(writer, "bob/shared")

        # Even a stale reconcile snapshot with the same project name cannot authenticate on another forge.
        _git(alpha, "remote", "set-url", "origin", "https://other.test/alice/shared.git")
        assert client.post(left, content=body, headers=auth_alpha).status_code == 404
        _git(alpha, "remote", "set-url", "origin", f"{FORGE}/alice/shared.git")

        accepted = client.post(left, content=body, headers=auth_alpha)
        assert accepted.status_code == 202
        alpha_id = accepted.json()["event_id"]
        assert (instance / "dispatch.wake").is_file()
        beta_body = b"\xff\x00"
        accepted = client.post(right, content=beta_body, headers=auth_beta)
        assert accepted.status_code == 202
        beta_id = accepted.json()["event_id"]
        assert _events(writer, "alice/shared")[0].payload == body
        assert _events(writer, "bob/shared")[0].payload == beta_body
        writer.update_project_stormfile(path=str(alpha), stormfile_path="")
        assert client.post(left, content=body, headers=auth_alpha).status_code == 404
    # Lose the wake hint and reopen the database before delivering. Accepted events retain their pinned policy.
    (instance / "dispatch.wake").unlink()
    reader = Store(path, migrate=False)
    with closing(reader.db):
        assert WebhookService(reader, instance).run_once() == [
            {"ingress_event": alpha_id, "status": "completed"},
            {"ingress_event": beta_id, "status": "completed"},
        ]
        for project, event_id, value, manifest in [
            ("alice/shared", alpha_id, "from alpha", manifest_alpha),
            ("bob/shared", beta_id, "/wA=", manifest_beta),
        ]:
            [row] = _events(reader, project)
            assert row.completed_at and row.failure is None
            assert json.loads(row.result_json) == {
                "repo": project,
                "key": str(event_id),
                "kind": "webhook",
                "source": "notice",
                "payload": value,
                "manifest_id": manifest,
            }
    reader = Store(path, migrate=False)
    with closing(reader.db):
        assert WebhookService(reader, instance).run_once() == []


def test_fetch_reconcile_does_not_rebind_policy_from_a_previous_forge(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance = tmp_path / "instance"
    project = "acme/repo"
    old_forge, new_forge = FORGE, "https://other.test"
    old_origin, new_origin = (f"{forge}/{project}.git" for forge in (old_forge, new_forge))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    for origin, remote in [(old_origin, "old.git"), (new_origin, "new.git")]:
        _git(tmp_path, "config", "--global", f"url.{tmp_path / remote}.insteadOf", origin)
    secrets = {"OLD_HOOK": "old-secret", "NEW_HOOK": "new-secret"}
    for env, secret in secrets.items():
        monkeypatch.setenv(env, secret)
    host = tmp_path / "checkout"
    _commit_project(host, old_origin, _stormfile(project, "bearer", "OLD_HOOK"))
    _git(tmp_path, "clone", "--bare", str(host), str(tmp_path / "old.git"))
    _git(host, "fetch", "origin")

    with closing((store := Store(tmp_path / "web.sqlite3")).db), _console(instance, store) as client:
        store.add_project(path=str(host), stormfile_path="Stormfile")
        [first] = reconcile_projects(store, instance, fetch=True, environ=secrets)
        assert (first["status"], first["source"]) == ("installed", "mirror")
        route = f"/api/webhooks/{project}/notice"
        old_auth = {"Authorization": "Bearer old-secret"}
        new_auth = {"Authorization": "Bearer new-secret"}
        assert client.post(route, headers=old_auth).status_code == 202

        _git(host, "remote", "set-url", "origin", new_origin)
        assert client.post(route, headers=old_auth).status_code == 404
        [unavailable] = reconcile_projects(store, instance, fetch=True, environ=secrets)
        assert unavailable["status"] == "skipped"
        assert client.post(route, headers=old_auth).status_code == 404

        new_checkout = tmp_path / "new-checkout"
        _commit_project(new_checkout, new_origin, _stormfile(project, "bearer", "NEW_HOOK"))
        _git(tmp_path, "clone", "--bare", str(new_checkout), str(tmp_path / "new.git"))
        [second] = reconcile_projects(store, instance, fetch=True, environ=secrets)
        assert (second["status"], second["source"], second["forge"]) == ("installed", "mirror", new_forge)
        assert second["commit"] != first["commit"]
        assert client.post(route, headers=old_auth).status_code == 401
        assert client.post(route, headers=new_auth).status_code == 202


def test_webhook_only_reconcile_and_removal_leave_other_projects_timer_bound(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance = tmp_path / "instance"
    timer_project = "acme/clock"
    timer_scope = f"{FORGE}/{timer_project}:event-receiver"
    clock = tmp_path / "clock"
    timer_stormfile = (
        TARGET
        + """
beat = source.timer("beat", duration.minutes(1), {})
storm.apply([storm.flowset(name = "default", flows = [flow],
                          triggers = [storm.trigger(target = flow, source = beat)])])
"""
    )
    _commit_project(
        clock, f"{FORGE}/{timer_project}.git", timer_stormfile,
        "def tick(event, attrs): return 1\n_D = storm.provider(\"dict\")\n"
        "receive = storm.rule(name=\"receive\", arguments=[_D, _D], graph={\"run\": storm.node(tick, storm.provider(\"int\"))})\n"
    )
    checkout = tmp_path / "webhook"
    monkeypatch.setenv("HOOK", "secret")
    with (
        closing((store := Store(tmp_path / "web.sqlite3")).db),
        closing(DispatchStore(tmp_path / "dispatch.sqlite3").db) as conn,
        _console(instance, store) as client,
    ):
        project = store.add_project(path=str(clock), stormfile_path="Stormfile")
        timer = reconcile_project_stormfile(project, instance)
        assert timer["status"] == "installed", timer
        assert timer["published_flowsets"] == ["default"] and timer["standing_targets"] == []
        pointer = instance / "bundles" / "active" / "default.json"
        original = pointer.read_bytes()
        service = TimerService(conn, instance)
        service.refresh()
        assert service.bindings[timer_scope].manifest_id == timer["manifest_id"]
        assert service.run_once(datetime.fromtimestamp(0, UTC)) == []

        _install(checkout, instance, store, "acme/webhook", "bearer", "HOOK", "secret")
        assert pointer.read_bytes() == original
        service.refresh()
        assert service.run_once(datetime.fromtimestamp(60, UTC)) == [
            {"timer": timer_scope, "source": "beat", "ticks": ["60"]}
        ]
        route = "/api/webhooks/acme/webhook/notice"
        headers = {"Authorization": "Bearer secret"}
        assert client.post(route, headers=headers).status_code == 202

        project = store.update_project_stormfile(path=str(checkout), stormfile_path="")
        assert reconcile_project_stormfile(project, instance)["status"] == "absent"
        assert client.post(route, headers=headers).status_code == 404
        assert pointer.read_bytes() == original
        service.refresh()
        assert service.run_once(datetime.fromtimestamp(120, UTC)) == [
            {"timer": timer_scope, "source": "beat", "ticks": ["120"]}
        ]


def test_rejected_starlark_effect_is_recorded_without_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    instance = tmp_path / "instance"
    monkeypatch.setenv("HOOK", "secret")
    store = Store(tmp_path / "web.sqlite3")
    with closing(store.db):
        _install(
            tmp_path / "checkout",
            instance,
            store,
            "acme/repo",
            "bearer",
            "HOOK",
            "secret",
            implementation='def receive(ctx):\n    ctx.item.post("not allowed")\n',
            ref=COROUTINE,
        )
        accepted = _console(instance, store).post(
            "/api/webhooks/acme/repo/notice", headers={"Authorization": "Bearer secret"}
        )
        assert accepted.status_code == 202
        assert WebhookService(store, instance).run_once() == [
            {"ingress_event": accepted.json()["event_id"], "status": "failed"}
        ]
        [row] = _events(store, "acme/repo")
        assert row.result_json is None and "without actor or publication effects" in row.failure
        assert WebhookService(store, instance).run_once() == []
