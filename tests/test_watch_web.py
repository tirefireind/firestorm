"""The console accepts a critic's verdict and an outside trigger, and reports whose turn it is."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import time
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import httpx
import pytest
from job_fixtures import add_job, review_graph, review_source, seed_graph_job
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse
from starlette.routing import Route

from firestorm import app as app_module
from firestorm import mailbox_view
from firestorm.driver.scheduler import DispatchStore
from firestorm.mailbox import Mailbox
from firestorm.plugins.agent import session_allows
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.ci_diagnostics import RunnerDiagnostics
from firestorm.watch.web import trigger_authorized, watch_routes

NOW = datetime(2026, 11, 22, 12, tzinfo=timezone.utc)
HEAD = "a" * 40


def call(
    route,
    *,
    method: str = "POST",
    body: dict | bytes | None = None,
    headers: dict[str, str] | None = None,
    path_params: dict[str, str] | None = None,
):
    raw = body if isinstance(body, bytes) else json.dumps(body or {}).encode()
    sent = False

    async def receive() -> dict:
        nonlocal sent
        if sent:
            return {"type": "http.disconnect"}
        sent = True
        return {"type": "http.request", "body": raw, "more_body": False}

    scope = {
        "type": "http",
        "method": method,
        "path": "/",
        "query_string": b"",
        "headers": [(key.lower().encode(), value.encode()) for key, value in (headers or {}).items()],
        "path_params": path_params or {},
    }
    response = asyncio.run(route.endpoint(Request(scope, receive)))
    return response.status_code, (
        json.loads(response.body) if isinstance(response, JSONResponse) else response.body.decode()
    )


@pytest.fixture
def console(tmp_path: Path):
    web = Store(tmp_path / "web.sqlite3")
    add_job(web, "cl-review", "Contact Light review", "forgejo:contact-light/source")
    add_job(web, "pr1089", "PR 1089", "tattle:pr1089", dispatch_managed=True)
    emitted = []

    async def emit(session_id: str, kind: str, **payload) -> None:
        emitted.append((session_id, kind, payload))

    def agent_session(_request, activation_id, grant):
        session = web.console_session(activation_id)
        if not session or not session_allows(session["session_class"], session["status"], grant):
            return None, JSONResponse({"error": "activation is not a live permitted agent session"}, status_code=409)
        return session, None

    def render(name: str, **context) -> HTMLResponse:
        return HTMLResponse(f"{name}:{sorted(context)}")

    dispatch_path = tmp_path / "dispatch.sqlite3"
    DispatchStore(dispatch_path).db.close()
    runtime = SimpleNamespace(store=web, driver_path=dispatch_path, emit=emit, _replay_runner_journal=lambda _: None)
    routes = {route.path: route for route in watch_routes(lambda: runtime, agent_session, render)}
    return SimpleNamespace(web=web, routes=routes, emitted=emitted, tmp_path=tmp_path, runtime=runtime)


@pytest.fixture(params=["pr-review", "repair"])
def result_intake(console, monkeypatch, request):
    kind = request.param
    if kind == "pr-review":
        role, task_ref = "critic", f"pr:7@{HEAD}"
        payload = {"pr": 7, "head_sha": HEAD, "verdict": "approve", "body": "Looks right.", "checks": []}
        record = console.web.record_pr_review
    else:
        role, task_ref = "mender", f"span:14@{HEAD}"
        payload = {"span": 14, "outcome": "no_fix", "root_cause": "No actionable defect found.", "evidence": []}
        record = console.web.record_repair
    console.web.register_activation(
        activation_id="result-head", job_id="cl-review", role=role, task_ref=task_ref, tasking="Assigned work"
    )
    console.runtime.runner_root = console.tmp_path
    token = console.tmp_path / "result-head" / "activation.token"
    token.parent.mkdir()
    token.write_text("result-token\n")
    monkeypatch.setattr(app_module, "runtime", console.runtime, raising=False)
    route = next(route for route in app_module.app.routes if route.path == f"/api/agent/{kind}")
    submission = dict(activation_id="result-head", command_id="result-1", summary="Work complete.", **payload)

    def submit(*, authorized=True):
        body = {key: value for key, value in submission.items() if key != "command_id"}
        return call(
            route,
            body={**body, "idempotency_key": submission["command_id"]},
            headers={"Authorization": "Bearer result-token"} if authorized else {},
        )

    return kind, role, record, submission, submit


@pytest.mark.parametrize("invalid", ["wrong class", "unknown class", "archived", "unknown"])
def test_result_requires_a_live_permitted_class_at_both_boundaries(console, result_intake, invalid):
    _, role, record, submission, submit = result_intake
    diagnostic = {"error": "activation is not a live permitted agent session"}
    assert submit(authorized=False) == (401, {"error": "activation credentials rejected"})
    if invalid.endswith("class"):
        # Bypass registration to model an older or inconsistent persisted class without changing the assignment.
        session_class = "implementer" if invalid == "wrong class" else "unrecognized"
        console.web.db.execute("UPDATE agent_session SET session_class = ? WHERE id = 'result-head'", (session_class,))
    else:
        console.web.set_session_status("result-head", invalid)
    assert submit() == (409, diagnostic)
    with pytest.raises(ValueError, match=rf"^{role} activation is not live$"):
        record(**submission)
    assert console.web.activation_result(submission["activation_id"], role) is None
    assert not console.emitted


def test_result_rechecks_liveness_after_bridge_admission(console, result_intake, monkeypatch):
    _, role, record, submission, submit = result_intake

    def archive_then_record(**fields):
        # A second connection settles the activation after the bridge read but before intake.
        other = Store(console.web.path)
        with closing(other.db):
            other.set_session_status(submission["activation_id"], "archived")
        return record(**fields)

    monkeypatch.setattr(console.web, record.__name__, archive_then_record)
    assert submit() == (409, {"error": f"{role} activation is not live"})
    assert console.web.activation_result(submission["activation_id"], role) is None
    assert not console.emitted


def test_stored_result_replays_after_archival_but_bridge_still_requires_liveness(console, result_intake):
    kind, _, record, submission, submit = result_intake
    status, response = submit()
    assert status == 200 and response["duplicate"] is False
    if kind == "pr-review":
        # Historical reviews hashed the payload before max_severity was added to it.
        payload = {key: value for key, value in submission.items() if key != "command_id"} | {"ci_unrelated": []}
        legacy_digest = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        console.web.db.execute(
            "UPDATE pr_review_submission SET payload_hash = ? WHERE command_id = ?",
            (legacy_digest, submission["command_id"]),
        )
    console.web.set_session_status(submission["activation_id"], "archived")
    assert submit() == (409, {"error": "activation is not a live permitted agent session"})
    assert response.pop("ok") is True
    assert record(**submission) == {**response, "duplicate": True}
    with pytest.raises(ValueError, match="reused with different content"):
        record(**(submission | {"summary": "Different result."}))
    assert len(console.emitted) == 1


def test_ci_diagnostics_is_scoped_to_the_activations_repository_and_exact_forgejo_tasks(console, monkeypatch):
    class Forge:
        repo = "contact-light/source"
        base_url = "https://forge.example"

        def actions_jobs(self, run):
            assert run == 7026
            return [
                {"id": 35, "task_id": 70, "runs_on": ["warm"], "status": "failure"},
                {"id": 36, "task_id": 71, "runs_on": ["other"], "status": "success"},
            ]

    diagnostic = RunnerDiagnostics(
        Forge(),
        namespace="ci",
        pods=["runner-0", "runner-1"],
        container="runner",
        context="core",
        reader="ci-reader",
        runner_label="warm",
    )
    console.runtime.ci_diagnostics = diagnostic
    outcomes = [
        '2026-11-28T07:44:20Z time="anything" level=info msg="task 70 repo is o/unrelated private text"',
        '2026-11-28T07:44:21Z time="anything" level=info msg="task 70 repo is contact-light/source private text"',
        '2026-11-28T07:44:22Z time="anything" level=info msg="task 71 repo is contact-light/source private text"',
    ]
    monkeypatch.setattr(diagnostic, "_read_log", lambda pod: (pod, "\n".join(outcomes) if pod == "runner-0" else None))
    console.web.register_activation(
        activation_id="cr-1", job_id="cl-review", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    add_job(console.web, "other", "Other review", "forgejo:org/other")
    console.web.register_activation(
        activation_id="cr-2", job_id="other", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    console.web.register_bundle_job(
        "other-forge",
        "Other forge",
        "forgejo:contact-light/source",
        project="contact-light/source",
        forge="https://other.example",
    )
    console.web.register_activation(
        activation_id="cr-3", job_id="other-forge", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    route = console.routes["/api/agent/ci-diagnostics"]
    assert call(route, body={"activation_id": "cr-2", "run": 7026})[0] == 403
    assert call(route, body={"activation_id": "cr-3", "run": 7026})[0] == 403
    assert call(route, body={"activation_id": "cr-1", "run": True})[0] == 400
    assert call(route, body={"activation_id": "cr-1", "run": 7026, "pod": "anything"})[0] == 400
    code, response = call(route, body={"activation_id": "cr-1", "run": 7026})
    assert code == 200
    result = response["result"]
    assert result["unavailable_pods"] == ["runner-1"]
    assert result["jobs"][0]["assignments"] == [{"pod": "runner-0", "recorded_at": "2026-11-28T07:44:21Z"}]
    assert result["jobs"][1]["assignments"] == []
    assert "private text" not in json.dumps(result)


def test_a_critic_verdict_is_saved_once_and_announced_in_its_session(console) -> None:
    console.web.register_activation(
        activation_id="cr-1", job_id="cl-review", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    body = {
        "activation_id": "cr-1",
        "idempotency_key": "call-1",
        "pr": 7,
        "head_sha": HEAD,
        "verdict": "approve",
        "body": "Looks right.",
        "summary": "Clean.",
        "checks": ["bazel test //x"],
    }
    route = console.routes["/api/agent/pr-review"]
    assert call(route, body=body) == (
        200,
        {"ok": True, "command_id": "call-1", "verdict": "approve", "duplicate": False},
    )
    assert call(route, body=body)[1]["duplicate"] is True
    assert [(kind, payload["verdict"]) for _id, kind, payload in console.emitted] == [("pr_review_recorded", "approve")]
    assert console.web.pr_review_for_activation("cr-1")["checks"] == ["bazel test //x"]
    assert console.web.activation_result("cr-1", "critic") == {
        "state": "approve",
        "summary": "Clean.",
        "detail": {"pr": 7, "head_sha": HEAD},
    }
    assert call(route, body={**body, "idempotency_key": "call-2", "verdict": "bogus"})[0] == 409
    assert console.web.pr_review_for_activation("cr-1")["ci_unrelated"] == []


def test_a_critic_may_name_ci_failures_it_could_not_tie_to_the_change(console) -> None:
    console.web.register_activation(
        activation_id="cr-2", job_id="cl-review", role="critic", task_ref=f"pr:8@{HEAD}", tasking="Review #8"
    )
    body = {
        "activation_id": "cr-2",
        "idempotency_key": "call-9",
        "pr": 8,
        "head_sha": HEAD,
        "verdict": "approve",
        "body": "Looks right.",
        "summary": "Clean.",
        "checks": [],
        "ci_unrelated": ["//packages/game:test_halden_ship"],
    }
    route = console.routes["/api/agent/pr-review"]
    assert call(route, body={**body, "ci_unrelated": "all of them"})[0] == 409
    assert call(route, body=body)[0] == 200
    assert console.web.pr_review_for_activation("cr-2")["ci_unrelated"] == ["//packages/game:test_halden_ship"]
    assert console.emitted[-1][2]["ci_unrelated"] == ["//packages/game:test_halden_ship"]


@pytest.mark.parametrize("verdict", ["approve", "request_changes", None])
def test_standalone_report_is_rejected_without_consuming_the_verdict(console, verdict) -> None:
    console.web.register_activation(
        activation_id="cr-standalone", job_id="cl-review", role="critic", task_ref=f"pr:8@{HEAD}", tasking="Review #8"
    )
    body = {
        "activation_id": "cr-standalone",
        "idempotency_key": "review-8",
        "pr": 8,
        "head_sha": HEAD,
        "report": {"schema_version": 1, "findings": []},
        **({"verdict": verdict, "body": "Review text", "summary": "Reviewed."} if verdict else {}),
    }
    route = console.routes["/api/agent/pr-review"]
    status, response = call(route, body=body)
    assert status == 409 and "standalone" in response["error"]
    assert console.web.pr_review_for_activation("cr-standalone") is None
    assert console.emitted == []
    del body["report"]
    body.update(verdict=verdict or "approve", body="Review text", summary="Reviewed.")
    assert call(route, body=body)[1]["verdict"] == body["verdict"]


def test_a_structured_review_report_is_validated_and_recorded_idempotently(console) -> None:
    console.web.register_activation(
        activation_id="cr-report", job_id="cl-review", role="critic", task_ref=f"pr:8@{HEAD}", tasking="Review #8"
    )
    dispatch = DispatchStore(console.runtime.driver_path)
    with closing(dispatch.db), dispatch.db:
        dispatch.watches.q.insert_review_run_future(
            run_id="run-8", future_key="lens", request_hash="pinned", activation_id="cr-report"
        )
    body = {
        "activation_id": "cr-report",
        "idempotency_key": "report-8",
        "pr": 8,
        "head_sha": HEAD,
        "report": {"schema_version": 1, "findings": []},
    }
    route = console.routes["/api/agent/pr-review"]
    standalone = {key: value for key, value in body.items() if key != "report"}
    standalone.update(verdict="approve", body="Review text", summary="Reviewed.")
    assert call(route, body=standalone)[0] == 409
    assert call(route, body={**body, "verdict": "approve"})[0] == 409
    assert call(route, body={**body, "report": {**body["report"], "schema_version": 3}})[0] == 409
    # An actor cannot opt its assignment into another report version, even by
    # supplying the host's option as an extra member of the transport envelope.
    status, error = call(
        route, body={**body, "report": {"schema_version": 2, "findings": []}, "expected_report_version": 2},
    )
    assert status == 409
    assert "not enabled" in error["error"]
    assert console.web.pr_review_for_activation("cr-report") is None
    assert not console.emitted
    assert call(route, body={**body, "head_sha": "b" * 40})[0] == 409
    assert call(route, body=body)[0] == 200
    assert call(route, body=body)[1]["duplicate"]
    recorded = console.web.pr_review_for_activation("cr-report")
    assert recorded["verdict"] == "no_verdict"
    assert recorded["report"] == {"checks": [], "limitations": [], **body["report"]}


def test_review_intake_retries_if_the_configured_dispatch_db_is_unavailable(console) -> None:
    console.web.register_activation(
        activation_id="cr-1", job_id="cl-review", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    console.runtime.driver_path = console.runtime.driver_path.with_name("missing.sqlite3")
    status, _ = call(
        console.routes["/api/agent/pr-review"],
        body={
            "activation_id": "cr-1",
            "idempotency_key": "call-1",
            "pr": 7,
            "head_sha": HEAD,
            "verdict": "approve",
            "body": "Looks right.",
            "summary": "Clean.",
        },
    )
    assert status == 503
    assert console.web.pr_review_for_activation("cr-1") is None


def test_a_menders_outcome_is_saved_once_and_only_from_a_mender(console) -> None:
    add_job(console.web, "cl-mend", "Mend", "midden:contact-light/source")
    console.web.register_activation(
        activation_id="mn-1", job_id="cl-mend", role="mender", task_ref=f"span:14@{HEAD}", tasking="Repair //x:y"
    )
    console.web.register_activation(
        activation_id="cr-9", job_id="cl-review", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    body = {
        "activation_id": "mn-1",
        "idempotency_key": "call-1",
        "span": 14,
        "outcome": "pull_request",
        "pr": 1301,
        "summary": "Armed the timer first.",
        "root_cause": "The test read it a frame early.",
        "evidence": ["bazel test //x:y --runs_per_test=20 -> 20 passed"],
    }
    route = console.routes["/api/agent/repair"]
    # A critic cannot answer for a mender, and an outcome without its pull request is refused.
    assert call(route, body={**body, "activation_id": "cr-9"})[0] == 409
    assert call(route, body={key: value for key, value in body.items() if key != "pr"})[0] == 409
    assert call(route, body=body) == (
        200,
        {"ok": True, "command_id": "call-1", "outcome": "pull_request", "duplicate": False},
    )
    assert call(route, body=body)[1]["duplicate"] is True
    assert [(kind, payload["outcome"], payload["pr"]) for _id, kind, payload in console.emitted] == [
        ("repair_recorded", "pull_request", 1301)
    ]
    assert console.web.repair_for_activation("mn-1")["evidence"] == body["evidence"]
    # The mending job's watch page and trigger are served like the review job's.
    assert (
        call(
            console.routes["/api/watches/{watch_id}/trigger"], path_params={"watch_id": "cl-mend"}, body={"retry": [14]}
        )[0]
        == 202
    )


def test_only_a_critic_session_may_submit_a_pull_request_verdict(console) -> None:
    console.web.register_activation(activation_id="w-1", job_id="pr1089", role="mender", task_ref="t", tasking="t")
    status, body = call(
        console.routes["/api/agent/pr-review"],
        body={
            "activation_id": "w-1",
            "idempotency_key": "c",
            "pr": 7,
            "head_sha": HEAD,
            "verdict": "approve",
            "body": "b",
            "summary": "s",
            "checks": [],
        },
    )
    assert (status, console.web.pr_review_for_activation("w-1")) == (409, None)


def test_a_trigger_is_accepted_for_a_watch_only_and_coalesces(console) -> None:
    route = console.routes["/api/watches/{watch_id}/trigger"]
    status, first = call(
        route,
        path_params={"watch_id": "cl-review"},
        body={"reason": "pushed"},
        headers={"X-Forgejo-Event": "pull_request"},
    )
    assert (status, first["coalesced"]) == (202, False)
    wake = console.tmp_path / "dispatch.wake"
    assert wake.is_file()
    wake.unlink()
    status, ordinary = call(route, path_params={"watch_id": "cl-review"})
    assert (status, ordinary["coalesced"]) == (202, False)
    assert ordinary["trigger_id"] != first["trigger_id"]
    assert wake.is_file()
    wake.unlink()
    assert call(route, path_params={"watch_id": "cl-review"})[1] == {
        "ok": True,
        "trigger_id": ordinary["trigger_id"],
        "coalesced": True,
    }
    assert wake.is_file()  # Even a coalesced trigger signals the dispatcher.
    assert call(route, path_params={"watch_id": "pr1089"})[0] == 404
    assert call(route, path_params={"watch_id": "missing"})[0] == 404
    taken = console.web.take_watch_triggers("cl-review")
    assert {row["id"]: (row["source"], row["reason"], row["retry"]) for row in taken} == {
        first["trigger_id"]: ("webhook:pull_request", "pushed", []),
        ordinary["trigger_id"]: ("api", "", []),
    }
    # A caller may name pull requests to retry; a forge webhook's payload cannot.
    assert call(route, path_params={"watch_id": "cl-review"}, body={"retry": [1215, 1211, 1211]})[0] == 202
    assert (
        call(route, path_params={"watch_id": "cl-review"}, body={"retry": [7]}, headers={"X-Forgejo-Event": "push"})[0]
        == 202
    )
    assert {row["source"]: row["retry"] for row in console.web.take_watch_triggers("cl-review")} == {
        "api": [1211, 1215],
        "webhook:push": [],
    }
    assert call(route, path_params={"watch_id": "cl-review"}, body={"retry": "all"})[0] == 400
    assert console.web.take_watch_triggers("cl-review") == []


def test_a_configured_secret_admits_its_bearer_form_or_a_forge_signature(console, monkeypatch) -> None:
    monkeypatch.setenv("FIRESTORM_WATCH_SECRET", "hunter2")
    route = console.routes["/api/watches/{watch_id}/trigger"]
    payload = b'{"action":"synchronized"}'
    signature = hmac.new(b"hunter2", payload, hashlib.sha256).hexdigest()
    assert call(route, path_params={"watch_id": "cl-review"}, body=payload)[0] == 401
    assert (
        call(route, path_params={"watch_id": "cl-review"}, body=payload, headers={"X-Gitea-Signature": "0" * 64})[0]
        == 401
    )
    assert (
        call(route, path_params={"watch_id": "cl-review"}, body=payload, headers={"X-Gitea-Signature": signature})[0]
        == 202
    )
    assert trigger_authorized("hunter2", b"", {"authorization": "Bearer hunter2"})
    assert not trigger_authorized("hunter2", b"", {"authorization": "Bearer hunter"})
    assert trigger_authorized("", b"anything", {})


def test_status_reads_the_dispatchers_view_without_writing_it(console) -> None:
    route = console.routes["/api/watches/{watch_id}"]
    assert call(route, path_params={"watch_id": "cl-review"})[0] == 404  # no dispatcher has run yet
    dispatch = DispatchStore(console.tmp_path / "dispatch.sqlite3")
    dispatch.watches.ensure("cl-review")
    dispatch.watches.replace_observations(
        "cl-review",
        [{"pr": 7, "title": "fix: x", "head_sha": HEAD, "turn": "reviewer", "reason": "ready for review"}],
        NOW,
    )
    dispatch.watches.record_sweep("cl-review", reason="startup", error=None, now=NOW)
    status, body = call(route, path_params={"watch_id": "cl-review"})
    assert status == 200
    assert (body["tracker"], body["watch"]["last_sweep_reason"]) == ("forgejo:contact-light/source", "startup")
    assert [(row["pr"], row["turn"]) for row in body["pulls"]] == [(7, "reviewer")]
    assert call(console.routes["/watches/{watch_id}"], path_params={"watch_id": "cl-review"}) == (
        200,
        "watch.html:['watch']",
    )
    assert call(route, path_params={"watch_id": "pr1089"})[0] == 404


def test_non_apex_prime_reads_only_same_repository_pulls_through_agent_bridge(console, monkeypatch) -> None:
    forge, own_repo = "https://forge.example", "acme/app"
    job = commands.create_supervisor(
        console.web,
        name="reader",
        title="Reader",
        goal="Read review status.",
        project={"forge": forge, "name": own_repo},
    )["job_id"]
    assert not commands.has_cross_job_control(commands.job_settings(console.web, job))
    console.web.register_activation(
        activation_id="prime-reader",
        job_id=job,
        role="supervisor",
        task_ref=f"goal:{job}",
        tasking="Read review status",
    )

    # Use recorded observations, without live Forgejo access.
    monkeypatch.delenv("FIRESTORM_TEST_PULL_READ_TOKEN", raising=False)
    dispatch = DispatchStore(console.runtime.driver_path)
    with closing(dispatch.db):
        for watch, repo in (("own-repo-review", own_repo), ("other-repo-review", "acme/other")):
            source = review_source(
                forge=forge, repo=repo, clone=f"{forge}/{repo}.git", credential="env:FIRESTORM_TEST_PULL_READ_TOKEN"
            )
            seed_graph_job(console.web, watch, watch, f"forgejo:{repo}", review_graph(source, name=watch))
            dispatch.watches.ensure(watch)
            pull = {"pr": 7, "title": f"Fix in {repo}", "head_sha": HEAD, "turn": "reviewer", "reason": "ready"}
            dispatch.watches.replace_observations(watch, [pull], NOW)

    route = console.routes["/api/agent/look"]
    body = {"activation_id": "prime-reader", "what": "pull_request"}
    status, reply = call(route, body={**body, "arguments": {"watch_id": "own-repo-review", "number": 7}})
    assert status == 200, reply
    assert reply["result"]["pr"] == 7
    assert reply["result"]["turn"]["title"] == f"Fix in {own_repo}"
    assert call(route, body={**body, "arguments": {"watch_id": "other-repo-review", "number": 7}}) == (
        403,
        {"error": "this pull request belongs to another repository"},
    )


def test_an_interactive_chat_has_coding_and_apex_control(console, tmp_path: Path) -> None:
    checkout = tmp_path / "chat_repo"
    checkout.mkdir()
    import subprocess

    subprocess.run(["git", "-C", str(checkout), "init", "-q", "-b", "trunk"], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", "ssh://forge/acme/app.git"], check=True)
    console.web.add_project(path=str(checkout))

    made = commands.create_agent(console.web, task="Pair on the adapter.")
    assert made["kind"] == "conversation"
    job = made["job_id"]
    console.web.register_activation(
        activation_id="imp-1", job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Pair on the adapter"
    )
    route = console.routes["/api/agent/look"]
    args = {"activation_id": "imp-1"}
    code, reply = call(route, body={**args, "what": "sessions", "arguments": {"job_id": job}})
    assert code == 200
    assert "imp-1" in json.dumps(reply["result"])
    # Unified coding + Apex chat can inspect overview across the instance.
    assert call(route, body={**args, "what": "overview", "arguments": {}})[0] == 200
    close = console.routes["/api/jobs/{job_id}/conversations/{session_id}/close"]
    assert call(close, path_params={"job_id": "cl-review", "session_id": "imp-1"})[0] == 409
    assert call(close, path_params={"job_id": job, "session_id": "imp-1"})[0] == 200
    assert console.web.job(job)["state"] == "done"


@pytest.mark.timeout(15)
def test_overview_projects_live_scale_history_once_without_blocking_health(console, monkeypatch):
    console.web.register_activation(
        activation_id="overview-reader", job_id="cl-review", role="supervisor", task_ref="goal", tasking="inspect"
    )
    # r207 incident scale: 61,223 events, 115 actors, and 31,634 boundaries on the hottest actor.
    size, hot_boundaries = 61_223, 31_634
    with closing(DispatchStore(console.runtime.driver_path).db) as db:
        Mailbox(db)
        with db:
            db.executemany(
                "INSERT INTO actor_mailbox_activity (session_id, sequence, actor, at, phase) VALUES (?, ?, ?, ?, ?)",
                (
                    (
                        "hot" if i < 31_707 else f"runner-{i % 114}",
                        i,
                        "cl-review" if i < 31_707 else "pr1089" if i % 114 == 0 else f"review-{i % 114}",
                        min(i, hot_boundaries - 1) if i < 31_707 else i,
                        "active" if i % 2 == 0 and not hot_boundaries <= i < 31_707 else "idle",
                    )
                    for i in range(size)
                ),
            )

    async def health(_request):
        return JSONResponse({"ok": True})

    async def exercise():
        app = Starlette(routes=[console.routes["/api/agent/look"], Route("/health", health)])
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = Event()
        measurements = []
        project = mailbox_view.project

        def observed_project(messages, activities, *, now):
            loop.call_soon_threadsafe(started.set)
            before = time.perf_counter()
            view = project(messages, activities, now=now)
            measurements.append((len(activities), time.perf_counter() - before))
            # Hold the response until health has completed, without tying the assertion
            # to a particular scheduler or relying on a sleep to overlap the requests.
            assert release.wait(timeout=5), "overview blocked the event loop"
            return view

        monkeypatch.setattr(mailbox_view, "project", observed_project)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            before = time.perf_counter()
            pending = asyncio.create_task(
                client.post("/api/agent/look", json={"activation_id": "overview-reader", "what": "overview"})
            )
            try:
                await asyncio.wait_for(started.wait(), timeout=5)
                health_before = time.perf_counter()
                response = await client.get("/health")
                health_time = time.perf_counter() - health_before
                assert response.json() == {"ok": True}
                assert not pending.done()
            finally:
                release.set()
                overview = await pending
            overview_time = time.perf_counter() - before
        assert overview.status_code == 200, overview.text
        jobs = {row["id"]: row["mailbox"]["actors"] for row in overview.json()["result"]["jobs"]}
        assert jobs["cl-review"][0]["active_s"] == 15_817  # 0–1, 2–3, …, 31632–31633
        assert jobs["pr1089"][0]["actor"] == "pr1089"
        [(loaded, project_time)] = measurements  # one projection for both jobs
        assert loaded == size
        print(f"live-scale overview={overview_time:.3f}s project={project_time:.3f}s concurrent health={health_time:.4f}s")

    asyncio.run(exercise())


def test_a_queued_conversation_can_attach_detach_and_close_by_its_stable_id(console, tmp_path: Path) -> None:
    checkout = tmp_path / "queue_repo"
    checkout.mkdir()
    import subprocess

    subprocess.run(["git", "-C", str(checkout), "init", "-q", "-b", "trunk"], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", "ssh://forge/acme/app.git"], check=True)
    proj = console.web.add_project(path=str(checkout))

    launch = console.routes["/api/agents"]
    code, started = call(launch, body={"task": "Trace the scheduler", "mode": "investigate"})
    assert code == 200 and started["kind"] == "conversation"
    cid = started["conversation_id"]
    assert started["url"] == f"/conversations/{cid}"
    assert console.web.console_sessions(started["job_id"]) == []
    assert cid not in {job["id"] for job in console.web.jobs()}

    storm = commands.create_supervisor(
        console.web, name="queue", title="Scheduler", goal="Repair admission", project=proj
    )
    other = {
        "name": "different/project",
        "forge": "https://forge",
        "clone": "ssh://forge/different/project.git",
        "trusted_ref": "trunk",
    }
    commands.create_supervisor(console.web, name="other", title="Other", goal="Investigate", project=other)
    resource = console.routes["/api/conversations/{conversation_id}"]
    params = {"conversation_id": cid}
    before = call(resource, method="GET", path_params=params)[1]["conversation"]
    assert before["storm_id"] is None
    for bad_patch in (
        {"storm_id": "sv-other", "title": "Valid, but attachment fails"},
        {"storm_id": storm["job_id"], "title": None},
        {"title": " \t\n "},
        {"title": "Bad\x00title"},
        {"title": "x" * 121},
        {"title_pinned": 1},
        {},
    ):
        assert call(resource, method="PATCH", path_params=params, body=bad_patch)[0] == 409
        assert call(resource, method="GET", path_params=params)[1]["conversation"] == before

    code, renamed = call(resource, method="PATCH", path_params=params, body={"title": "  Trace\n  admission  "})
    assert code == 200 and renamed["conversation"] == {**before, "title": "Trace admission", "title_pinned": True}
    assert console.web.job(started["job_id"])["title"] == "Trace admission"
    code, attached = call(
        resource, method="PATCH", path_params=params, body={"storm_id": storm["job_id"], "title": "Debug queue"}
    )
    assert code == 200 and attached["conversation"] == {
        **renamed["conversation"], "storm_id": storm["job_id"], "title": "Debug queue"
    }
    console.web.take_watch_triggers(started["job_id"])
    code, unpinned = call(resource, method="PATCH", path_params=params, body={"title_pinned": False})
    assert code == 200 and unpinned["conversation"] == {**attached["conversation"], "title_pinned": False}
    assert console.web.take_watch_triggers(started["job_id"]) == []

    code, detached = call(resource, method="PATCH", path_params=params, body={"storm_id": None})
    assert code == 200 and detached["conversation"] == {**before, "title": "Debug queue", "title_pinned": False}
    [trigger] = console.web.take_watch_triggers(started["job_id"])
    assert trigger["source"] == "conversation_detach"
    assert call(resource, method="GET", path_params=params)[1]["conversation"] == detached["conversation"]
    assert call(resource, method="PATCH", path_params={"conversation_id": "unknown"}, body={"title": "New"})[0] == 404

    close = console.routes["/api/conversations/{conversation_id}/close"]
    code, closed = call(close, path_params=params)
    assert code == 200 and closed["conversation"]["state"] == "done"
    assert call(close, path_params=params) == (code, closed)
    assert call(close, path_params={"conversation_id": "unknown"})[0] == 404


def test_compaction_retitles_the_current_conversation_unless_pinned(console, tmp_path: Path) -> None:
    import subprocess

    checkout = tmp_path / "compaction_repo"
    subprocess.run(["git", "init", "-q", "-b", "trunk", str(checkout)], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", "ssh://forge/acme/app.git"], check=True)
    store = console.web
    store.add_project(path=str(checkout))
    owner = commands.create_agent(store, task="Original task")["conversation_id"]
    resource = console.routes["/api/conversations/{conversation_id}"]
    params = {"conversation_id": owner}
    for session in ("old-runner", "current-runner"):
        store.register_activation(
            activation_id=session, job_id=owner, role="implementer", task_ref=f"goal:{owner}", tasking="Original task"
        )
    store.set_session_status("old-runner", "archived")

    def compact(sequence, summary, *, session="current-runner", **extra):
        return store.append_runner_event(
            session,
            {
                "activation_id": session,
                "sequence": sequence,
                "type": "compaction_end",
                "result": {"summary": summary},
                **extra,
            },
        )

    assert compact(1, "Title: Stale title", session="old-runner")
    assert compact(1, "Title: Cancelled title", aborted=True)
    assert compact(2, "unstructured summary without a useful title")
    assert store.conversation(owner)["title"] == "Original task"
    fingerprint = store.sidebar_entries()
    assert compact(3, "## Goal\nOriginal task\n\n## Progress\n### In Progress\n- [ ] Fix sidebar titles")
    assert store.conversation(owner)["title"] == "Fix sidebar titles"
    assert store.sidebar_entries() != fingerprint
    assert not compact(3, "Title: Replayed title")
    assert store.conversation(owner)["title"] == "Fix sidebar titles"

    assert call(resource, method="PATCH", path_params=params, body={"title": "Director's pinned title"})[0] == 200
    fingerprint = store.sidebar_entries()
    assert compact(4, "Title: Cannot override a pin")
    assert store.sidebar_entries() == fingerprint
    assert store.conversation(owner)["title"] == "Director's pinned title"

    assert call(resource, method="PATCH", path_params=params, body={"title_pinned": False})[0] == 200
    assert compact(5, "## Goal\nNew work <draft>\n\n### In Progress\n- None")
    assert store.conversation(owner)["title"] == "New work <draft>"


@pytest.mark.parametrize("kind", ["conversations", "jobs"])
def test_fork_routes_create_detached_chats_and_validate_cutoffs(console, monkeypatch, kind) -> None:
    params = {"conversation_id" if kind == "conversations" else "job_id": "cl-review"}
    if kind == "conversations":
        monkeypatch.setattr(console.web, "conversation", lambda source: {"id": source} if source == "cl-review" else None)
    calls = []

    def fork(store, source, *, at_seq, instance_root):
        assert store is not console.web and store.db is not console.web.db
        assert store.path == console.web.path
        assert store.job(source)["id"] == source
        calls.append((source, at_seq, instance_root))
        return {"conversation_id": "fork", "job_id": "fork", "url": "/conversations/fork"}

    monkeypatch.setattr(commands, "fork_conversation" if kind == "conversations" else "fork_storm", fork)
    route = console.routes[f"/api/{kind}/{{{'conversation_id' if kind == 'conversations' else 'job_id'}}}/fork"]
    code, result = call(route, path_params=params, body={"at_seq": 0})
    assert code == 201 and result["url"] == "/conversations/fork"
    assert calls == [("cl-review", 0, console.tmp_path)]
    assert call(route, path_params=params, body=b"")[0] == 201
    assert calls[-1][1] is None
    for body in ({"at_seq": -1}, {"at_seq": True}, {"at_seq": 1.5}, {"at_seq": "1"}, b"[]", b"{"):
        assert call(route, path_params=params, body=body)[0] == 400
    assert len(calls) == 2
    unknown = {next(iter(params)): "unknown"}
    assert call(route, path_params=unknown)[0] == 404

    def unavailable(*args, **kwargs):
        raise ValueError("historical commit is unavailable")

    monkeypatch.setattr(commands, "fork_conversation" if kind == "conversations" else "fork_storm", unavailable)
    assert call(route, path_params=params)[0] == 409
    console.runtime.driver_path = None
    assert call(route, path_params=params)[0] == 503


def test_replay_route_returns_behavioral_differences_without_applying(console, monkeypatch) -> None:
    from firestorm.bundles import replay

    calls = []
    report = {"counts": {"unchanged": 2, "newly_dispatched": 1, "newly_suppressed": 1, "outcome_changed": 1}}

    def replay_candidate(stormfile, instance, *, since):
        calls.append((stormfile, instance, since))
        return report

    monkeypatch.setattr(replay, "replay_stormfile", replay_candidate)
    route = console.routes["/api/bundles/replay"]
    code, body = call(route, body={"stormfile": "/candidate/Stormfile", "since": "72h"})
    assert code == 200 and body == {"ok": True, "report": report}
    assert calls == [(Path("/candidate/Stormfile"), console.tmp_path, "72h")]
    assert call(route, body={"stormfile": "/candidate/Stormfile"})[0] == 200
    assert calls[-1][-1] == "24h"
    for body in ({}, {"stormfile": 12}, {"stormfile": "x", "since": 24}, b"[]", b"{"):
        assert call(route, body=body)[0] == 400
    assert len(calls) == 2

    def bad_candidate(*args, **kwargs):
        raise ValueError("candidate failed to compile")

    monkeypatch.setattr(replay, "replay_stormfile", bad_candidate)
    assert call(route, body={"stormfile": "/candidate/Stormfile"}) == (400, {"error": "candidate failed to compile"})
    console.runtime.driver_path = None
    assert call(route, body={"stormfile": "/candidate/Stormfile"})[0] == 503


def test_replay_http_compiles_a_real_candidate_against_persisted_observations(console) -> None:
    from firestorm.statechart import StateChart

    source = """
def choose(facts):
    return step.wait(turn = "waiting", reason = "recorded")
catch_up_v2 = storm.machine(name = "catch_up_v2", entry = choose, decision = True)
"""
    chart = StateChart.from_source(source, "catch_up_v2")
    store = DispatchStore(console.runtime.driver_path)
    store.watches.record_decision(
        "watch", "pr:7", HEAD, chart.trace(chart.decide({"pr": 7})), NOW, decision_slot="catch_up"
    )
    store.db.close()
    candidate = console.tmp_path / "candidate"
    candidate.mkdir()
    (candidate / "policy.star").write_text(
        source.split("catch_up_v2 =", 1)[0].replace(
            'step.wait(turn = "waiting", reason = "recorded")',
            'step.dispatch(turn = "worker", reason = "candidate", action = "review")',
        )
        + 'catch_up_v2 = storm.rule(name = "catch_up_v2", arguments = [storm.provider("dict")], decision = True, '
        'graph = {"run": storm.node(choose, storm.provider("dict"))})\n'
    )
    (candidate / "rules.star").write_text("""
rule = storm.rule(name = "policy-rule", attrs = {},
    adapter = "prime",
    decisions = {"catch_up": storm.graph_ref(":policy.star", "catch_up_v2")})
""")
    stormfile = candidate / "Stormfile"
    stormfile.write_text("""
load(":rules.star", "rule")
apply([flowset(name = "shadow", flows = [rule(name = "watch")])])
""")
    code, body = call(console.routes["/api/bundles/replay"], body={
        "stormfile": str(stormfile), "since": "2000-01-01T00:00:00Z",
    })
    assert code == 200
    assert body["report"]["counts"]["newly_dispatched"] == 1
    assert body["report"]["samples"]["newly_dispatched"][0]["entity_key"] == "pr:7"
    assert not (console.tmp_path / "bundles").exists()


def test_an_investigator_can_read_its_session_and_has_no_orchestration_commands(console, tmp_path: Path) -> None:
    checkout = tmp_path / "inv_repo"
    checkout.mkdir()
    import subprocess

    subprocess.run(["git", "-C", str(checkout), "init", "-q", "-b", "trunk"], check=True)
    subprocess.run(["git", "-C", str(checkout), "remote", "add", "origin", "ssh://forge/acme/app.git"], check=True)
    console.web.add_project(path=str(checkout))

    started = commands.create_agent(console.web, task="Trace the scheduler", mode="investigate")
    owner = started["job_id"]
    session = "in-1"
    console.web.register_activation(
        activation_id=session, job_id=owner, role="supervisor", task_ref=f"conversation:{owner}", tasking="Trace"
    )
    code, body = call(console.routes["/api/agent/look"], body={"activation_id": session, "what": "self"})
    assert code == 200 and body["result"]["id"] == started["conversation_id"]
    code, body = call(
        console.routes["/api/agent/supervise"],
        body={"activation_id": session, "action": "attach_minion", "idempotency_key": "investigator", "minion": "mend"},
    )
    assert code == 409
    assert not console.web.take_job_commands(owner)
    assert (
        call(
            console.routes["/api/agent/bundles"],
            body={"activation_id": session, "action": "revise_actor", "flowset": "test", "target": "test"},
        )[0]
        == 403
    )
