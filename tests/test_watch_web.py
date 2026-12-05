"""The console accepts a critic's verdict and an outside trigger, and reports whose turn it is."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse

from firestorm.driver.scheduler import DispatchStore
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
    web.register_job("cl-review", "Contact Light review", "forgejo:contact-light/source")
    web.register_job("pr1089", "PR 1089", "tattle:pr1089", dispatch_managed=True)
    emitted = []

    async def emit(session_id: str, kind: str, **payload) -> None:
        emitted.append((session_id, kind, payload))

    def agent_session(_request, activation_id, roles):
        session = web.session(activation_id)
        if not session or session["persona"] not in roles:
            return None, JSONResponse({"error": "activation is not a live permitted agent session"}, status_code=409)
        return session, None

    def render(name: str, **context) -> HTMLResponse:
        return HTMLResponse(f"{name}:{sorted(context)}")

    runtime = SimpleNamespace(store=web, driver_path=tmp_path / "dispatch.sqlite3", emit=emit)
    routes = {route.path: route for route in watch_routes(lambda: runtime, agent_session, render)}
    return SimpleNamespace(web=web, routes=routes, emitted=emitted, tmp_path=tmp_path, runtime=runtime)


def test_ci_diagnostics_is_scoped_to_the_activations_repository_and_exact_forgejo_tasks(console, monkeypatch):
    class Forge:
        repo = "contact-light/source"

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
    console.web.register_job("other", "Other review", "forgejo:org/other")
    console.web.register_activation(
        activation_id="cr-2", job_id="other", role="critic", task_ref=f"pr:7@{HEAD}", tasking="Review #7"
    )
    route = console.routes["/api/agent/ci-diagnostics"]
    assert call(route, body={"activation_id": "cr-2", "run": 7026})[0] == 403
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


def test_a_structured_review_report_is_validated_and_recorded_idempotently(console) -> None:
    console.web.register_activation(
        activation_id="cr-report", job_id="cl-review", role="critic", task_ref=f"pr:8@{HEAD}", tasking="Review #8"
    )
    body = {
        "activation_id": "cr-report",
        "idempotency_key": "report-8",
        "pr": 8,
        "head_sha": HEAD,
        "report": {"schema_version": 1, "findings": []},
    }
    route = console.routes["/api/agent/pr-review"]
    assert call(route, body={**body, "report": {**body["report"], "schema_version": 2}})[0] == 409
    assert call(route, body={**body, "head_sha": "b" * 40})[0] == 409
    assert call(route, body=body)[0] == 200
    assert call(route, body=body)[1]["duplicate"]
    assert console.web.pr_review_for_activation("cr-report")["report"] == {
        "schema_version": 1,
        "findings": [],
        "checks": [],
        "limitations": [],
    }


def test_a_menders_outcome_is_saved_once_and_only_from_a_mender(console) -> None:
    console.web.create_source_job("mend")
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
    assert call(route, path_params={"watch_id": "cl-review"})[1] == {
        "ok": True,
        "trigger_id": first["trigger_id"],
        "coalesced": True,
    }
    assert call(route, path_params={"watch_id": "pr1089"})[0] == 404
    assert call(route, path_params={"watch_id": "missing"})[0] == 404
    [taken] = console.web.take_watch_triggers("cl-review")
    assert (taken["source"], taken["reason"], taken["retry"]) == ("webhook:pull_request", "pushed", [])
    # A caller may name pull requests to retry; a forge webhook's payload cannot.
    assert call(route, path_params={"watch_id": "cl-review"}, body={"retry": [1215, 1211, 1211]})[0] == 202
    assert (
        call(route, path_params={"watch_id": "cl-review"}, body={"retry": [7]}, headers={"X-Forgejo-Event": "push"})[0]
        == 202
    )
    assert [row["retry"] for row in console.web.take_watch_triggers("cl-review")] == [[1211, 1215]]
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


def test_an_interactive_implementers_lookup_is_confined_to_its_conversation(console) -> None:

    job = commands.create_agent(console.web, task="Pair on the adapter.", mode="implementer")["job_id"]
    console.web.register_activation(
        activation_id="imp-1", job_id=job, role="implementer", task_ref=f"goal:{job}", tasking="Pair on the adapter"
    )
    route = console.routes["/api/agent/look"]
    args = {"activation_id": "imp-1"}
    code, reply = call(route, body={**args, "what": "sessions", "arguments": {}})
    assert code == 200
    result = json.dumps(reply["result"])
    assert "imp-1" in result and "cl-review" not in result
    for what, arguments in (
        ("overview", {}),
        ("watch", {"watch_id": "other"}),
        ("ledgers", {"job_id": "other"}),
        ("sessions", {"job_id": "cl-review"}),
        ("session", {"session_id": "other"}),
        ("transcript", {"session_id": "other"}),
    ):
        assert call(route, body={**args, "what": what, "arguments": arguments})[0] == 403
    assert (
        call(console.routes["/api/agent/supervise"], body={**args, "action": "create_storm", "idempotency_key": "bad"})[
            0
        ]
        == 409
    )
    close = console.routes["/api/jobs/{job_id}/conversations/{session_id}/close"]
    assert call(close, path_params={"job_id": "cl-review", "session_id": "imp-1"})[0] == 409
    assert call(close, path_params={"job_id": job, "session_id": "imp-1"})[0] == 200
    assert console.web.job(job)["state"] == "done"


def test_a_queued_conversation_can_attach_detach_and_close_by_its_stable_id(console) -> None:
    launch = console.routes["/api/agents"]
    code, started = call(launch, body={"task": "Trace the scheduler", "mode": "investigate"})
    assert code == 200 and started["kind"] == "conversation"
    cid = started["conversation_id"]
    assert started["url"] == f"/conversations/{cid}"
    assert console.web.sessions(started["job_id"]) == []
    assert cid not in {job["id"] for job in console.web.jobs()}

    storm = commands.create_supervisor(console.web, name="queue", title="Scheduler", goal="Repair admission")
    other = {**commands.packaged_project(), "name": "different/project", "clone": "ssh://forge/different/project.git"}
    commands.create_supervisor(console.web, name="other", title="Other", goal="Investigate", project=other)
    resource = console.routes["/api/conversations/{conversation_id}"]
    params = {"conversation_id": cid}
    before = call(resource, method="GET", path_params=params)[1]["conversation"]
    assert before["storm_id"] is None
    assert call(resource, method="PATCH", path_params=params, body={"storm_id": "sv-other"})[0] == 409
    code, attached = call(resource, method="PATCH", path_params=params, body={"storm_id": storm["job_id"]})
    assert code == 200 and attached["conversation"] == {**before, "storm_id": storm["job_id"]}
    code, detached = call(resource, method="PATCH", path_params=params, body={"storm_id": None})
    assert code == 200 and detached["conversation"] == before

    close = console.routes["/api/conversations/{conversation_id}/close"]
    code, closed = call(close, path_params=params)
    assert code == 200 and closed["conversation"]["state"] == "done"
    assert call(close, path_params=params) == (code, closed)
    assert call(close, path_params={"conversation_id": "unknown"})[0] == 404


def test_an_investigator_can_read_its_session_and_has_no_orchestration_commands(console) -> None:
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
    assert not console.web.take_supervisor_commands(owner)
    assert (
        call(
            console.routes["/api/agent/bundles"],
            body={"activation_id": session, "action": "revise_actor", "flowset": "test", "target": "test"},
        )[0]
        == 403
    )
