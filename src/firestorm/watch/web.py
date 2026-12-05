"""Console routes for watches: an agent's verdict in, an outside trigger in, status out."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
from typing import Any, Callable

from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse
from starlette.routing import Route

from firestorm.bundles import editing
from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER
from firestorm.bundles.binding import resolve
from firestorm.bundles.manifest import BundleError
from firestorm.bundles.mirror import mirror, mirror_text
from firestorm.chat_models import validate_chat_model
from firestorm.store import watched
from firestorm.watch import commands
from firestorm.watch.config import SUPERVISE
from firestorm.watch.cases import read_agent_audit, read_watch_status
from firestorm.watch.forgejo import ForgejoError

#: What a supervisor's head may read through `firestorm_look`: the MCP's read tools.
LOOKS = (
    "overview",
    "storm",
    "conversations",
    "watch",
    "pull_request",
    "flake_span",
    "sessions",
    "session",
    "transcript",
    "consultations",
    "consultation",
    "efficacy",
    "agent_audit",
)


def trigger_authorized(secret: str, body: bytes, headers: Any) -> bool:
    """With a secret set, accept its bearer form or a forge webhook's HMAC of the body."""
    if not secret:
        return True
    bearer = headers.get("authorization", "")
    if bearer.startswith("Bearer ") and hmac.compare_digest(bearer[7:], secret):
        return True
    signature = (
        headers.get("x-forgejo-signature")
        or headers.get("x-gitea-signature")
        or headers.get("x-hub-signature-256", "").removeprefix("sha256=")
    )
    expected = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return bool(signature) and hmac.compare_digest(signature, expected)


def watch_routes(
    runtime: Callable[[], Any], agent_session: Callable[..., Any], render: Callable[..., HTMLResponse]
) -> list[Route]:
    """`runtime` is a getter: the console binds its runtime at startup, after its routes exist."""

    async def agent_pr_review(request: Request) -> JSONResponse:
        """Save a critic's verdict for its assigned head; the watch decides whether to post it."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, {"critic"})
        if error:
            return error
        try:
            report = body.get("report")
            result = runtime().store.record_pr_review(
                command_id=body["idempotency_key"],
                activation_id=activation_id,
                pr=body["pr"],
                head_sha=body["head_sha"],
                verdict=body["verdict"] if report is None else "no_verdict",
                body=body["body"] if report is None else "Structured review report submitted.",
                summary=body["summary"] if report is None else "Structured review report submitted.",
                checks=body.get("checks", []),
                ci_unrelated=body.get("ci_unrelated", []),
                max_severity=body.get("max_severity"),
                report=report,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        if not result["duplicate"]:
            await runtime().emit(
                activation_id,
                "pr_review_recorded",
                verdict=result["verdict"] if report is None else "report",
                pr=body["pr"],
                head_sha=body["head_sha"],
                summary=body.get("summary") or "Structured review report submitted.",
                checks=body.get("checks", []),
                ci_unrelated=body.get("ci_unrelated", []),
            )
        return JSONResponse({"ok": True, **result})

    async def agent_repair(request: Request) -> JSONResponse:
        """Save a mender's account of its flake span; the watch checks it against the forge."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, {"mender"})
        if error:
            return error
        try:
            result = runtime().store.record_repair(
                command_id=body["idempotency_key"],
                activation_id=activation_id,
                span=body["span"],
                outcome=body["outcome"],
                pr=body.get("pr"),
                summary=body["summary"],
                root_cause=body["root_cause"],
                evidence=body.get("evidence", []),
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        if not result["duplicate"]:
            await runtime().emit(
                activation_id,
                "repair_recorded",
                outcome=result["outcome"],
                span=body["span"],
                pr=body.get("pr"),
                summary=body["summary"],
                evidence=body.get("evidence", []),
            )
        return JSONResponse({"ok": True, **result})

    async def agent_supervise(request: Request) -> JSONResponse:
        """Queue what a supervisor's head asked for; the dispatcher carries it out and tells it."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, {"supervisor"})
        if error:
            return error
        payload = {
            key: value for key, value in body.items() if key not in ("activation_id", "idempotency_key", "action")
        }
        try:
            result = commands.submit(
                runtime().store,
                dispatch_path=runtime().driver_path,
                command_id=body["idempotency_key"],
                activation_id=activation_id,
                action=body["action"],
                payload=payload,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        if not result["duplicate"]:
            await runtime().emit(activation_id, "supervisor_command", action=body["action"], **payload)
        return JSONResponse({"ok": True, **result})

    async def agent_goal(request: Request) -> JSONResponse:
        """A prime's goal and subgoals as its workflow states them: read-only, for its /goal and /subgoal.
        Only the director restates them, in the console; a prime never rewrites its own objective."""
        body = await request.json()
        session, error = agent_session(request, body.get("activation_id"), {"supervisor"})
        if error:
            return error
        store = runtime().store
        return JSONResponse(
            {
                "ok": True,
                "goal": commands.job_goal(store, session["job_id"]),
                "subgoals": commands.job_subgoals(store, session["job_id"]),
            }
        )

    async def agent_watchdog(request: Request) -> JSONResponse:
        """Queue what a prime's model auditor asked for; its prime's dispatcher carries it out within the
        auditor's authority and tells it."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, {"watchdog"})
        if error:
            return error
        payload = {
            key: value for key, value in body.items() if key not in ("activation_id", "idempotency_key", "action")
        }
        try:
            result = commands.submit_watchdog(
                runtime().store,
                command_id=body["idempotency_key"],
                activation_id=activation_id,
                action=body["action"],
                payload=payload,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **result})

    looker: dict[str, Any] = {}

    def _mirror(job_id: str) -> dict[str, Any] | None:
        driver = runtime().driver_path
        job = runtime().store.job(job_id) or {}
        return (
            mirror(
                driver.parent,
                job_id,
                title=job.get("title"),
                template=commands.job_template(runtime().store, job_id),
                invoke=job.get("tracker", "").startswith("goal:"),
                repository=(job["project_forge"], job["project"]) if job.get("project_forge") else None,
            )
            if driver
            else None
        )

    async def agent_look(request: Request) -> JSONResponse:
        """Read Firestorm's state with the permissions of the live session."""
        body = await request.json()
        _session, error = agent_session(
            request, body.get("activation_id"), {"supervisor", "watchdog", INTERACTIVE_IMPLEMENTER}
        )
        if error:
            return error
        what, arguments = body.get("what"), body.get("arguments") or {}
        if not isinstance(arguments, dict):
            return JSONResponse({"error": "arguments must be an object"}, status_code=409)
        store, own = runtime().store, _session["job_id"]
        own_conversation = store.conversation_for_job(own)
        if what == "self" and own_conversation:
            return JSONResponse({"ok": True, "result": {"role": _session["persona"], **own_conversation}})
        if _session["persona"] == INTERACTIVE_IMPLEMENTER:
            scope_error = {"error": "this implementer can only read its own conversation"}
            if what in {
                "sessions",
                "ledgers",
                "consultations",
                "efficacy",
                "watch",
                "pull_request",
                "flake_span",
                "agent_audit",
            }:
                key = "job_id" if what in {"sessions", "ledgers", "consultations", "efficacy"} else "watch_id"
                if arguments.get(key, own) != own:
                    return JSONResponse(scope_error, status_code=403)
                arguments[key] = own
            elif what == "consultation":
                found_c = store.consultation_by_id(str(arguments.get("consultation_id") or ""))
                if not found_c or found_c["job_id"] != own:
                    return JSONResponse(scope_error, status_code=403)
            elif what in {"session", "transcript"}:
                found = store.session(str(arguments.get("session_id") or _session["id"]))
                if not found or found["job_id"] != own:
                    return JSONResponse(scope_error, status_code=403)
                arguments["session_id"] = found["id"]
            elif what == "self":
                return JSONResponse(
                    {
                        "ok": True,
                        "result": {
                            "job": own,
                            "role": INTERACTIVE_IMPLEMENTER,
                            "title": (store.job(own) or {}).get("title"),
                        },
                    }
                )
            else:
                return JSONResponse(scope_error, status_code=403)
        if what == "self":
            # A prime's mirror: what the instance's applied bundle says it is made of.
            seen = _mirror(_session["job_id"])
            if seen is None:
                return JSONResponse({"error": "no applied bundle names this job as a prime"}, status_code=404)
            return JSONResponse({"ok": True, "result": {"text": mirror_text(seen), **seen}})
        if what == "ledgers":
            # Any storm's burndown and plan: its own unless it names another.
            from firestorm.storm_ledgers import look_ledgers  # noqa: PLC0415 -- reads ledgers through Node
            from firestorm.watch.commands import job_resources  # noqa: PLC0415

            job = str(arguments.get("job_id") or _session["job_id"])
            store, driver = runtime().store, runtime().driver_path
            if job != _session["job_id"] and not commands.job_settings(store, _session["job_id"]).apex:
                return JSONResponse(
                    {"error": "only the director's apex session reads into another storm"}, status_code=403
                )
            if driver is None:
                return JSONResponse({"error": "this instance keeps no ledgers"}, status_code=404)
            if not store.job(job):
                return JSONResponse({"error": f"there is no storm {job}"}, status_code=404)
            try:
                trusted = job_resources(store, job).get("trusted_ref") or "trunk"
            except ValueError:
                trusted = "trunk"
            try:
                result = look_ledgers(
                    driver_path=driver,
                    instance_root=driver.parent,
                    job_id=job,
                    trusted_ref=trusted,
                    ledger=str(arguments.get("ledger") or "plan"),
                    query=arguments.get("query"),
                    status=arguments.get("status"),
                    include_rows=bool(arguments.get("include_rows")),
                    limit=int(arguments.get("limit") or 20),
                )
            except (ValueError, TypeError, OSError, RuntimeError) as exc:
                return JSONResponse({"error": str(exc)[:600]}, status_code=409)
            return JSONResponse({"ok": True, "result": result})
        if what == "bundles":
            driver = runtime().driver_path
            return JSONResponse({"ok": True, "result": {"flowsets": editing.applied(driver.parent) if driver else []}})
        if what == "projects":
            return JSONResponse({"ok": True, "result": {"projects": runtime().store.projects()}})
        if what == "models":
            return JSONResponse({"ok": True, "result": {"models": await runtime().pi_models.available()}})
        if what in {"storm", "consultations", "efficacy"}:
            own = _session["job_id"]
            target = str(arguments.get("job_id") or own)
            if (
                target != own
                and _session["persona"] == "supervisor"
                and not commands.job_settings(runtime().store, own).apex
            ):
                return JSONResponse(
                    {"error": "only the director's apex session reads into another storm"}, status_code=403
                )
            arguments["job_id"] = target
        elif what == "consultation" and _session["persona"] == "supervisor":
            own = _session["job_id"]
            found_c = runtime().store.consultation_by_id(str(arguments.get("consultation_id") or ""))
            if found_c and found_c["job_id"] != own and not commands.job_settings(runtime().store, own).apex:
                return JSONResponse(
                    {"error": "only the director's apex session reads into another storm"}, status_code=403
                )
        elif what == "agent_audit" and not arguments.get("watch_id"):
            arguments["watch_id"] = _session["job_id"]
        if what == "minions":
            # What this prime can bring online, and how each is invoked.
            driver = runtime().driver_path
            try:
                found = commands.minion_catalog(runtime().store, _session["job_id"], driver.parent if driver else None)
            except ValueError as exc:
                return JSONResponse({"error": str(exc)[:600]}, status_code=409)
            return JSONResponse({"ok": True, "result": {"minions": found}})
        if what in ("watch", "pull_request"):
            own = _session["job_id"]
            target = arguments.get("watch_id") or own
            arguments["watch_id"] = target
            job = runtime().store.job(target) if isinstance(target, str) and target != own else None
            if job and (job["tracker"].startswith("goal:") or what == "pull_request"):
                store = runtime().store
                owner = commands.job_settings(store, own)
                if not owner.apex:
                    if job["tracker"].startswith("goal:"):
                        return JSONResponse(
                            {"error": "only the director's apex session reads into another storm"}, status_code=403
                        )
                    try:
                        same_repository = owner.repo_key == commands.job_settings(store, target).repo_key
                    except ValueError:
                        same_repository = False
                    if not same_repository:
                        return JSONResponse(
                            {"error": "this pull request belongs to another repository"}, status_code=403
                        )
        if what not in LOOKS or not isinstance(arguments, dict):
            return JSONResponse({"error": f"what is one of {list(LOOKS)}, with an arguments object"}, status_code=409)
        if "server" not in looker:
            from firestorm.lookout import build_lookout  # noqa: PLC0415 -- the lookout imports the console's store

            looker["server"] = build_lookout(runtime)
        try:
            result = await looker["server"]._tool_manager.call_tool(what, arguments)
        except Exception as exc:  # noqa: BLE001 -- a bad argument is the agent's to correct
            return JSONResponse({"error": str(exc)[:600]}, status_code=409)
        return JSONResponse({"ok": True, "result": result})

    async def agent_bundles(request: Request) -> JSONResponse:
        """A prime reads the applied bundles, and revises an actor bundle in the flowset its own job is
        declared by (as a target, or a storm invoked from its prime template), and in no other. Its goal is
        its own, never the bundle's."""
        body = await request.json()
        session, error = agent_session(request, body.get("activation_id"), {"supervisor"})
        if error:
            return error
        driver = runtime().driver_path
        if driver is None:
            return JSONResponse({"error": "this instance keeps no bundles"}, status_code=404)
        instance, action = driver.parent, body.get("action")
        flowsets = editing.applied(instance)
        if action == "read":
            return JSONResponse({"ok": True, "flowsets": flowsets})
        store = runtime().store
        if (conversation := store.conversation_for_job(session["job_id"])) and conversation["mode"] != "summit":
            return JSONResponse({"error": "bundle revisions require a storm or Apex session"}, status_code=403)
        settings = commands.job_settings(store, session["job_id"], instance_root=instance)
        found = resolve(
            instance,
            session["job_id"],
            template=settings.template,
            invoke=settings.kind == SUPERVISE and not settings.interactive,
        )
        own = (
            {entry["flowset"] for entry in flowsets}
            if settings.apex
            else {
                entry["flowset"]
                for entry in flowsets
                if found is not None and entry["manifest_id"] == found.manifest_id
            }
        )
        if body.get("flowset") not in own:
            return JSONResponse({"error": "a prime revises only the flowset its own job is in"}, status_code=403)
        try:
            if action == "revise_actor":
                revised = editing.revise_actor(
                    instance,
                    flowset=body["flowset"],
                    target=body["target"],
                    note=str(body.get("note") or ""),
                    template_source=body.get("template_source"),
                    model=body.get("model"),
                    tier=body.get("tier"),
                    thinking=body.get("thinking"),
                    parameters=body.get("parameters"),
                    budget_seconds=body.get("budget_seconds"),
                    timeouts=body.get("timeouts"),
                )
            elif action == "revise_capacity":
                if not settings.apex:
                    return JSONResponse({"error": "capacity revisions require an apex session"}, status_code=403)
                revised = editing.revise_capacity(
                    instance,
                    flowset=body["flowset"],
                    target=body["target"],
                    slots=body["slots"],
                    note=str(body.get("note") or ""),
                    expected_manifest_id=str(body.get("expected_manifest_id") or ""),
                    max_open=body.get("max_open"),
                    allocation=body.get("allocation"),
                )
            else:
                return JSONResponse({"error": "action is read, revise_actor, or revise_capacity"}, status_code=409)
        except (BundleError, KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "manifest_id": revised.manifest_id})

    async def agent_ci_diagnostics(request: Request) -> JSONResponse:
        body = await request.json()
        if not isinstance(body, dict) or set(body) != {"activation_id", "run"}:
            return JSONResponse({"error": "CI diagnostics takes only an activation ID and run number"}, status_code=400)
        session, error = agent_session(request, body.get("activation_id"), {"critic", "mender", "supervisor"})
        if error:
            return error
        app = runtime()
        diagnostics = app.ci_diagnostics
        if diagnostics is None:
            return JSONResponse({"error": "CI runner diagnostics are unavailable on this instance"}, status_code=503)
        job = app.store.job(session["job_id"])
        if job is None or job["tracker"].partition(":")[2] != diagnostics.forge.repo:
            return JSONResponse({"error": "CI runner diagnostics are unavailable for this repository"}, status_code=403)
        try:
            result = await asyncio.to_thread(diagnostics.run, body.get("run"))
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        except ForgejoError:
            return JSONResponse({"error": "Forgejo could not supply the jobs for this run"}, status_code=502)
        return JSONResponse({"ok": True, "result": result})

    async def start_supervisor(request: Request) -> JSONResponse:
        """The director starts a supervisor on a goal."""
        try:
            body = await request.json()
            app = runtime()
            made = commands.create_supervisor(
                app.store,
                name=body["name"],
                title=body["title"],
                goal=body["goal"],
                readable=body.get("readable") or [],
                instance_root=app.driver_path.parent if app.driver_path else None,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **made})

    async def start_agent(request: Request) -> JSONResponse:
        """Start the mode the director selected in the landing page."""
        try:
            body = await request.json()
            app = runtime()
            chat_model = body.get("chat_model")
            if chat_model is not None:
                chat_model = validate_chat_model(chat_model)
                selected = {key: chat_model[key] for key in ("provider", "model")}
                if selected not in await app.pi_models.available():
                    raise ValueError("The selected model is unavailable in Pi")
            made = commands.create_agent(
                app.store,
                task=body["task"],
                readable=body.get("readable") or [],
                project=body.get("project"),
                mode=body.get("mode") or "prime",
                instance_root=app.driver_path.parent if app.driver_path else None,
                chat_model=chat_model,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **made})

    async def available_models(request: Request) -> JSONResponse:
        return JSONResponse({"models": await runtime().pi_models.available()})

    async def close_conversation(request: Request) -> JSONResponse:
        store = runtime().store
        job_id, session_id = request.path_params["job_id"], request.path_params["session_id"]
        try:
            if conversation := store.conversation_for_job(job_id):
                session = store.session(session_id)
                if not session or session["job_id"] != job_id:
                    raise ValueError("this conversation has no such session")
                commands.close_conversation(store, conversation["id"])
            else:
                commands.close_implementer(store, job_id, session_id)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True})

    async def conversation_resource(request: Request) -> JSONResponse:
        store = runtime().store
        conversation_id = request.path_params["conversation_id"]
        conversation = store.conversation(conversation_id)
        if conversation is None:
            return JSONResponse({"error": "conversation not found"}, status_code=404)
        if request.method == "GET":
            return JSONResponse({"conversation": conversation})
        try:
            body = await request.json()
            if not isinstance(body, dict) or "storm_id" not in body:
                raise ValueError("set storm_id to a storm ID or null")
            storm_id = body["storm_id"]
            if storm_id is not None and (not isinstance(storm_id, str) or not storm_id.strip()):
                raise ValueError("set storm_id to a storm ID or null")
            store.attach_conversation(conversation_id, storm_id)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "conversation": store.conversation(conversation_id)})

    async def close_standalone_conversation(request: Request) -> JSONResponse:
        store = runtime().store
        conversation_id = request.path_params["conversation_id"]
        if store.conversation(conversation_id) is None:
            return JSONResponse({"error": "conversation not found"}, status_code=404)
        try:
            commands.close_conversation(store, conversation_id)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "conversation": store.conversation(conversation_id)})

    async def trigger(request: Request) -> JSONResponse:
        """Ask a watch to sweep on the dispatcher's next tick instead of waiting out its interval."""
        raw = await request.body()
        if not trigger_authorized(os.environ.get("FIRESTORM_WATCH_SECRET", ""), raw, request.headers):
            return JSONResponse({"error": "trigger credentials rejected"}, status_code=401)
        try:
            payload = json.loads(raw) if raw else {}
        except ValueError:
            payload = {}
        event = request.headers.get("x-forgejo-event") or request.headers.get("x-gitea-event")
        source = f"webhook:{event}"[:64] if event else str(payload.get("source") or "api")[:64]
        reason = str(payload.get("reason") or "")[:300] if isinstance(payload, dict) else ""
        # A forge webhook has no `retry`; only a deliberate caller sends one.
        retry = payload.get("retry") if isinstance(payload, dict) and not event else None
        try:
            result = runtime().store.submit_watch_trigger(
                request.path_params["watch_id"], source=source, reason=reason, retry=retry
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400 if str(exc) == "invalid watch trigger" else 404)
        return JSONResponse({"ok": True, **result}, status_code=202)

    def status(watch_id: str) -> dict[str, Any] | None:
        store = runtime().store
        job = store.job(watch_id)
        if not job or store.conversation_for_job(watch_id) or not watched(job["tracker"]) or not runtime().driver_path:
            return None
        found = read_watch_status(runtime().driver_path, watch_id)
        return {"id": watch_id, "title": job["title"], "tracker": job["tracker"], **found} if found else None

    async def status_json(request: Request) -> JSONResponse:
        found = status(request.path_params["watch_id"])
        return JSONResponse(found) if found else JSONResponse({"error": "unknown watch"}, status_code=404)

    async def agent_audit_json(request: Request) -> JSONResponse:
        """Everything one agent held, and every line it wrote to the job's tattle ledgers."""
        watch_id = request.path_params["watch_id"]
        if not status(watch_id):
            return JSONResponse({"error": "unknown watch"}, status_code=404)
        found = read_agent_audit(runtime().driver_path, watch_id, request.path_params["agent_id"])
        return JSONResponse(found) if found else JSONResponse({"error": "no audit yet"}, status_code=404)

    async def status_view(request: Request) -> HTMLResponse:
        found = status(request.path_params["watch_id"])
        if not found:
            return HTMLResponse("Watch not found", status_code=404)
        return render("watch.html", watch=found)

    return [
        Route("/api/agent/pr-review", agent_pr_review, methods=["POST"]),
        Route("/api/agent/repair", agent_repair, methods=["POST"]),
        Route("/api/agent/supervise", agent_supervise, methods=["POST"]),
        Route("/api/agent/look", agent_look, methods=["POST"]),
        Route("/api/agent/watchdog", agent_watchdog, methods=["POST"]),
        Route("/api/agent/goal", agent_goal, methods=["POST"]),
        Route("/api/agent/bundles", agent_bundles, methods=["POST"]),
        Route("/api/agent/ci-diagnostics", agent_ci_diagnostics, methods=["POST"]),
        Route("/api/supervisors", start_supervisor, methods=["POST"]),
        Route("/api/agents", start_agent, methods=["POST"]),
        Route("/api/models", available_models),
        Route("/api/conversations/{conversation_id}", conversation_resource, methods=["GET", "PATCH"]),
        Route("/api/conversations/{conversation_id}/close", close_standalone_conversation, methods=["POST"]),
        Route("/api/jobs/{job_id}/conversations/{session_id}/close", close_conversation, methods=["POST"]),
        Route("/api/watches/{watch_id}/trigger", trigger, methods=["POST"]),
        Route("/api/watches/{watch_id}", status_json),
        Route("/api/watches/{watch_id}/agents/{agent_id}", agent_audit_json),
        Route("/watches/{watch_id}", status_view),
    ]
