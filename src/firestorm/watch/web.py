"""Console routes for watches: an agent's verdict in, an outside trigger in, status out."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import sqlite3
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse

from firestorm.bundles import editing
from firestorm.bundles.binding import resolve
from firestorm.bundles.manifest import BundleError
from firestorm.bundles.mirror import mirror, mirror_text
from firestorm.bundles.reconcile import project_direction_source
from firestorm.bundles.review_report import FRAGMENT_REPORT_VERSION
from firestorm.chat_models import validate_chat_model
from firestorm.commands_catalog import slash_command
from firestorm.http_metrics import MeteredRoute as Route
from firestorm.plugins.agent import (
    AUDIT_REPORT_GRANT,
    DEFAULT_CONVERSATION_MODE,
    conversation_policy,
    interactive_head_session_class,
    profile_for,
)
from firestorm.plugins.forgejo import ForgejoError
from firestorm.runtime.attachments import MAX_REQUEST_BYTES
from firestorm.store import Store, watched
from firestorm.watch import commands, webhook
from firestorm.watch.cases import read_agent_audit, read_watch_status, review_report_contract
from firestorm.watch.config import SUPERVISE
from firestorm.watch.review_refinement import decide_refinement

log = logging.getLogger(__name__)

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


def _with_store_connection(
    store_path: Path, operation: Callable[..., dict[str, Any]], *args: Any, **kwargs: Any
) -> dict[str, Any]:
    """A worker owns its connection through publication/rollback; migrations stay on startup."""
    store = Store(store_path, migrate=False)
    try:
        return operation(store, *args, **kwargs)
    finally:
        store.db.close()


def watch_routes(
    runtime: Callable[[], Any], agent_session: Callable[..., Any], render: Callable[..., HTMLResponse]
) -> list[Route]:
    """`runtime` is a getter: the console binds its runtime at startup, after its routes exist."""

    async def agent_pr_review(request: Request) -> JSONResponse:
        """Save a critic's verdict for its assigned head; the watch decides whether to post it."""
        body = await request.json()
        activation_id = body.get("activation_id")
        session, error = agent_session(request, activation_id, "review_result")
        if error:
            return error
        host = runtime()
        try:
            command_id, pr, head_sha = body["idempotency_key"], body["pr"], body["head_sha"]
            report = body.get("report")
            contract = review_report_contract(host.driver_path, activation_id)
            if contract == "prewalk":
                raise ValueError("A reconnaissance prewalk cannot submit a review report or verdict.")
            if contract is not None:
                if report is None or body.get("verdict", "no_verdict") != "no_verdict":
                    raise ValueError("This panel assignment needs a structured report, not a standalone verdict.")
                verdict = "no_verdict"  # Neutral transport value; the panel decides the verdict.
                review_body = summary = "Structured review report submitted."
            else:
                if report is not None:
                    raise ValueError("This standalone review needs verdict, body and summary without a report.")
                verdict, review_body, summary = body["verdict"], body["body"], body["summary"]
            passes, refinement = None, None
            if (
                verdict in ("approve", "request_changes")
                and session["task_ref"] == f"pr:{pr}@{head_sha}"
                and isinstance(command_id, str)
                and 1 <= len(command_id) <= 128
                and isinstance(review_body, str)
                and 1 <= len(review_body) <= 60000
            ):
                try:
                    passes = host.store.review_refinement_cursor(activation_id, command_id)
                    if passes is not None:
                        # The draft can arrive before the socket tail commits the last read receipt.
                        if prepare := getattr(host, "prepare_transcript", None):
                            prepare([activation_id])
                        # Git and the Starlark evaluator don't run under the console's SQLite write lock.
                        refinement = await asyncio.to_thread(
                            decide_refinement,
                            host.driver_path,
                            host.store.path,
                            activation_id,
                            pr,
                            head_sha,
                            verdict,
                            review_body,
                            passes,
                        )
                except Exception:
                    log.warning(
                        "Review refinement unavailable for %s; accepting verdict normally", activation_id, exc_info=True
                    )
            result = host.store.record_pr_review(
                command_id=command_id,
                activation_id=activation_id,
                pr=pr,
                head_sha=head_sha,
                verdict=verdict,
                body=review_body,
                summary=summary,
                checks=body.get("checks", []),
                ci_unrelated=body.get("ci_unrelated", []),
                max_severity=body.get("max_severity"),
                report=report,
                expected_passes=passes,
                expected_report_version=FRAGMENT_REPORT_VERSION if contract in {"fragments", "recheck"} else None,
                expected_recheck=contract == "recheck",
                refinement=refinement,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        except sqlite3.OperationalError:
            log.warning("Review intake storage unavailable for %s", activation_id, exc_info=True)
            return JSONResponse({"error": "Review intake storage unavailable; retry the submission."}, status_code=503)
        if result.get("status") != "refinement_requested" and not result["duplicate"]:
            await host.emit(
                activation_id,
                "pr_review_recorded",
                verdict=result["verdict"] if report is None else "report",
                pr=body["pr"],
                head_sha=body["head_sha"],
                summary=summary,
                checks=body.get("checks", []),
                ci_unrelated=body.get("ci_unrelated", []),
            )
        return JSONResponse({"ok": True, **result})

    async def agent_repair(request: Request) -> JSONResponse:
        """Save a mender's account of its flake span; the watch checks it against the forge."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, "repair_result")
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
        _session, error = agent_session(request, activation_id, "supervise")
        if error:
            return error
        payload = {
            key: value for key, value in body.items() if key not in ("activation_id", "idempotency_key", "action")
        }
        try:
            runtime()._replay_runner_journal(activation_id)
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
            # Command fields (e.g. mailbox `kind`) are data, not emit arguments.
            await runtime().emit(activation_id, "supervisor_command", action=body["action"], payload=payload)
        return JSONResponse({"ok": True, **result})

    async def agent_goal(request: Request) -> JSONResponse:
        """A prime's goal and subgoals as its workflow states them: read-only, for its /goal and /subgoal.
        Only the director restates them, in the console; a prime never rewrites its own objective."""
        body = await request.json()
        session, error = agent_session(request, body.get("activation_id"), "tune")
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

    async def agent_audit_command(request: Request) -> JSONResponse:
        """Queue what a prime's model auditor asked for; its prime's dispatcher carries it out within the
        auditor's authority and tells it."""
        body = await request.json()
        activation_id = body.get("activation_id")
        _session, error = agent_session(request, activation_id, AUDIT_REPORT_GRANT)
        if error:
            return error
        payload = {
            key: value for key, value in body.items() if key not in ("activation_id", "idempotency_key", "action")
        }
        try:
            result = commands.submit_audit_command(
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

    async def agent_directions(request: Request) -> JSONResponse:
        """Look up advisory directions without accepting any caller-selected project, ref, or role."""
        try:
            body = await request.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return JSONResponse({"error": "expected an object"}, status_code=400)
        session, error = agent_session(request, body.get("activation_id"), "directions")
        if error:
            return error
        topic, text, limit = body.get("topic"), body.get("text", ""), body.get("limit", 5)
        if (
            body.keys() - {"activation_id", "topic", "text", "limit"}
            or not isinstance(topic, str)
            or not topic.strip()
            or len(topic) > 120
            or "\0" in topic
            or not isinstance(text, str)
            or len(text) > 512
            or "\0" in text
            or type(limit) is not int
            or not 1 <= limit <= 5
        ):
            return JSONResponse({"error": "expected a topic, optional literal text, and limit 1–5"}, status_code=400)
        rt = runtime()
        job = rt.store.job(session["job_id"]) or {}
        conversation = rt.store.conversation_for_job(session["job_id"]) or {}
        name = job.get("project") or conversation.get("project")
        forge = (job.get("project_forge") or conversation.get("forge") or "").rstrip("/")
        project = rt.store.project(name) if name and forge and rt.driver_path else None
        result: dict[str, Any] = {"directions": [], "failed_approaches": []}
        if project and project.get("forge", "").rstrip("/") == forge:
            source = project_direction_source(project, rt.driver_path.parent)
            found = rt.store.directions.recall(source, role=session["session_class"], topic=topic, text=text, limit=limit)
            result = {kind: [asdict(row) for row in rows] for kind, rows in found.items()}
        return JSONResponse({"ok": True, "result": result})

    async def agent_look(request: Request) -> JSONResponse:
        """Read Firestorm's state with the permissions of the live session."""
        body = await request.json()
        _session, error = agent_session(request, body.get("activation_id"), "look")
        if error:
            return error
        what, arguments = body.get("what"), body.get("arguments") or {}
        if not isinstance(arguments, dict):
            return JSONResponse({"error": "arguments must be an object"}, status_code=409)
        store, own = runtime().store, _session["job_id"]
        own_conversation = store.conversation_for_job(own)
        profile = profile_for(_session["session_class"])
        if what == "self" and own_conversation:
            return JSONResponse({"ok": True, "result": {"role": _session["session_class"], **own_conversation}})
        if (own_conversation or profile.scope == "conversation") and not commands.has_cross_job_control(
            commands.job_settings(store, own)
        ):
            scope_error = {"error": "this session can only read its own conversation"}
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
                found = store.console_session(str(arguments.get("session_id") or _session["id"]))
                if not found or found["job_id"] != own:
                    return JSONResponse(scope_error, status_code=403)
                arguments["session_id"] = found["id"]
            elif what == "self":
                return JSONResponse(
                    {
                        "ok": True,
                        "result": {
                            "job": own,
                            "role": interactive_head_session_class(),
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
            result = {"text": mirror_text(seen), **seen}
            if profile.allows("project_topics"):
                result["project_topics"] = store.topics.digest(own, datetime.now(UTC))
            return JSONResponse({"ok": True, "result": result})
        if what == "ledgers":
            # Any storm's burndown and plan: its own unless it names another.
            from firestorm.storm_ledgers import look_ledgers  # noqa: PLC0415 -- reads ledgers through Node
            from firestorm.watch.commands import job_resources  # noqa: PLC0415

            job = str(arguments.get("job_id") or _session["job_id"])
            store, driver = runtime().store, runtime().driver_path
            if job != _session["job_id"] and not commands.has_cross_job_control(
                commands.job_settings(store, _session["job_id"])
            ):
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
            groups = editing.applied(driver.parent) if driver else {}
            return JSONResponse({"ok": True, "result": editing.applied_payload(groups)})
        if what == "projects":
            return JSONResponse({"ok": True, "result": {"projects": runtime().store.projects()}})
        if what == "models":
            return JSONResponse({"ok": True, "result": {"models": await runtime().pi_models.available()}})
        delegate_lookup = what == "consultations" and (
            arguments.get("parent_job_id") is not None or arguments.get("subtree", False)
        )
        if what in {"storm", "consultations", "efficacy"}:
            target = str(arguments.get("job_id") or own)
            cross_job_read = delegate_lookup or (target != own and profile.scope == "coordination")
            if cross_job_read and not commands.has_cross_job_control(commands.job_settings(store, own)):
                return JSONResponse(
                    {"error": "only the director's apex session reads into another storm"}, status_code=403
                )
            if not delegate_lookup:
                arguments["job_id"] = target
        elif what == "consultation" and profile.scope == "coordination":
            own = _session["job_id"]
            found_c = runtime().store.consultation_by_id(str(arguments.get("consultation_id") or ""))
            if (
                found_c
                and found_c["job_id"] != own
                and not commands.has_cross_job_control(commands.job_settings(runtime().store, own))
            ):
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
                if not commands.has_cross_job_control(owner):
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
        """A prime reads applied bundles and can revise only the group that declares its job
        (as a target or through a prime template). The storm's goal is its own, not the bundle's."""
        body = await request.json()
        session, error = agent_session(request, body.get("activation_id"), "bundles")
        if error:
            return error
        driver = runtime().driver_path
        if driver is None:
            return JSONResponse({"error": "this instance keeps no bundles"}, status_code=404)
        instance, action = driver.parent, body.get("action")
        if runtime().store.fork_metadata(session["job_id"]):
            if action == "read":
                return JSONResponse({"ok": True, **editing.applied_payload({})})
            return JSONResponse({"error": "local-only forks cannot revise instance bundles"}, status_code=403)
        groups = editing.applied(instance)
        if action == "read":
            return JSONResponse({"ok": True, **editing.applied_payload(groups)})
        store = runtime().store
        conversation = store.conversation_for_job(session["job_id"])
        if conversation and not conversation_policy(conversation["mode"]).bundle_edits:
            return JSONResponse({"error": "bundle revisions require a storm or Apex chat session"}, status_code=403)
        settings = commands.job_settings(store, session["job_id"], instance_root=instance)
        if action == "revise_capacity" and not commands.has_cross_job_control(settings):
            return JSONResponse({"error": "capacity revisions require an apex session"}, status_code=403)
        found = resolve(
            instance,
            session["job_id"],
            template=settings.template,
            repository=(settings.forgejo_url.rstrip("/"), settings.repo),
            invoke=settings.kind == SUPERVISE and not settings.interactive,
        )
        own = (
            set(groups)
            if commands.has_cross_job_control(settings)
            else {
                name
                for name, group in groups.items()
                if found is not None and group["manifest_id"] == found.manifest_id
            }
        )
        group_name = body.get("flowset")
        if group_name not in own:
            return JSONResponse({"error": "a prime revises only the flowset its own job is in"}, status_code=403)
        try:
            if action == "revise_actor":
                revised = editing.revise_actor(
                    instance,
                    group_name=group_name,
                    target=body["target"],
                    note=str(body.get("note") or ""),
                    attr=body.get("attr"),
                    template_source=body.get("template_source"),
                    model=body.get("model"),
                    tier=body.get("tier"),
                    thinking=body.get("thinking"),
                    parameters=body.get("parameters"),
                    budget_seconds=body.get("budget_seconds"),
                    timeouts=body.get("timeouts"),
                )
            elif action == "revise_capacity":
                revised = editing.revise_capacity(
                    instance,
                    group_name=group_name,
                    target=body["target"],
                    slots=body.get("slots"),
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
        session, error = agent_session(request, body.get("activation_id"), "ci_diagnostics")
        if error:
            return error
        app = runtime()
        diagnostics = app.ci_diagnostics
        if diagnostics is None:
            return JSONResponse({"error": "CI runner diagnostics are unavailable on this instance"}, status_code=503)
        job = app.store.job(session["job_id"])
        if (
            job is None
            or job["tracker"].partition(":")[2] != diagnostics.forge.repo
            or (job["project_forge"] and job["project_forge"].rstrip("/") != diagnostics.forge.base_url)
        ):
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
            project_name = body.get("project")
            if project_name:
                project = app.store.project(project_name)
                if project is None:
                    raise ValueError(f"there is no project {project_name}")
            else:
                valid = [item for item in app.store.projects() if not item.get("error")]
                if not valid:
                    raise ValueError("no projects are configured; add a project checkout first")
                if len(valid) > 1:
                    raise ValueError("pick a project")
                project = valid[0]
            if project.get("error"):
                raise ValueError(project["error"])
            made = commands.create_supervisor(
                app.store,
                name=body["name"],
                title=body["title"],
                goal=body["goal"],
                project=project,
                template=body.get("template") or None,
                readable=body.get("readable") or [],
                instance_root=app.driver_path.parent if app.driver_path else None,
            )
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **made})

    async def start_agent(request: Request) -> JSONResponse:
        """Start the mode the director selected in the landing page."""
        try:
            raw = await request.body()
            if len(raw) > MAX_REQUEST_BYTES:
                return JSONResponse({"error": "the opening message is too large"}, status_code=413)
            body = json.loads(raw)
            app = runtime()
            task = body["task"]
            if isinstance(task, str) and slash_command(task):
                raise ValueError("Start a session with a task, then run slash commands in its console.")
            chat_model = body.get("chat_model")
            if chat_model is not None:
                chat_model = validate_chat_model(chat_model)
                selected = {key: chat_model[key] for key in ("provider", "model")}
                if selected not in await app.pi_models.available():
                    raise ValueError("The selected model is unavailable in Pi")
            uploads = body.get("attachments") or []
            # A text-only chat has no tool to read a file: refuse text too large for its prompt before it exists.
            text_only = conversation_policy(body.get("mode") or DEFAULT_CONVERSATION_MODE).text_only
            attachments = [
                {key: value for key, value in ref.items() if key != "url"}
                for ref in (app._save_uploads(None, uploads, reads_files=not text_only) if uploads else [])
            ]
            made = commands.create_agent(
                app.store,
                task=task,
                readable=body.get("readable") or [],
                project=body.get("project"),
                mode=body.get("mode") or DEFAULT_CONVERSATION_MODE,
                template=body.get("template") or None,
                instance_root=app.driver_path.parent if app.driver_path else None,
                chat_model=chat_model,
                compact_at_tokens=body.get("compact_at_tokens"),
                attachments=attachments,
            )
            # The model the new session was started with leads the picker's recent models from now on; noted only
            # once the session exists, so a start that is refused promotes nothing.
            if chat_model is not None:
                with app.store.db:
                    app.store.note_chat_model_choice(chat_model)
            # The console serves a chat's attachments by artifact rows; the session that sends them is not
            # running yet, so they are the chat's own.
            if attachments:
                with app.store.db:
                    for ref in attachments:
                        app.store.q.record_artifact(
                            session_id=made["job_id"], path=str(app.store.artifact_root / ref["id"]), **ref
                        )
                        app.store.q.record_artifact_delivery(artifact_id=ref["id"], recipient=made["job_id"])
        except (KeyError, TypeError, ValueError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **made})

    async def replay_bundle(request: Request) -> JSONResponse:
        """Compile a candidate locally and compare recorded decisions without applying it."""
        from firestorm.bundles.replay import replay_stormfile

        app = runtime()
        if not app.driver_path:
            return JSONResponse({"error": "this instance keeps no observations"}, status_code=503)
        try:
            body = await request.json()
            if not isinstance(body, dict):
                raise ValueError("replay body must be a JSON object")
            stormfile = body.get("stormfile")
            if not isinstance(stormfile, str) or not stormfile.strip():
                raise ValueError("stormfile must name a candidate Stormfile path")
            since = body.get("since", "24h")
            if not isinstance(since, str):
                raise ValueError("since must be a window such as 24h or 72h")
            result = await asyncio.to_thread(
                replay_stormfile, Path(stormfile), app.driver_path.parent, since=since,
                **({"project": body["project"], "web_state": app.store.path} if "project" in body else {}),
            )
        except (OSError, ValueError, BundleError, sqlite3.Error) as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True, "report": result})

    async def available_models(request: Request) -> JSONResponse:
        """Pi's catalog, and the models lately chosen from it (newest first) for the picker to offer first."""
        models = await runtime().pi_models.available()
        # Only what Pi can still run, the newest five of those; with no catalog, the newest five chosen.
        recent = runtime().store.recent_chat_models(offered=models or None)
        return JSONResponse({"models": models, "recent": recent})

    async def close_conversation(request: Request) -> JSONResponse:
        store = runtime().store
        job_id, session_id = request.path_params["job_id"], request.path_params["session_id"]
        try:
            if conversation := store.conversation_for_job(job_id):
                session = store.console_session(session_id)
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
            conversation = store.update_conversation(conversation_id, await request.json())
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "conversation": conversation})

    async def close_standalone_conversation(request: Request) -> JSONResponse:
        app = runtime()
        store = app.store
        conversation_id = request.path_params["conversation_id"]
        if store.conversation(conversation_id) is None:
            return JSONResponse({"error": "conversation not found"}, status_code=404)
        try:
            commands.close_conversation(store, conversation_id)
            commands.wake_dispatcher(app.driver_path.parent if app.driver_path else None)
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "conversation": store.conversation(conversation_id)})

    async def reopen_standalone_conversation(request: Request) -> JSONResponse:
        app = runtime()
        conversation_id = request.path_params["conversation_id"]
        if app.store.conversation(conversation_id) is None:
            return JSONResponse({"error": "conversation not found"}, status_code=404)
        try:
            raw = await request.body()
            body = json.loads(raw) if raw else {}
            prompt = str(body.get("prompt") or "").strip() or None if isinstance(body, dict) else None
            reopened = app.store.reopen_conversation(conversation_id, prompt=prompt)
            commands.wake_dispatcher(app.driver_path.parent if app.driver_path else None)
        except (ValueError, json.JSONDecodeError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, "conversation": reopened})


    async def import_conversation(request: Request) -> JSONResponse:
        app = runtime()
        try:
            raw = bytearray()
            async for chunk in request.stream():
                if len(raw) + len(chunk) > 24 * 1024 * 1024:
                    return JSONResponse({"error": "the Pi session upload is too large"}, status_code=413)
                raw.extend(chunk)
            body = json.loads(raw)
            if not isinstance(body, dict):
                raise ValueError("expected a JSON object with project and session_jsonl")  # noqa: TRY004 -- API validation
            if "session_path" in body:
                raise ValueError("upload session_jsonl text; server-side session paths are not accepted")
            if app.driver_path is None or not app.driver_path.is_file():
                return JSONResponse({"error": "the Firestorm dispatcher is unavailable"}, status_code=503)
            imported = await asyncio.to_thread(
                _with_store_connection, app.store.path, commands.import_pi_conversation,
                project=body.get("project"), session_jsonl=body.get("session_jsonl"), title=body.get("title"),
                mode=body.get("mode", DEFAULT_CONVERSATION_MODE), apex=body.get("apex", False),
                instance_root=app.driver_path.parent,
            )
        except (ValueError, RecursionError) as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        return JSONResponse({"ok": True, **imported}, status_code=201)

    async def fork_actor(request: Request) -> JSONResponse:
        """A fork is a new detached chat, even when its source is an autonomous storm."""
        app = runtime()
        conversation_id = request.path_params.get("conversation_id")
        source_id = conversation_id or request.path_params["job_id"]
        source = app.store.conversation(source_id) if conversation_id else app.store.job(source_id)
        if source is None:
            return JSONResponse({"error": "fork source not found"}, status_code=404)
        if not app.driver_path:
            return JSONResponse({"error": "this instance has no fork storage"}, status_code=503)
        try:
            raw = await request.body()
            body = json.loads(raw) if raw else {}
            if not isinstance(body, dict):
                raise ValueError("fork body must be a JSON object")
            at_seq = body.get("at_seq")
            if at_seq is not None and (type(at_seq) is not int or at_seq < 0):
                raise ValueError("at_seq must be a nonnegative integer")
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400)
        try:
            fork = commands.fork_conversation if conversation_id else commands.fork_storm
            made = await asyncio.to_thread(
                _with_store_connection, app.store.path, fork, source_id,
                at_seq=at_seq, instance_root=app.driver_path.parent,
            )
        except (OSError, ValueError, sqlite3.Error) as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **made}, status_code=201)

    async def promote_standalone_conversation(request: Request) -> JSONResponse:
        app = runtime()
        conversation_id = request.path_params["conversation_id"]
        if app.store.conversation(conversation_id) is None:
            return JSONResponse({"error": "conversation not found"}, status_code=404)
        try:
            raw = await request.body()
            body = json.loads(raw) if raw else {}
            if not isinstance(body, dict):
                raise ValueError("promote body must be a JSON object")
            promoted = commands.promote_conversation(
                app.store,
                conversation_id,
                goal=body.get("goal"),
                title=body.get("title"),
                template=body.get("template") or None,
                instance_root=app.driver_path.parent if app.driver_path else None,
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **promoted})

    async def demote_storm_route(request: Request) -> JSONResponse:
        app = runtime()
        job_id = request.path_params["job_id"]
        if app.store.job(job_id) is None:
            return JSONResponse({"error": "storm not found"}, status_code=404)
        try:
            demoted = commands.demote_storm(
                app.store,
                job_id,
                instance_root=app.driver_path.parent if app.driver_path else None,
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=409)
        return JSONResponse({"ok": True, **demoted})

    async def ingress_webhook(request: Request) -> JSONResponse:
        current = runtime()
        instance = current.driver_path.parent if current.driver_path else None
        return await webhook.receive(request, current.store, instance)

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
        if not isinstance(payload, dict):
            return JSONResponse({"error": "invalid watch trigger"}, status_code=400)
        source = f"webhook:{event}"[:64] if event else str(payload.get("source") or "api")[:64]
        reason = str(payload.get("reason") or "")[:300] if isinstance(payload, dict) else ""
        # A forge webhook has no `retry`; only a deliberate caller sends one.
        retry = payload.get("retry") if isinstance(payload, dict) and not event else None
        current = runtime()
        try:
            result = current.store.submit_watch_trigger(
                request.path_params["watch_id"], source=source, reason=reason, retry=retry
            )
        except ValueError as exc:
            return JSONResponse({"error": str(exc)}, status_code=400 if str(exc) == "invalid watch trigger" else 404)
        commands.wake_dispatcher(current.driver_path.parent if current.driver_path else None)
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
        Route("/api/agent/directions", agent_directions, methods=["POST"]),
        Route("/api/agent/look", agent_look, methods=["POST"]),
        Route("/api/agent/watchdog", agent_audit_command, methods=["POST"]),
        Route("/api/agent/goal", agent_goal, methods=["POST"]),
        Route("/api/agent/bundles", agent_bundles, methods=["POST"]),
        Route("/api/agent/ci-diagnostics", agent_ci_diagnostics, methods=["POST"]),
        Route("/api/supervisors", start_supervisor, methods=["POST"]),
        Route("/api/agents", start_agent, methods=["POST"]),
        Route("/api/models", available_models),
        Route("/api/bundles/replay", replay_bundle, methods=["POST"]),
        Route("/api/conversations/import", import_conversation, methods=["POST"]),
        Route("/api/conversations/{conversation_id}", conversation_resource, methods=["GET", "PATCH"]),
        Route("/api/conversations/{conversation_id}/close", close_standalone_conversation, methods=["POST"]),
        Route("/api/conversations/{conversation_id}/reopen", reopen_standalone_conversation, methods=["POST"]),
        Route("/api/conversations/{conversation_id}/fork", fork_actor, methods=["POST"]),
        Route("/api/jobs/{job_id}/fork", fork_actor, methods=["POST"]),
        Route("/api/conversations/{conversation_id}/promote", promote_standalone_conversation, methods=["POST"]),
        Route("/api/jobs/{job_id}/demote", demote_storm_route, methods=["POST"]),
        Route("/api/jobs/{job_id}/conversations/{session_id}/close", close_conversation, methods=["POST"]),
        Route("/api/webhooks/{project:path}/{name}", ingress_webhook, methods=["POST"]),
        Route("/api/watches/{watch_id}/trigger", trigger, methods=["POST"]),
        Route("/api/watches/{watch_id}", status_json),
        Route("/api/watches/{watch_id}/agents/{agent_id}", agent_audit_json),
        Route("/watches/{watch_id}", status_view),
    ]
