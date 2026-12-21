"""Director's Apex actions on storms and conversations across the Firestorm instance."""

from __future__ import annotations

import json
from contextlib import nullcontext
from datetime import datetime
from typing import Any

from firestorm.mailbox_policy import resolve_policy
from firestorm.plugins.agent import delegated_answer_principal
from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands
from firestorm.watch.legacy_retirement import legacy_retirement

#: The actions carried out here.
ACTIONS = (
    "send_storm_message",
    "steer_subgoals",
    "discard_plan_items",
    "create_storm",
    "start_conversation",
    "close_conversation",
    "retire_legacy_helper",
    "answer_consultation",
    "pause_storm",
    "resume_storm",
    "cancel_storm",
    "archive_storm",
)


def _other(work: Any, job: str) -> str:
    if job == work.config.id:
        raise ValueError("that is your own storm; act on it with your own tools")
    store = work.service.web_store
    if not store.job(job) or store.conversation_for_job(job):
        raise ValueError(f"there is no storm {job}")
    return job


def plan_write(work: Any, job: str, events: list[dict[str, Any]], key: str) -> None:
    """Append `events` to a storm's plan under its lock, in this prime's name; each one idempotent by `key`."""
    plan = work.service.instance_root / "ledgers" / job / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.touch(exist_ok=True)
    tracker = packaged_tracker(plan, writes=True)
    for n, event in enumerate(events):
        revision = len(plan.read_text().splitlines())
        tracker.apply_operation(f"{key}-{n}-{revision}"[:128], revision, event, actor=f"head:{work.config.id}")


def discards(work: Any, job: str, items: list[str], reason: str, superseded_by: str | None) -> list[dict[str, Any]]:
    """The discard events for `items` on a storm's plan, each checked against it: known and still open."""
    plan = work.service.instance_root / "ledgers" / job / "plan.jsonl"
    states = {item["id"]: item for item in packaged_tracker(plan).state()["items"]} if plan.is_file() else {}
    for item in items:
        if item not in states:
            raise ValueError(f"{job}'s plan has no item {item}")
        if states[item]["status"] in ("integrated", "discarded"):
            raise ValueError(f"{item} on {job}'s plan is already {states[item]['status']}")
    return [
        {
            "event": "discarded",
            "item": item,
            "note": reason,
            **({"superseded_by": superseded_by} if superseded_by else {}),
        }
        for item in items
    ]


async def carry_out(
    work: Any, action: str, payload: dict[str, Any], now: datetime, *, root_id: str | None = None
) -> str:
    store, me = work.service.web_store, work.config.id
    if action == "start_conversation":
        chat_model = None
        if model_ref := payload.get("model"):
            if "/" not in model_ref:
                raise ValueError("model must be provider/model")
            prov, mod = model_ref.split("/", 1)
            chat_model = {"provider": prov, "model": mod}
        made = commands.create_agent(
            store,
            task=payload["task"],
            readable=payload.get("readable") or [],
            project=payload.get("project") or work.config.repo,
            mode=payload["mode"],
            instance_root=work.service.instance_root,
            chat_model=chat_model,
            started_by=me,
            bounded=payload.get("bounded", False),
            parent_job_id=me,
            root_id=root_id,
        )
        if made["kind"] == "storm":
            return f"started the storm {made['job_id']}"
        kind = "bounded helper" if payload.get("bounded") else "conversation"
        return f"started {payload['mode']} {kind} {made['conversation_id']}"
    if action == "create_storm":
        from firestorm.bundles.binding import available_templates  # noqa: PLC0415 -- bundles are optional

        project_name = payload.get("project") or work.config.repo
        project = store.project(project_name)
        if not project or project.get("error"):
            raise ValueError(f"{project_name} has no instance project configuration")
        template = payload.get("template")
        if template is not None:
            eligible = {
                item["name"]
                for item in available_templates(
                    work.service.instance_root, repository=(project["forge"].rstrip("/"), project["name"])
                )
            }
            if template not in eligible:
                raise ValueError(
                    f"no applied bundle has an eligible prime template {template} for {project['name']}; "
                    f"available: {sorted(eligible) or 'none'}"
                )
        made = commands.create_supervisor(
            store,
            name=payload["name"],
            title=payload["title"],
            goal=payload["goal"],
            project=project,
            instance_root=work.service.instance_root,
            template=template,
            subgoals=payload.get("subgoals"),
            parent_job_id=me,
            root_id=root_id,
        )
        return f"started the storm {made['job_id']} for {project['name']}"
    target = payload["job"]
    if action == "retire_legacy_helper":
        return json.dumps(
            await legacy_retirement(
                store.state_path,
                work.service.instance_root / "dispatch.sqlite3",
                target,
                caller=me,
                expected_head=payload.get("expected_head"),
                expected_event=payload.get("expected_event"),
                evidence=payload.get("evidence"),
                driver=work.service.driver,
            ),
            sort_keys=True,
        )
    if action == "close_conversation":
        conversation = store.conversation(target) or store.conversation_for_job(target)
        if not conversation:
            raise ValueError(f"there is no conversation {target}")
        if sid := payload.get("session_id"):
            session = store.console_session(sid)
            if not session or session["job_id"] != conversation["job_id"]:
                raise ValueError("this conversation has no such session")
        await commands.close_child_conversation(
            store,
            conversation,
            caller=me,
            instance_root=work.service.instance_root,
            has_pending_mail=work.service.store.mailbox.has_pending,
            force=payload.get("force", False),
            driver=work.service.driver,
        )
        return f"closed conversation {conversation['id']}"
    conversation = None
    if action in ("answer_consultation", "send_storm_message"):
        conversation = store.conversation(target) or store.conversation_for_job(target)
    if conversation and conversation["job_id"] != me:
        job = conversation["job_id"]
    else:
        job = _other(work, target)
    if action in ("pause_storm", "resume_storm", "cancel_storm", "archive_storm"):
        from firestorm import storms  # noqa: PLC0415

        if action == "archive_storm":
            return storms.archive(store, job, work.service.instance_root)
        if action == "cancel_storm":
            said = storms.stop(store, job, summary=payload.get("reason") or "")
        else:
            said = {"pause_storm": storms.pause, "resume_storm": storms.resume}[action](store, job)
        work.records.event(
            job, f"{me}: {said}" + (f" ({payload['reason']})" if payload.get("reason") else ""), now, ambient=True
        )
        store.submit_watch_trigger(job, source=f"apex:{me}", reason=action)
        return said
    if action == "answer_consultation":
        author = delegated_answer_principal(me)
        res = store.answer_consultation_durable(
            job_id=job,
            consultation_id=payload["consultation_id"],
            expected_revision=payload["expected_revision"],
            key=f"apex-consult:{me}:{payload['consultation_id']}:{payload['expected_revision']}",
            answered_by=author,
            option_id=payload.get("option_id"),
            message=payload.get("message") or "",
            ignore=bool(payload.get("ignore", False)),
        )
        store.submit_watch_trigger(job, source=author, reason="consultation answered")
        return f"consultation {res['consultation_id']} is now {res['state']}"
    if action == "send_storm_message":
        # Only an explicit caller address pins an incarnation before admission.
        # Unqualified actor mail must survive rotation while queued or parked.
        sid = payload.get("session_id") or None
        if sid:
            session = store.console_session(sid)
            if not session or session["job_id"] != job or session["status"] != "running":
                raise ValueError("messages need a live session from the target storm")
        mailbox = work.service.store.mailbox
        # Resolve both endpoints from trusted bundle authority, even when the recipient
        # was created earlier in this same sweep and has never had a WatchService bind.
        for actor in (me, job):
            mailbox.configure(actor, resolve_policy(store, work.service.instance_root, actor))
        message_id = payload.get("message_id") or None
        # Serialize conversation admission with idle close, including close from the external Apex.
        admission = mailbox.console_admission(store.q.transaction(mode="IMMEDIATE")) if conversation else nullcontext()
        with admission:
            if conversation and store.conversation_closed(job) and not (message_id and mailbox.get(message_id)):
                raise ValueError("cannot send a new mailbox message to a closed conversation")
            result = mailbox.send(
                me,
                job,
                {"message": f"{me}: {payload['message']}", "session_id": sid},
                id=message_id,
                kind=payload.get("kind") or "notice",
                correlation_id=payload.get("correlation_id") or None,
                parent_msg_id=payload.get("parent_msg_id") or None,
                ttl_seconds=payload.get("ttl_seconds") or 3600,
                now=now.timestamp(),
                plan_root_id=root_id,
            )
        store.submit_watch_trigger(job, source=f"apex:{me}", reason="actor mailbox message")
        return json.dumps(result, sort_keys=True)
    if action == "steer_subgoals":
        subgoals = list(payload["subgoals"]) if "subgoals" in payload else commands.job_subgoals(store, job)
        if "remove" in payload:
            if not 1 <= payload["remove"] <= len(subgoals):
                raise ValueError(f"{job} has no subgoal {payload['remove']}; it has {len(subgoals)}")
            del subgoals[payload["remove"] - 1]
        if payload.get("add"):
            subgoals.append(payload["add"])
        if not commands.set_job_subgoals(store, job, subgoals, note=f"steered by {me}"):
            raise ValueError(f"{job} is not a storm with subgoals")
        return f"{job}'s subgoals are now: " + ("; ".join(f"{n}. {s}" for n, s in enumerate(subgoals, 1)) or "none")
    if action == "discard_plan_items":
        if commands.job_goal(store, job) is None:
            raise ValueError(f"{job} is not a prime with a plan")
        events = discards(work, job, list(payload["items"]), payload["reason"], payload.get("superseded_by"))
        plan_write(work, job, events, f"discard-{me}-{now:%Y%m%d%H%M%S}")
        return f"discarded {', '.join(payload['items'])} from {job}'s plan"
    raise ValueError(f"unknown action {action}")
