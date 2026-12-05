"""Director's Apex actions on storms and conversations across the Firestorm instance."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from firestorm.trackers.tattle import packaged_tracker
from firestorm.watch import commands
from firestorm.watch.config import SUPERVISE

#: The actions carried out here.
ACTIONS = (
    "send_storm_message",
    "steer_subgoals",
    "discard_plan_items",
    "create_storm",
    "start_conversation",
    "close_conversation",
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


def carry_out(work: Any, action: str, payload: dict[str, Any], now: datetime) -> str:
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
        )
        if made["kind"] == "storm":
            return f"started the storm {made['job_id']}"
        return f"started {payload['mode']} conversation {made['conversation_id']}"
    if action == "create_storm":
        from firestorm.bundles.binding import active_bundles, adapter, is_template  # noqa: PLC0415 -- bundles are optional

        template = payload.get("template")
        if template is not None:
            primes = {
                flow["name"]
                for bundle in active_bundles(work.service.instance_root)
                for flowset in bundle.manifest["flowsets"]
                for flow in flowset["flows"]
                if is_template(flow) and adapter(flow) == "prime"
            }
            if template not in primes:
                raise ValueError(
                    f"no applied bundle has a prime template {template}; it has {sorted(primes) or 'none'}"
                )
        project = store.project(work.config.repo)
        if not project or project.get("error") or project["forge"].rstrip("/") != work.config.forgejo_url.rstrip("/"):
            raise ValueError(f"{work.config.repo} has no instance project configuration")
        made = commands.create_supervisor(
            store,
            name=payload["name"],
            title=payload["title"],
            goal=payload["goal"],
            project=project,
            instance_root=work.service.instance_root,
            template=template,
        )
        if payload.get("subgoals"):
            commands.set_job_subgoals(store, made["job_id"], payload["subgoals"], note=f"set by {me} at its start")
        return f"started the storm {made['job_id']}: it runs on its own, from the project's prime template"
    target = payload["job"]
    conversation = None
    if action in ("close_conversation", "answer_consultation", "send_storm_message"):
        conversation = store.conversation(target) or store.conversation_for_job(target)
    if conversation and conversation["job_id"] != me:
        job = conversation["job_id"]
    else:
        job = _other(work, target)
    if action in ("pause_storm", "resume_storm", "cancel_storm", "archive_storm"):
        from firestorm import storms  # noqa: PLC0415

        if action == "archive_storm":
            return storms.archive(store, job, work.service.instance_root)
        said = {"pause_storm": storms.pause, "resume_storm": storms.resume, "cancel_storm": storms.stop}[action](
            store, job
        )
        work.records.event(
            job, f"{me}: {said}" + (f" ({payload['reason']})" if payload.get("reason") else ""), now, ambient=True
        )
        store.submit_watch_trigger(job, source=f"apex:{me}", reason=action)
        return said
    if action == "close_conversation":
        if conversation:
            if sid := payload.get("session_id"):
                session = store.session(sid)
                if not session or session["job_id"] != job:
                    raise ValueError("this conversation has no such session")
            commands.close_conversation(store, conversation["id"])
            return f"closed conversation {conversation['id']}"
        sid = payload.get("session_id") or next(
            (s["id"] for s in store.sessions(job) if s["status"] == "running"), None
        )
        if not sid:
            raise ValueError(f"{job} has no running conversation session")
        commands.close_implementer(store, job, sid)
        return f"closed conversation {job} ({sid})"
    if action == "answer_consultation":
        res = store.answer_consultation_durable(
            job_id=job,
            consultation_id=payload["consultation_id"],
            expected_revision=payload["expected_revision"],
            key=f"apex-consult:{me}:{payload['consultation_id']}:{payload['expected_revision']}",
            option_id=payload.get("option_id"),
            message=payload.get("message") or "",
            ignore=bool(payload.get("ignore", False)),
        )
        store.submit_watch_trigger(job, source=f"apex:{me}", reason="consultation answered")
        return f"consultation {res['consultation_id']} is now {res['state']}"
    if action == "send_storm_message":
        cfg = commands.job_settings(store, job, instance_root=work.service.instance_root)
        sid = payload.get("session_id")
        if not sid and (conversation or cfg.interactive or cfg.apex or cfg.kind != SUPERVISE):
            running = [session["id"] for session in store.sessions(job) if session["status"] == "running"]
            if not running:
                raise ValueError(f"{target} has no running session")
            if len(running) > 1:
                raise ValueError(f"{target} has multiple running sessions; specify session_id")
            [sid] = running
        if sid:
            store.queue_director_message(
                job, sid, f"msg:{me}:{sid}:{int(now.timestamp() * 1000)}", f"{me}: {payload['message']}"
            )
            return f"queued message for session {sid} in {target}"
        work.records.event(job, f"{me} says: {payload['message']}", now)
        store.submit_watch_trigger(job, source=f"apex:{me}", reason="storm message")
        return f"told {job}; its prime hears it on its next wake"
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
