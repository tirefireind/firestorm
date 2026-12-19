"""What a supervisor's head may ask Firestorm for, checked where it asks, and the
supervisor jobs those asks and the director make.

The head calls a tool; the console records one command here and answers at once
that it is queued. The dispatcher takes the commands on its next tick, carries them
out with the forge credential the head never holds, and tells the head what came of
each. A command that cannot be meant is refused here, before anything is queued.
"""

from __future__ import annotations

import ast
import asyncio
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import uuid
from collections.abc import Callable
from dataclasses import asdict, replace
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any
from urllib.parse import urlsplit

from firestorm import storms
from firestorm.bundles.binding import (
    adapter,
    applied_job_settings,
    resolve,
    standing_job_settings,
    standing_targets,
    standing_target_for_job,
)
from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER
from firestorm.chat_models import validate_chat_model
from firestorm.pi_session_import import parse_pi_session
from firestorm.runtime.attachments import attachment_refs
from firestorm.envelopes import command_cause
from firestorm.runtime.paths import control_cwd, driver_directory
from firestorm.runtime.runner_client import DriverClient
from firestorm.titles import normalize_job_title
from firestorm.watch.cases import read_supervisor_usage
from firestorm.watch.config import MAX_GOAL, MAX_SUPERVISOR_TITLE, SUPERVISE, TEXT_ONLY_MODE, WatchConfig, validate_source

BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,119}")
#: The longest brief a task is handed. A brief names the task's part of the goal; the goal and the
#: repository's rules reach the implementer whole, so a long brief only adds the head's own demands.
MAX_BRIEF = 400
MAX_SCOUT_QUESTION, MAX_SCOUT_PATHS = 500, 8


def scout_input(payload: dict[str, Any]) -> tuple[str, list[str], str | None]:
    """Also validate harness effects: custom actions can call search.scout directly."""
    question, paths, item = payload.get("question"), payload.get("paths", []), payload.get("item")
    if (
        not isinstance(question, str)
        or not question.strip()
        or len(question) > MAX_SCOUT_QUESTION
        or any(ord(c) < 32 or ord(c) == 127 for c in question)
    ):
        raise ValueError("scout needs a one-line question of 1–500 characters")
    if not isinstance(paths, list) or len(paths) > MAX_SCOUT_PATHS or not all(_scout_path(p) for p in paths):
        raise ValueError("scout paths must be up to eight clean repository-relative paths")
    if item is not None and (not isinstance(item, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,80}", item)):
        raise ValueError("scout item must be a plan item slug")
    return question.strip(), paths, item


def _scout_path(value: Any) -> bool:
    if not isinstance(value, str) or not 1 <= len(value) <= 300 or any(ord(c) < 32 or c in "\x7f\\" for c in value):
        return False
    path = PurePosixPath(value)
    return bool(path.parts) and not path.is_absolute() and ".." not in path.parts and path.as_posix() == value


def wake_dispatcher(instance_root: Path | None) -> None:
    """Nudge a sleeping dispatcher loop to tick immediately (within ~0.25s)."""
    if instance_root is None:
        return
    try:
        wake = instance_root / "dispatch.wake"
        wake.parent.mkdir(parents=True, exist_ok=True)
        wake.touch(exist_ok=True)
    except OSError:
        pass


def _actions(
    instance_root: Path | None = None,
    job_id: str | None = None,
    *,
    template: str | None = None,
    repository: tuple[str, str] | None = None,
) -> Any:
    """What a prime may ask for: every prime's actions as `prime_actions.star` declares them, and those its
    job's applied Stormfile adds."""
    from firestorm.bundles.actions import for_job, prime_actions  # noqa: PLC0415 -- they read limits from here

    return (
        for_job(instance_root, job_id, template=template, invoke=True, repository=repository)
        if job_id is not None
        else prime_actions()
    )


def _checked(action: str, payload: Any, actions: Any = None) -> dict[str, Any]:
    if action == "set_title" and isinstance(payload, dict) and "title" in payload:
        payload = {**payload, "title": normalize_job_title(payload["title"])}
    payload = (actions or _actions()).check(action, payload)
    if action == "edit_pull" and not ({"title", "body"} & set(payload)):
        raise ValueError("edit_pull changes a title, a body or both")
    return payload


#: A prime's model auditor queues its actions beside its prime's, under this prefix; the dispatcher
#: carries them out only as far as the auditor's authority goes.
WATCHDOG_PREFIX = "watchdog."
WATCHDOG_ACTIONS = ("report_finding", "prune_deadlock", "redrive_prime")


def submit_watchdog(store: Any, *, command_id: str, activation_id: str, action: str, payload: Any) -> dict[str, Any]:
    """Queue a live auditor's action for its prime's dispatcher."""
    if action not in WATCHDOG_ACTIONS:
        raise ValueError(f"the watchdog's actions are {', '.join(WATCHDOG_ACTIONS)}")
    if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
        raise ValueError("a command needs a bounded command id")
    if not isinstance(payload, dict) or len(json.dumps(payload)) > 20000:
        raise ValueError(f"{action} takes a bounded object")
    session = store.session(activation_id)
    if not session or session["persona"] != "watchdog" or session["status"] != "running":
        raise ValueError("this is not a live watchdog activation")
    action = WATCHDOG_PREFIX + action
    digest = hashlib.sha256(json.dumps([action, payload], sort_keys=True).encode()).hexdigest()
    with store.q.transaction(mode="IMMEDIATE"):
        prior = store.wq.supervisor_command(id=command_id)
        if prior:
            if prior.payload_hash != digest:
                raise ValueError("command id reused with different content")
            return {"command_id": command_id, "duplicate": True}
        store.wq.insert_supervisor_command(
            id=command_id,
            job_id=session["job_id"],
            activation_id=activation_id,
            action=action,
            payload=json.dumps(payload),
            payload_hash=digest,
        )
    store.submit_watch_trigger(session["job_id"], source="watchdog", reason=action)
    return {"command_id": command_id, "duplicate": False}


#: What only the director's apex session may do: act on, create or read into another storm or prime.
APEX_ONLY = frozenset(
    {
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
        "steer_goal",
        "queue_plan_item",
        "spawn_supervisor",
        "stop_supervisor",
    }
)

CONVERSATION_APEX_ACTIONS = APEX_ONLY - {"spawn_supervisor", "stop_supervisor"}


def conversation_allows_action(mode: str, action: str) -> bool:
    return (
        action == "set_title"
        or mode in {"summit", "implementer"} and action in CONVERSATION_APEX_ACTIONS
        or mode == "implementer" and action in {"create_branch", "open_pull", "register_pr"}
    )


def conversation_can_finish(store: Any, conversation: dict[str, Any]) -> bool:
    return conversation["mode"] == "implementer" or bool(
        (store.conversation_configuration(conversation["job_id"]) or {}).get("bounded")
    )


def assignment_bucket(action: str, payload: dict[str, Any]) -> str | None:
    if action == "spawn_task":
        if "incident_key" in payload:
            return None  # The dispatcher first checks whether this assignment already exists.
        return "finisher" if "pr" in payload else "implementer"
    if action == "spawn_supervisor":
        return "supervisor"
    return None


def job_template(store: Any, job_id: str) -> str | None:
    """The applied prime template an invoked job explicitly names, when present."""
    return (store.storm_configuration(job_id) or {}).get("options", {}).get("template")


def job_settings(store: Any, job_id: str, *, instance_root: Path | None = None) -> WatchConfig:
    """Effective settings, combining an applied target with its saved operator controls."""
    from firestorm.workflow import OrchestrationWorkflow  # noqa: PLC0415 -- workflow imports this package

    conversation = store.conversation_configuration(job_id)
    row = conversation or store.storm_configuration(job_id)
    if row is None and (bundle := store.current_graph_bundle(job_id)):
        workflow = OrchestrationWorkflow()
        workflow.load(source=bundle["source"], personas=bundle["personas"])
        [row] = workflow.sources.values()
    overrides = store.tunable_overrides(job_id) if instance_root and not conversation else {}
    if instance_root and not conversation:
        direct = standing_target_for_job(instance_root, job_id, store.job(job_id) or {}, overrides=overrides)
        if direct:
            return standing_job_settings(direct, row)
    if row is None:
        raise ValueError("supervisor workflow is unavailable")
    config = replace(row["settings"], id=job_id) if "settings" in row else validate_source(job_id, row["kind"], row["options"])
    return applied_job_settings(instance_root, config, overrides=overrides)


def pr_repair_publisher_settings(
    store: Any, watch_id: str, repo: str, *, instance_root: Path | None, requires_standing_target: bool,
) -> WatchConfig | None:
    """Return the publisher's transport settings only while it admits work for this repo."""
    job = store.job(watch_id)
    if not job or job["state"] in storms.HELD:
        return None
    config = job_settings(store, watch_id, instance_root=instance_root)
    if not config.enabled or config.dry_run or config.repo_key != repo:
        return None
    # A saved config can outlive an applied target. Only a verdict published
    # by a legacy watch can use that config without a live standing binding.
    if requires_standing_target and not config.trigger_bound:
        return None
    return config


#: Each minion a prime can name, what it does, the action invoking it is, and what that takes.
MINION_KINDS: dict[str, dict[str, Any]] = {
    "mend": {
        "rule": "mend_minion",
        "action": "spawn_task",
        "takes": ("title", "brief", "base"),
        "may": ("pr", "item", "rows", "allow_new_tests"),
        "does": "an implementer does one task of your goal and opens one pull request, or finishes pr; "
        "Firestorm follows its pull request up through review, CI and conflicts",
        "attached": "spawn_task and invoke_minion mend now start implementers",
    },
    "rebase": {
        "rule": "rebase_minion",
        "action": "rebase_pull",
        "takes": ("pr",),
        "may": (),
        "does": "rebases an assigned pull request with Git and the ledger rules, then Terra",
        "attached": "rebase_pull and invoke_minion rebase now rebase your pull requests, and a conflict "
        "starts a rebase on its own",
    },
    "review": {
        "rule": "review_minion",
        "action": "request_review",
        "takes": ("pr",),
        "may": ("note",),
        "does": "the review watch for your repository reviews a pull request now, first among reviews",
        "attached": "it serves every prime: invoke_minion review asks it to review a pull request now",
    },
}


def _bundle_minions(instance_root: Path | None) -> list[dict[str, Any]]:
    """Every minion target the instance's applied bundles declare, by name, with its kind."""
    if instance_root is None:
        return []
    from firestorm.bundles.editing import _active, bundle  # noqa: PLC0415 -- bundles are optional here

    found = []
    for flowset, manifest_id in _active(instance_root).items():
        for entry in bundle(instance_root, manifest_id).manifest["flowsets"]:
            if entry["name"] == flowset:
                found.extend(
                    {"name": flow["name"], "kind": kind, "flowset": flowset}
                    for flow in entry["flows"]
                    if (kind := adapter(flow)) in MINION_KINDS
                )
    return found


def minion_catalog(store: Any, job_id: str, instance_root: Path | None = None) -> list[dict[str, Any]]:
    """What a prime can bring online, each with whether it is attached and how it is invoked: the
    minions every prime can name, then the applied bundles' minion targets, by reference."""
    attached = set(job_settings(store, job_id).minions) | {"review"}
    entries = [
        {
            "name": kind,
            "rule": spec["rule"],
            "attached": kind in attached,
            "does": spec["does"],
            "invoke": {"action": spec["action"], "takes": list(spec["takes"]), "may": list(spec["may"])},
        }
        for kind, spec in MINION_KINDS.items()
    ]
    entries += [
        {
            "name": target["name"],
            "rule": MINION_KINDS[target["kind"]]["rule"],
            "kind": target["kind"],
            "flowset": target["flowset"],
            "attached": target["kind"] in attached,
            "does": MINION_KINDS[target["kind"]]["does"],
        }
        for target in _bundle_minions(instance_root)
    ]
    return entries


def minion_kind(store: Any, job_id: str, name: str, instance_root: Path | None = None) -> str:
    """The kind of minion a name in the catalog refers to."""
    for entry in minion_catalog(store, job_id, instance_root):
        if entry["name"] == name:
            return entry.get("kind", name)
    names = ", ".join(entry["name"] for entry in minion_catalog(store, job_id, instance_root))
    raise ValueError(f"there is no minion called {name}; the catalog has {names}")


def attach_minion(
    store: Any, job_id: str, name: str, *, note: str, instance_root: Path | None = None
) -> tuple[str, list[str]]:
    """Bring a minion online for a prime: a new workflow revision naming it. The goal is unchanged, so
    the head keeps its session and its conversation. Returns the kind and every attached minion."""
    from firestorm.watch.config import MINIONS  # noqa: PLC0415 -- config is a leaf; keep the bridge lean

    if store.conversation_for_job(job_id):
        raise ValueError("attaching a minion needs a storm")
    kind = minion_kind(store, job_id, name, instance_root)
    config = job_settings(store, job_id)
    if config.interactive:
        raise ValueError("an interactive implementer has no minions")
    attached = list(config.minions)
    if kind not in MINIONS or kind in attached:
        return kind, attached
    attached = [minion for minion in MINIONS if minion in attached or minion == kind]
    if row := store.storm_configuration(job_id):
        store.revise_storm_configuration(
            job_id, expected_revision=row["revision"], options={**row["options"], "minions": attached}, note=note
        )
        return kind, attached
    bundle = store.graph_bundle(job_id)
    listed = json.dumps(attached)
    source, count = re.subn(
        r"(?m)^(\s*minions = )\[[^\]\n]*\],$", lambda found: f"{found.group(1)}{listed},", bundle["source"], count=1
    )
    if not count:
        source, count = re.subn(
            r'(?m)^(\s*)(role = "supervisor",)$',
            lambda found: f"{found.group(1)}{found.group(2)}\n{found.group(1)}minions = {listed},",
            bundle["source"],
            count=1,
        )
    if not count:
        raise ValueError(f"the workflow of {job_id} names no role to attach minions beside")
    store.add_graph_bundle(
        job_id,
        expected_revision=bundle["revision"],
        source=source,
        persona_refs=bundle["persona_refs"],
        note=note[:200],
    )
    return kind, attached


def _invocation(store: Any, job_id: str, payload: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """invoke_minion, as the action that invokes that minion on its item."""
    kind = minion_kind(store, job_id, payload["minion"])
    spec = MINION_KINDS[kind]
    item = {key: value for key, value in payload.items() if key != "minion"}
    if set(spec["takes"]) - set(item) or set(item) - set(spec["takes"]) - set(spec["may"]):
        raise ValueError(
            f"invoke_minion {kind} takes {', '.join(spec['takes'])}"
            + (f", and optionally {', '.join(spec['may'])}" if spec["may"] else "")
        )
    return spec["action"], _checked(spec["action"], item)


def _require_minion(store: Any, job_id: str, action: str) -> None:
    """A minion's action is refused before it is queued while the minion is not attached."""
    needs = {"spawn_task": "mend", "rebase_pull": "rebase"}.get(action)
    if needs and needs not in job_settings(store, job_id).minions:
        raise ValueError(f"no {needs} minion is attached to {job_id}; attach_minion {needs} first")


def _reserve_assignment(store: Any, dispatch_path: Path | None, job_id: str, bucket: str) -> None:
    config = job_settings(store, job_id, instance_root=dispatch_path.parent if dispatch_path else None)
    if config.allocation is None or not config.enabled:
        raise ValueError("supervisor assignment admission is disabled")
    # Read reservations first. The dispatcher commits a new assignment before
    # releasing its reservation, so a concurrent handoff cannot disappear from both counts.
    pending = store.wq.supervisor_assignment_reservations(job_id=job_id).fetchall()
    usage = read_supervisor_usage(dispatch_path, job_id)
    for row in pending:
        if reserved := assignment_bucket(row.action, json.loads(row.payload)):
            usage[reserved] += 1
    reason = config.allocation.hold_reason(bucket, usage)
    if reason:
        raise ValueError(f"assignment refused before queueing: {reason}")


def submit(
    store: Any,
    *,
    dispatch_path: Path | None,
    command_id: str,
    activation_id: str,
    action: str,
    payload: Any,
    instance_root: Path | None = None,
) -> dict[str, Any]:
    """Queue a live head's command, reserving capacity before committing an assignment. The instance (by
    default, where the dispatch database is) holds the applied bundles that may add actions of the job's own."""
    if not isinstance(command_id, str) or not 1 <= len(command_id) <= 128:
        raise ValueError("a command needs a bounded command id")
    session = store.session(activation_id)
    if not session or session["persona"] not in ("supervisor", INTERACTIVE_IMPLEMENTER) or session["status"] != "running":
        raise ValueError("supervisor or interactive chat activation is not live")
    job_id = session["job_id"]
    conversation = store.conversation_for_job(job_id)
    selected = job_template(store, job_id)
    settings = job_settings(store, job_id)
    actions = _actions(
        instance_root or (dispatch_path.parent if dispatch_path is not None else None),
        None if conversation else job_id,
        template=selected,
        repository=(settings.forgejo_url.rstrip("/"), settings.repo),
    )
    action = actions.aliases.get(action, action)
    if conversation and not (
        conversation_allows_action(conversation["mode"], action)
        or action == "finish" and conversation_can_finish(store, conversation)
    ):
        raise ValueError(f"{action} is unavailable in this conversation")
    if store.fork_metadata(job_id) and action not in {"finish", "set_title", "grade_turn", "record_negative_finding"}:
        # Removing a raw token is not enough if the host can be asked to use it
        # as a confused deputy. Promotion is not a grant of scoped forge authority.
        raise ValueError(f"{action} is unavailable to a local-only fork")
    payload = _checked(action, payload, actions)
    if action == "scout":
        scout_input(payload)
    if action == "dismiss_review" and job_settings(store, job_id).apex:
        raise ValueError("dismiss_review is for the prime that owns the pull request's target branch")
    if action in APEX_ONLY and not job_settings(store, job_id).apex:
        raise ValueError(
            f"{action} is the director's apex session's: a prime keeps to its own storm, and reaches "
            "another only through structured requests such as request_review"
        )
    if action == "invoke_minion":
        action, payload = _invocation(store, job_id, payload)
    if action == "attach_minion":
        minion_kind(store, job_id, payload["minion"])
    _require_minion(store, job_id, action)
    result = _queue(store, dispatch_path, command_id, job_id, activation_id, action, payload, "supervisor")
    wake_dispatcher(instance_root or (dispatch_path.parent if dispatch_path is not None else None))
    return result


EXTERNAL_APEX = "director:apex-mcp"
EXTERNAL_TASK_ACTIONS = frozenset(
    {"spawn_task", "stop_task", "close_pull", "dismiss_review", "track_ledger", "untrack_ledger", "exempt_ledger_rows"}
)


def submit_apex_task(
    store: Any, *, dispatch_path: Path, command_id: str, job_id: str, action: str, payload: dict[str, Any]
) -> dict[str, Any]:
    """Queue a director's scoped task control using the supervisor's own dispatch contract."""
    if action not in EXTERNAL_TASK_ACTIONS or not 1 <= len(command_id) <= 128:
        raise ValueError("invalid Apex task command")
    config = job_settings(store, job_id, instance_root=dispatch_path.parent)
    if config.kind != SUPERVISE or config.interactive or store.conversation_for_job(job_id):
        raise ValueError("a task command needs a prime storm")
    payload = _checked(action, payload)
    _require_minion(store, job_id, action)
    return _queue(store, dispatch_path, command_id, job_id, EXTERNAL_APEX, action, payload, "apex-mcp")


def _queue(
    store: Any,
    dispatch_path: Path | None,
    command_id: str,
    job_id: str,
    activation_id: str,
    action: str,
    payload: dict[str, Any],
    trigger: str,
) -> dict[str, Any]:
    digest = hashlib.sha256(json.dumps([action, payload], sort_keys=True).encode()).hexdigest()
    # Serialize capacity checks and inserts across all broker connections.
    with store.q.transaction(mode="IMMEDIATE"):
        prior = store.wq.supervisor_command(id=command_id)
        if prior:
            if prior.job_id != job_id or prior.payload_hash != digest:
                raise ValueError("command id reused with different content")
            return {"command_id": command_id, "duplicate": True}
        if store.conversation_closed(job_id):
            raise ValueError("this conversation is closed")
        bucket = assignment_bucket(action, payload)
        if bucket is not None:
            _reserve_assignment(store, dispatch_path, job_id, bucket)
        root = store.envelopes.active_root(activation_id)
        if root is None and activation_id == EXTERNAL_APEX and action == "spawn_task":
            at = datetime.now(UTC).timestamp()
            control = command_cause(command_id)
            root = store.envelopes.begin(control, "control", at)
            store.envelopes.finish(control, at)
        if root:
            store.envelopes.link(command_cause(command_id), root)
        store.wq.insert_supervisor_command(
            id=command_id,
            job_id=job_id,
            activation_id=activation_id,
            action=action,
            payload=json.dumps(payload),
            payload_hash=digest,
        )
        conversation = store.conversation_for_job(job_id) if action == "finish" else None
        if conversation and conversation_can_finish(store, conversation):
            # Commit the typed receipt with command deduplication, before the runner can take more input.
            if store.session(activation_id)["status"] != "running":
                raise ValueError("the conversation's activation is no longer running")
            store.q.insert_event(
                job_id=job_id,
                session_id=activation_id,
                kind="conversation_finish_requested",
                body=json.dumps(
                    {
                        "type": "conversation_finish_requested",
                        "command_id": command_id,
                        "summary": payload["summary"],
                        "recorded_at": datetime.now(UTC).isoformat(),
                    }
                ),
            )
            # No result prompt back to the conversation: it would start another turn after finish.
            store.wq.take_supervisor_command(id=command_id)
            return {"command_id": command_id, "duplicate": False}
    store.submit_watch_trigger(job_id, source=trigger, reason=action)
    return {"command_id": command_id, "duplicate": False}


def take(store: Any, job_id: str) -> list[dict[str, Any]]:
    """Claim pending commands and keep them visible until the dispatcher settles them."""
    with store.db:
        # A single dispatcher consumes commands serially. A previous claim still
        # held at the next sweep means its dispatcher was interrupted.
        store.wq.recover_supervisor_reservations(job_id=job_id)
        pending = store.wq.pending_supervisor_commands(job_id=job_id).fetchall()
        for command in pending:
            if store.wq.take_supervisor_command(id=command.id):
                store.wq.reserve_taken_supervisor_command(id=command.id)
    return [{**asdict(command), "payload": json.loads(command.payload)} for command in pending]


def settle(store: Any, command_id: str) -> None:
    with store.db:
        store.wq.settle_supervisor_command(id=command_id)


def _literal(text: str) -> str:
    """A Starlark string literal for any text: control characters but newline and tab dropped."""
    text = "".join(ch for ch in text if ch in "\n\t" or ord(ch) >= 32)
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\t", "\\t") + '"'


#: The settings a project gives a supervisor's source: where its repository is and how it is reached.
PROJECT_SETTINGS = ("forge", "repo", "clone", "login", "credential", "trusted_ref")


def job_goal(store: Any, job_id: str) -> str | None:
    """A prime's current goal, where it has one."""
    if row := store.storm_configuration(job_id):
        return row["options"].get("goal")
    bundle = store.graph_bundle(job_id)
    found = re.search(r'(?m)^\s*goal = ("(?:[^"\\]|\\.)*"),$', bundle["source"]) if bundle else None
    return ast.literal_eval(found.group(1)) if found else None


def set_job_goal(store: Any, job_id: str, goal: str, *, note: str) -> bool:
    """Restate a prime's goal as a new workflow revision. Its head, told a goal that no longer stands,
    is re-driven on a fresh session at its next sweep. False if the job has no goal to restate."""
    if row := store.storm_configuration(job_id):
        if "goal" not in row["options"]:
            return False
        store.revise_storm_configuration(
            job_id, expected_revision=row["revision"], options={**row["options"], "goal": goal}, note=note
        )
        return True
    bundle = store.graph_bundle(job_id)
    found = re.search(r'(?m)^(\s*goal = )("(?:[^"\\]|\\.)*"),$', bundle["source"]) if bundle else None
    if not found:
        return False
    source = bundle["source"][: found.start(2)] + _literal(goal) + bundle["source"][found.end(2) :]
    store.add_graph_bundle(
        job_id,
        expected_revision=bundle["revision"],
        source=source,
        persona_refs=bundle["persona_refs"],
        note=note[:200],
    )
    return True


def job_resources(store: Any, job_id: str, *, instance_root: Path | None = None) -> dict[str, Any]:
    """What a job's agents work with."""
    config = job_settings(store, job_id, instance_root=instance_root)
    return {
        "repo": config.repo,
        "trusted_ref": config.trusted_ref,
        "minions": list(config.minions),
        "readable": [str(path) for path in config.readable_paths],
        "slots": config.slots,
        "tokens": config.allocation.tokens if config.allocation else None,
        "limits": dict(config.allocation.limits) if config.allocation else {},
    }


def job_subgoals(store: Any, job_id: str) -> list[str]:
    """A prime's numbered subgoals as its current workflow revision states them."""
    return list(job_settings(store, job_id).subgoals)


def set_job_subgoals(store: Any, job_id: str, subgoals: list[str], *, note: str) -> bool:
    """Restate a prime's subgoals as a new workflow revision. Its goal is unchanged, so its head keeps
    its session and hears the new list, as superseding the old, on its next wake."""
    from firestorm.watch.config import MAX_SUBGOAL, MAX_SUBGOALS  # noqa: PLC0415 -- config is a leaf

    subgoals = [str(subgoal).strip() for subgoal in subgoals]
    if len(subgoals) > MAX_SUBGOALS or any(
        not subgoal or "\n" in subgoal or len(subgoal) > MAX_SUBGOAL for subgoal in subgoals
    ):
        raise ValueError(
            f"a prime has at most {MAX_SUBGOALS} subgoals, each one line of at most {MAX_SUBGOAL} characters"
        )
    if row := store.storm_configuration(job_id):
        if "goal" not in row["options"]:
            return False
        store.revise_storm_configuration(
            job_id, expected_revision=row["revision"], options={**row["options"], "subgoals": subgoals}, note=note
        )
        return True
    bundle = store.graph_bundle(job_id)
    if bundle is None or job_goal(store, job_id) is None:
        return False
    listed = "[" + ", ".join(_literal(subgoal) for subgoal in subgoals) + "]"
    source, count = re.subn(
        r"(?m)^(\s*subgoals = )\[.*\],$", lambda found: f"{found.group(1)}{listed},", bundle["source"], count=1
    )
    if not count:
        source, count = re.subn(
            r'(?m)^(\s*)(goal = "(?:[^"\\]|\\.)*",)$',
            lambda found: f"{found.group(1)}{found.group(2)}\n{found.group(1)}subgoals = {listed},",
            bundle["source"],
            count=1,
        )
    if not count:
        return False
    store.add_graph_bundle(
        job_id,
        expected_revision=bundle["revision"],
        source=source,
        persona_refs=bundle["persona_refs"],
        note=note[:200],
    )
    return True


#: How an agent started from the console works. The default is a detached chat session
#: (`implementer`) with both coding tools and Apex storm-control tools; storms (`prime`) are
#: started explicitly against a Starlark template.
AGENT_MODES: dict[str, dict[str, Any]] = {
    "implementer": {
        "label": "Chat",
        "minions": [],
        "tokens": 1,
        "interactive": True,
        "apex": True,
        "subgoals": [],
        "does": "Detached chat session on its own branch of this project: read, edit, run tests, "
        "and inspect or manage storms across Firestorm.",
    },
    "summit": {
        "label": "Apex (read-only)",
        "minions": [],
        "apex": True,
        "subgoals": [],
        "does": "Detached read-only Apex conversation that inspects and steers storms across Firestorm.",
    },
    "investigate": {
        "label": "Investigate (read-only)",
        "minions": [],
        "subgoals": ["Investigate and report what you find; change nothing."],
        "does": "Detached read-only conversation over the checkout, CI, history and sessions; changes nothing.",
    },
    "prime": {
        "label": "Drive a goal (a new storm)",
        "minions": None,
        "subgoals": [],
        "does": "Start a new autonomous storm from a Starlark prime template (from this project's "
        "Stormfile or an explicitly chosen global template).",
    },
}


def _project_repo_spec(project: dict[str, Any]) -> dict[str, Any]:
    forge = project["forge"].rstrip("/")
    repo = project["name"]
    return {
        "kind": "git_repo",
        "name": repo.split("/")[-1],
        "forge": forge,
        "repo": repo,
        "clone": project.get("clone") or f"{forge}/{repo}.git",
        "trusted_ref": project.get("trusted_ref") or "trunk",
    }


def _default_supervisor_defaults() -> dict[str, Any]:
    """Structured actor/prompt/input defaults for detached conversations and Starlark storms."""
    from firestorm.bundles.personas import default_persona  # noqa: PLC0415

    sup_cfg, sup_tpl = default_persona("supervisor")
    mend_cfg, mend_tpl = default_persona("mender", "prompts/implementer.md.j2")
    return {
        "templates": {"supervisor": sup_tpl, "mender": mend_tpl, INTERACTIVE_IMPLEMENTER: mend_tpl},
        "inputs": {
            "supervisor": [
                "job", "title", "goal", "parent", "repo", "forge_url", "trusted_ref", "trusted_sha",
                "checkout", "readable", "branch_prefix", "login", "slots", "resumed", "state",
            ],
            "mender": [
                "repo", "goal", "span", "label", "brief", "branch", "trusted_ref", "trusted_sha",
                "attempts", "login", "author_name", "author_email", "push_url", "hold_label",
                "branch_sha", "follow_up", "resumed", "wip",
            ],
        },
        "actors": {
            "supervisor": {**sup_cfg, "tool_timeouts": {"default": 120}},
            "mender": {**mend_cfg, "tool_timeouts": {"default": 1800, "bash": 3600}},
            INTERACTIVE_IMPLEMENTER: {**mend_cfg, "tool_timeouts": {"default": 1800, "bash": 3600}},
        },
    }


def _supervisor_options(
    *,
    job_id: str,
    title: str,
    goal: str,
    project: dict[str, Any],
    parent: str = "",
    readable: list[str] | None = None,
    minions: list[str] | None = None,
    subgoals: list[str] | None = None,
    tokens: int | None = None,
    apex: bool = False,
    interactive: bool = False,
    initial_prompt: str | None = None,
    template: str | None = None,
    chat_model: dict[str, str] | None = None,
    compact_at_tokens: int | None = None,
    attachments: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    repo_spec = _project_repo_spec(project)
    author_login = os.environ.get("FIRESTORM_AUTHOR_LOGIN", "claude")
    author_name = os.environ.get("FIRESTORM_AUTHOR_NAME", author_login)
    author_email = os.environ.get("FIRESTORM_AUTHOR_EMAIL", f"{author_login}@claude.ai")
    branch_ns = os.environ.get("FIRESTORM_BRANCH_PREFIX", "arrdem").strip("/")
    options: dict[str, Any] = {
        "title": title,
        "goal": goal,
        "parent": parent,
        "forge": repo_spec["forge"],
        "repo": repo_spec["repo"],
        "clone": repo_spec["clone"],
        "login": author_login,
        "credential": "env:FIRESTORM_AUTHOR_TOKEN",
        "role": "supervisor",
        "trusted_ref": repo_spec["trusted_ref"],
        "every_seconds": 60,
        "slots": 4,
        "allocation": {"tokens": int(tokens) if tokens is not None else 4},
        "readable": [str(Path(path).expanduser()) for path in readable or []],
        "repair": {
            "branch_prefix": f"{branch_ns}/{job_id}-" if branch_ns else f"{job_id}-",
            "author_name": author_name,
            "author_email": author_email,
            "max_pull_requests": 3,
            "burnin_days": 1,
            "max_open": 12,
        },
        "follow_up": {"max_rounds": 5, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
        "retry": {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2},
    }
    if apex:
        options["apex"] = True
    if interactive:
        options["interactive"] = True
    if minions is not None:
        options["minions"] = list(minions)
    if subgoals:
        options["subgoals"] = list(subgoals)
    if initial_prompt is not None:
        options["initial_prompt"] = initial_prompt
    if template is not None:
        options["template"] = template
    if chat_model is not None:
        options["chat_model"] = validate_chat_model(chat_model)
    if compact_at_tokens is not None:
        options["compact_at_tokens"] = compact_at_tokens
    if attachments:
        options["attachments"] = attachment_refs(attachments)
    return options


def supervisor_source(
    template: str,
    *,
    job_id: str,
    title: str,
    goal: str,
    parent: str = "",
    readable: list[str] | None = None,
    project: dict[str, str] | None = None,
    minions: list[str] | None = None,
    subgoals: list[str] | None = None,
    tokens: int | None = None,
    apex: bool = False,
    interactive: bool = False,
    initial_prompt: str | None = None,
) -> str:
    """The packaged supervisor workflow, made this supervisor's: its name, goal, parent,
    readable paths and branch namespace, and the project it works in when not the packaged one.
    What it runs is this revision, edited in the console after."""
    replaced = {
        'workflow("sv-template"': f"workflow({_literal(job_id)}",
        'goal = "Wait for the director\'s goal."': f"goal = {_literal(goal)}",
        'title = "Template"': f"title = {_literal(title)}",
        'parent = ""': f"parent = {_literal(parent)}",
        '"branch_prefix": "arrdem/sv-template-"': f'"branch_prefix": {_literal(f"arrdem/{job_id}-")}',
        "readable = []": "readable = [" + ", ".join(_literal(path) for path in readable or []) + "]",
    }
    source = template
    for old, new in replaced.items():
        if source.count(old) != 1:
            raise ValueError(f"the packaged supervisor workflow has no single {old!r} to fill in")
        source = source.replace(old, new)
    for key, value in ({"repo": project["name"], **project} if project else {}).items():
        if key not in PROJECT_SETTINGS:
            continue
        source, count = re.subn(
            rf'(?m)^(\s*{key} = )"[^"]*",', lambda match: f"{match.group(1)}{_literal(value)},", source, count=1
        )
        if count != 1:
            raise ValueError(f"the packaged supervisor workflow has no {key} to fill in")
    # What a mode makes of the prime: each beside the setting it qualifies.
    for pattern, line in (
        (r'(?m)^(\s*)(parent = "(?:[^"\\]|\\.)*",)$', "apex = True," if apex else None),
        (r'(?m)^(\s*)(role = "supervisor",)$', None if minions is None else f"minions = {json.dumps(minions)},"),
        (
            r'(?m)^(\s*)(goal = "(?:[^"\\]|\\.)*",)$',
            "subgoals = [" + ", ".join(_literal(subgoal) for subgoal in subgoals) + "]," if subgoals else None,
        ),
    ):
        if line is not None:
            source, count = re.subn(
                pattern, lambda found: f"{found.group(1)}{found.group(2)}\n{found.group(1)}{line}", source, count=1
            )
            if count != 1:
                raise ValueError(f"the packaged supervisor workflow has nowhere to put {line.split(' =')[0]}")
    if interactive:
        source = source.replace('role = "supervisor",', 'role = "supervisor",\n    interactive = True,', 1)
    if tokens is not None:
        source, count = re.subn(
            r'allocation = \{"tokens": \d+\}', f'allocation = {{"tokens": {int(tokens)}}}', source, count=1
        )
        if count != 1:
            raise ValueError("the packaged supervisor workflow names no allocation")
    if initial_prompt is not None:
        opening = json.dumps(initial_prompt, ensure_ascii=False)
        source = source.replace("    apex = True,\n", f"    apex = True,\n    initial_prompt = {opening},\n", 1)
    return source


def create_supervisor(
    store: Any,
    *,
    name: str,
    title: str,
    goal: str,
    parent: str = "",
    readable: list[str] | None = None,
    project: dict[str, Any] | None = None,
    mode: str = "prime",
    apex: bool = False,
    instance_root: Path | None = None,
    template: str | None = None,
    chat_model: dict[str, str] | None = None,
    compact_at_tokens: int | None = None,
    attachments: list[dict[str, Any]] | None = None,
    initial_prompt: str | None = None,
    subgoals: list[str] | None = None,
    parent_job_id: str | None = None,
    root_id: str | None = None,
) -> dict[str, Any]:
    """Start a supervisor on its own goal with an applied Starlark prime template for the project."""
    payload = _checked(
        "spawn_supervisor", {"name": name, "title": title, "goal": goal, **({"readable": readable} if readable else {})}
    )
    job_id = f"sv-{payload['name']}"
    if store.job(job_id):
        raise ValueError(f"there is already a job {job_id}")
    if mode not in AGENT_MODES:
        raise ValueError(f"mode is one of {', '.join(AGENT_MODES)}")
    if project is None:
        raise ValueError("starting a storm requires a registered project")
    shape = AGENT_MODES[mode]
    minions = shape["minions"]
    repo_spec = _project_repo_spec(project)
    if instance_root is not None:
        found = resolve(
            instance_root,
            job_id,
            repository=(repo_spec["forge"], repo_spec["repo"]),
            project_repo=repo_spec,
            template=template,
            invoke=True,
        )
        if found is None:
            if template is not None:
                raise ValueError(f"storm template {template!r} is not applied for {repo_spec['repo']}")
            raise ValueError(
                f"no storm template is applied for {repo_spec['repo']}; add a Stormfile or name a global storm template"
            )
        if mode == "prime" and job_id in found.target["attr"].get("catch_up_jobs", []):
            if not found.target["attr"].get("rebase_ref"):
                raise ValueError("topic catch-up needs a rebase minion on the prime template")
            minions = ["mend", "rebase"]
    elif template is not None:
        raise ValueError("the named prime template is not applied to this repository")
    options = _supervisor_options(
        job_id=job_id,
        title=title,
        goal=goal,
        project=project,
        parent=parent,
        readable=readable,
        minions=minions,
        subgoals=subgoals if subgoals is not None else shape["subgoals"],
        tokens=shape.get("tokens"),
        apex=apex or bool(shape.get("apex")),
        interactive=bool(shape.get("interactive")),
        initial_prompt=initial_prompt,
        template=template,
        chat_model=chat_model,
        compact_at_tokens=compact_at_tokens,
        attachments=attachments,
    )
    tracker = "goal:" + repo_spec["repo"]
    store.register_storm_config(
        job_id,
        title,
        tracker,
        options=options,
        defaults=_default_supervisor_defaults(),
        parent_job_id=parent_job_id,
        root_id=root_id,
    )
    wake_dispatcher(instance_root)
    return {"job_id": job_id, "configuration_revision": 1}


def create_agent(
    store: Any,
    *,
    task: str,
    readable: list[str] | None = None,
    project: str | None = None,
    mode: str = "implementer",
    template: str | None = None,
    instance_root: Path | None = None,
    chat_model: dict[str, str] | None = None,
    compact_at_tokens: int | None = None,
    attachments: list[dict[str, Any]] | None = None,
    started_by: str | None = None,
    bounded: bool = False,
    parent_job_id: str | None = None,
    root_id: str | None = None,
) -> dict[str, Any]:
    """Start a project chat or a Starlark storm, optionally as a descendant of its caller."""
    from firestorm.names import generate  # noqa: PLC0415 -- names is a leaf; keep commands' imports lean

    if not isinstance(task, str) or not task.strip():
        raise ValueError("describe the task")
    text_only = mode == TEXT_ONLY_MODE
    if not text_only and mode not in AGENT_MODES:
        raise ValueError(f"mode is one of {', '.join((*AGENT_MODES, TEXT_ONLY_MODE))}")
    if bounded and (not started_by or mode in {TEXT_ONLY_MODE, "prime"}):
        raise ValueError("bounded completion requires a conversation delegated by Apex")
    if text_only and (readable or template is not None):
        raise ValueError("a text-only session cannot take extra paths or a storm template")
    if len(task) > MAX_GOAL:
        raise ValueError(f"the opening message is limited to {MAX_GOAL} characters")
    if project:
        chosen = store.project(project)
        if chosen is None:
            raise ValueError(f"there is no project {project}")
    else:
        valid = [item for item in store.projects() if not item.get("error")]
        if not valid:
            raise ValueError("no projects are configured; add a project checkout first")
        if len(valid) > 1:
            raise ValueError("pick a project")
        chosen = valid[0]
    if chosen.get("error"):
        raise ValueError(chosen["error"])
    prefix = "sv" if mode == "prime" else "conv"
    for _ in range(16):
        name = generate()
        owner_id = f"{prefix}-{name}"
        if not store.job(owner_id):
            break
    else:
        raise ValueError("no free daemon name; try again")
    brief = task.strip()
    title = brief.splitlines()[0].strip()[:MAX_SUPERVISOR_TITLE]
    if mode == "prime":
        made = create_supervisor(
            store,
            name=name,
            title=title,
            goal=task,
            readable=readable,
            project=chosen,
            template=template,
            instance_root=instance_root,
            chat_model=chat_model,
            compact_at_tokens=compact_at_tokens,
            attachments=attachments,
            parent_job_id=parent_job_id,
            root_id=root_id,
        )
        return {**made, "kind": "storm", "url": f"/jobs/{owner_id}"}

    shape = {"subgoals": []} if text_only else AGENT_MODES[mode]
    summit = mode == "summit"
    apex = bool(shape.get("apex"))
    options = _supervisor_options(
        job_id=owner_id,
        title=title,
        goal="Respond to the director's messages in this Apex session." if summit else brief,
        project=chosen,
        readable=readable,
        minions=[],
        subgoals=shape["subgoals"],
        tokens=shape.get("tokens"),
        apex=apex,
        interactive=bool(shape.get("interactive")),
        initial_prompt=task if summit else None,
        chat_model=chat_model,
        compact_at_tokens=compact_at_tokens,
        attachments=attachments,
    )
    if text_only:
        # Persist the launch restriction so reopens and other dispatch processes enforce it too.
        options["text_only"] = True
    store.register_conversation_config(
        owner_id,
        title,
        mode,
        options=options,
        defaults=_default_supervisor_defaults(),
        started_by=started_by,
        bounded=bounded,
        original_assignment=task,
        parent_job_id=parent_job_id,
        root_id=root_id,
    )
    wake_dispatcher(instance_root)
    return {
        "kind": "conversation",
        "conversation_id": owner_id,
        "job_id": owner_id,
        "url": f"/conversations/{owner_id}",
    }


def import_pi_conversation(
    store: Any,
    *,
    project: str,
    session_jsonl: str,
    instance_root: Path,
    title: str | None = None,
    mode: str = "implementer",
    apex: bool = False,
) -> dict[str, Any]:
    """Stage an idle Pi head and publish its conversation only once it is resumable."""
    from firestorm.driver.scheduler import DispatchStore  # noqa: PLC0415 -- dispatch depends on commands

    if not isinstance(project, str) or not project.strip():
        raise ValueError("project must name a mounted project")
    chosen = store.project(project)
    if chosen is None:
        raise ValueError(f"there is no project {project}")
    if chosen.get("error"):
        raise ValueError(chosen["error"])
    if mode not in ("implementer", "investigate", "summit"):
        raise ValueError("mode must be implementer, investigate, or summit")
    if type(apex) is not bool or (mode == "summit" and not apex):
        raise ValueError("apex must be a boolean; summit mode requires apex=true")
    title = normalize_job_title("Imported Pi session" if title is None else title)
    imported = parse_pi_session(session_jsonl)

    slug = uuid.uuid4().hex[:12]
    owner_id, activation_id = f"conv-import-{slug}", f"import-{slug}"
    goal = "Continue the imported Pi conversation when the director sends a message."
    options = _supervisor_options(
        job_id=owner_id, title=title, goal=goal, project=chosen,
        interactive=mode == "implementer", apex=apex, minions=[], tokens=1,
        initial_prompt=goal if mode == "summit" else None,
    )
    activation_root = instance_root / "activations" / activation_id
    session_file = activation_root / "pi-session" / f"imported_{imported.id}.jsonl"
    workspace = instance_root / "watch" / owner_id / "head"
    # Read-only heads launch Pi from the private sandbox cwd, not the checkout.
    transcript = imported.for_workspace(workspace if options.get("interactive") else control_cwd(session_file.parent))
    now = datetime.now(UTC).isoformat()
    dispatch = DispatchStore(instance_root / "dispatch.sqlite3", migrate=False)
    try:
        activation_root.mkdir(parents=True, mode=0o700)
        recorded = False
        try:
            session_file.parent.mkdir(mode=0o700)
            session_file.write_text(transcript, encoding="utf-8")
            # Commit the scheduler head before publishing the owner. The dispatcher
            # cannot admit a head for an owner it cannot see. No Git checkout,
            # runner, leases, or initial prompt are created until a real wake.
            with dispatch.watches.q.transaction(mode="IMMEDIATE") as tx:
                tx.insert_supervisor_head(
                    activation_id=activation_id, watch_id=owner_id, session_root=activation_id,
                    started_at=now, goal_digest=hashlib.sha256(goal.encode()).hexdigest(),
                )
                tx.finish_supervisor_head(
                    activation_id=activation_id, state="hibernated", detail="Imported Pi session", finished_at=now,
                )
            recorded = True
            store.register_conversation_config(
                owner_id, title, mode, options=options, defaults=_default_supervisor_defaults(),
                imported_session=(activation_id, session_file.resolve(), imported),
            )
        except Exception:
            if recorded:
                with dispatch.watches.q.transaction(mode="IMMEDIATE") as tx:
                    tx.discard_import_head(activation_id=activation_id, watch_id=owner_id)
            shutil.rmtree(activation_root)
            raise
    finally:
        dispatch.db.close()
    return {"kind": "conversation", "conversation_id": owner_id, "job_id": owner_id,
            "session_id": activation_id, "url": f"/conversations/{owner_id}"}


def _with_chat_model(source: str, chat_model: dict[str, str] | None) -> str:
    if chat_model is None:
        return source
    choice = json.dumps(validate_chat_model(chat_model), sort_keys=True)
    return source.replace('role = "supervisor",', f'role = "supervisor",\n    chat_model = {choice},', 1)


def close_conversation(store: Any, conversation_id: str) -> None:
    store.close_conversation(conversation_id)


async def idle_conversation_sessions(
    store: Any, job_id: str, instance_root: Path, *, driver=DriverClient
) -> tuple[str, ...] | None:
    """Return the probed session IDs, or None if a runner is busy or cannot confirm it is idle."""
    sessions = store.active_conversation_sessions(job_id)
    for sid in sessions:
        try:
            socket = driver_directory(instance_root / "activations", sid) / "driver.sock"
            summary = await asyncio.wait_for(driver(socket).summary(), timeout=5)
        except (OSError, RuntimeError, TimeoutError, ValueError):
            return None
        phase = summary.get("agent_phase")
        if (
            summary.get("phase", "running") != "running"
            or not (phase == "settled" or (phase == "idle" and summary.get("activation_started")))
            or summary.get("is_streaming")
            or summary.get("active_tools")
            or summary.get("pending_messages")
        ):
            return None
    return sessions


async def close_child_conversation(
    store: Any,
    conversation: dict[str, Any],
    *,
    caller: str,
    instance_root: Path,
    has_pending_mail: Callable[[str], bool],
    force: bool = False,
    driver=DriverClient,
) -> None:
    """Close only a conversation created by this Apex; force bypasses idleness, not ownership."""
    job_id = conversation["job_id"]
    if job_id == caller:
        raise ValueError("an Apex cannot close its own conversation")
    if (store.conversation_configuration(job_id) or {}).get("started_by") != caller:
        raise ValueError("an Apex can only close a conversation it started")
    if store.conversation_closed(job_id):
        return
    idle = None if force else await idle_conversation_sessions(store, job_id, instance_root, driver=driver)
    if not force and idle is None:
        raise ValueError("conversation is busy or its runner is unavailable; use force to close it")
    # Recheck mail under the same console transaction as the close, after the async runner probe.
    closed = store.close_conversation(conversation["id"], idle_sessions=idle, has_pending_mail=has_pending_mail)
    if not closed and not store.conversation_closed(job_id):
        raise ValueError(
            "conversation has pending input or pending actor mailbox messages, "
            "or its active session changed; use force to close it"
        )
    wake_dispatcher(instance_root)


def promote_conversation(
    store: Any,
    conversation_id: str,
    *,
    goal: str | None = None,
    title: str | None = None,
    template: str | None = None,
    instance_root: Path | None = None,
) -> dict[str, Any]:
    """Promote a detached conversation into a semi-autonomous storm against a Starlark template."""
    if store.fork_metadata(conversation_id):
        raise ValueError("cannot promote a local-only fork until autonomous Git is isolated")
    conversation = store.conversation(conversation_id)
    if conversation is None:
        raise ValueError(f"there is no conversation {conversation_id}")
    if instance_root is not None:
        project = store.project(conversation["project"])
        repo_spec = _project_repo_spec(project) if project and not project.get("error") else None
        found = resolve(
            instance_root,
            conversation["job_id"],
            repository=(conversation["forge"].rstrip("/"), conversation["project"]),
            project_repo=repo_spec,
            template=template,
            invoke=True,
        )
        if found is None:
            if template is not None:
                raise ValueError(f"storm template {template!r} is not applied for {conversation['project']}")
            raise ValueError(
                f"no storm template is applied for {conversation['project']}; add a Stormfile or name a global storm template"
            )
    promoted = store.promote_conversation(conversation_id, goal=goal, title=title, template=template)
    store.submit_watch_trigger(promoted["job_id"], source="console", reason="promoted to storm")
    wake_dispatcher(instance_root)
    return promoted


def demote_storm(store: Any, job_id: str, *, instance_root: Path | None = None) -> dict[str, Any]:
    """Pause a storm's autonomy and convert it back into an interactive chat session."""
    demoted = store.demote_storm(job_id)
    store.submit_watch_trigger(job_id, source=storms.DETACH_CONVERSATION_TRIGGER, reason="demoted to chat")
    wake_dispatcher(instance_root)
    return demoted


def fork_conversation(
    store: Any, conversation_id: str, *, at_seq: int | None = None, instance_root: Path | None = None
) -> dict[str, Any]:
    """Fork a detached conversation, never its runner, queued inputs or autonomous work."""
    conversation = store.conversation(conversation_id)
    if conversation is None:
        raise ValueError(f"there is no conversation {conversation_id}")
    return _fork_execution(store, conversation["job_id"], at_seq=at_seq, instance_root=instance_root)


def fork_storm(
    store: Any, job_id: str, *, at_seq: int | None = None, instance_root: Path | None = None
) -> dict[str, Any]:
    """Fork a goal storm into a NEW interactive implementer conversation, not a storm."""
    job = store.job(job_id)
    if job is None or store.conversation_for_job(job_id) or not job["tracker"].startswith("goal:"):
        raise ValueError(f"there is no goal storm {job_id}")
    return _fork_execution(store, job_id, at_seq=at_seq, instance_root=instance_root)


def _fork_path(root: Path, *parts: str) -> Path:
    """Do not follow persisted paths outside this instance, including internal symlinks."""
    path = root
    for part in parts:
        if not part or part in {".", ".."} or "/" in part or "\\" in part:
            raise ValueError("unsafe fork artifact path")
        path = path / part
        if path.is_symlink():
            raise ValueError("fork artifacts must not contain symlinks")
    if not path.resolve().is_relative_to(root):
        raise ValueError("fork artifact is outside the instance")
    return path


def _fork_remote_url(value: str) -> str:
    url = urlsplit(value)
    if url.scheme in {"http", "https"}:
        # Credentials may be embedded in either a forge API URL or a clone URL.
        return url._replace(netloc=url.netloc.rsplit("@", 1)[-1], query="", fragment="").geturl()
    return value


def _fork_git(repo: Path, *args: str) -> str:
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"GIT_DIR", "GIT_COMMON_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE"}
    }
    try:
        result = subprocess.run(
            ["git", "-c", "core.hooksPath=/dev/null", "-C", str(repo), *args],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError("fork git operation did not finish") from exc
    if result.returncode:
        raise ValueError(f"fork git {args[0]} failed: {result.stderr.strip()[-300:]}")
    return result.stdout.strip()


def _fork_message_fingerprint(message: dict[str, Any]) -> dict[str, Any]:
    """Apply the runner journal's user-image redaction, without weakening other fields.

    Image bytes remain only in Pi JSONL. Timestamps, text, MIME type, content order,
    and all other metadata still participate; multiple matches fail closed.
    """
    fingerprint = json.loads(json.dumps(message))
    if fingerprint.get("role") == "user" and isinstance(fingerprint.get("content"), list):
        for part in fingerprint["content"]:
            if isinstance(part, dict) and part.get("type") == "image":
                part.pop("data", None)
    return fingerprint


def _fork_transcript(
    directory: Path, events: list[dict[str, Any]], *, new_session_id: str, cwd: Path
) -> tuple[str, list[dict[str, Any]], str | None]:
    """Copy an inclusive persisted entry-ID prefix, NOT seq JSONL lines or wall-clock time.

    A live Pi writer may already be ahead of the console, or halfway through its last line.
    Complete entries through the last entry_appended ID or uniquely matched message_end/
    compaction_end at the pinned cutoff are copied. Missing/ambiguous mappings, broken ancestry and
    outstanding tool calls fail closed.
    """
    files = list(directory.glob("*.jsonl"))
    identities = [event["body"].get("pi", {}) for event in events if event["kind"] == "runner_ready"]
    identity = next((item.get("sessionId") for item in reversed(identities) if item.get("sessionId")), None)
    if identity:
        files = [path for path in files if path.name.endswith(f"_{identity}.jsonl")]
    if len(files) != 1:
        raise ValueError("the parent Pi transcript is unavailable or ambiguous")
    source = _fork_path(directory.resolve(), files[0].name)
    # O_NOFOLLOW also closes the final-component symlink race after path validation.
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("the parent Pi transcript must be a regular file")
        data = stream.read()
    lines = data.splitlines(keepends=True)
    if not lines:
        raise ValueError("the parent Pi transcript is empty")
    try:
        header = json.loads(lines[0])
    except (ValueError, UnicodeError) as exc:
        raise ValueError("invalid Pi transcript header") from exc
    if not isinstance(header, dict) or header.get("type") != "session":
        raise ValueError("invalid Pi transcript header")
    markers = [
        event for event in events
        if event["kind"] in {"entry_appended", "message_end"}
        or (event["kind"] == "compaction_end"
            and not event["body"].get("aborted") and not event["body"].get("errorMessage"))
    ]
    marker = markers[-1] if markers else None
    marked_entry = marker["body"].get("entry") if marker and marker["kind"] == "entry_appended" else None
    cutoff = marked_entry.get("id") if isinstance(marked_entry, dict) else None
    message_cutoff = (
        marker["body"].get("fork_message", marker["body"].get("message"))
        if marker and marker["kind"] == "message_end"
        else None
    )
    compaction = marker["body"].get("result") if marker and marker["kind"] == "compaction_end" else None
    if marker and marker["kind"] == "compaction_end":
        if (not isinstance(compaction, dict) or not isinstance(compaction.get("summary"), str)
                or not isinstance(compaction.get("firstKeptEntryId"), str)
                or type(compaction.get("tokensBefore")) is not int):
            raise ValueError("the compaction cutoff has no complete persisted-entry mapping")
    elif marker and cutoff is None and not isinstance(message_cutoff, dict):
        raise ValueError("the transcript cutoff has no entry ID or complete message")
    if message_cutoff is not None or compaction is not None:
        matches = []
        for line in lines[1:]:
            if not line.endswith(b"\n"):
                break
            try:
                candidate = json.loads(line)
            except (ValueError, UnicodeError):
                break  # A live writer's incomplete tail is not part of this snapshot.
            if not isinstance(candidate, dict):
                continue
            if compaction is not None:
                matched = candidate.get("type") == "compaction" and all(
                    candidate.get(field) == compaction[field] for field in ("summary", "firstKeptEntryId", "tokensBefore")
                )
            else:
                message = candidate.get("message")
                matched = isinstance(message, dict) and (
                    _fork_message_fingerprint(message) == _fork_message_fingerprint(message_cutoff)
                )
            if matched:
                matches.append(candidate.get("id"))
        if len(matches) != 1 or not isinstance(matches[0], str):
            raise ValueError("the persisted transcript cutoff is unavailable or ambiguous in the Pi JSONL")
        cutoff = matches[0]
    copied, seen, pending = [], set(), set()
    found = marker is None
    if marker is not None:
        for line in lines[1:]:
            if not line.endswith(b"\n"):
                break
            try:
                entry = json.loads(line)
            except (ValueError, UnicodeError) as exc:
                raise ValueError("invalid Pi transcript entry") from exc
            if not isinstance(entry, dict) or not isinstance(entry.get("id"), str):
                raise ValueError("invalid Pi transcript entry ID")  # noqa: TRY004 -- API validation
            if entry["id"] in seen or (entry.get("parentId") is not None and entry["parentId"] not in seen):
                raise ValueError("broken Pi transcript ancestry")
            seen.add(entry["id"])
            message = entry.get("message", {})
            if not isinstance(message, dict):
                raise ValueError("invalid Pi transcript message")  # noqa: TRY004 -- API validation
            if message.get("role") == "assistant":
                for item in message.get("content", []):
                    if isinstance(item, dict) and item.get("type") == "toolCall":
                        if not isinstance(item.get("id"), str):
                            raise ValueError("invalid Pi tool call ID")
                        pending.add(item["id"])
            elif message.get("role") == "toolResult":
                pending.discard(message.get("toolCallId"))
            copied.append(entry)
            if entry["id"] == cutoff:
                found = True
                break
    if not found:
        raise ValueError("the persisted transcript cutoff is unavailable in the Pi JSONL")
    if pending:
        raise ValueError("cannot fork a transcript with outstanding tool calls; choose a settled cutoff")
    # Retain the original cwd as provenance, never as the new session's cwd.
    source_cwd = header.get("cwd")
    header = {**header, "id": new_session_id, "cwd": str(cwd)}
    header.pop("parentSession", None)
    text = "\n".join(json.dumps(item, ensure_ascii=False) for item in [header, *copied]) + "\n"
    return text, copied, source_cwd if isinstance(source_cwd, str) else None


def _fork_ledgers(source: Path, target: Path) -> None:
    if not source.exists():
        return

    def copy_directory(fd: int, destination: Path, *, create: bool = True) -> None:
        if create:
            destination.mkdir(mode=0o700)
        for name in os.listdir(fd):
            mode = os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode
            if stat.S_ISDIR(mode):
                child = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                try:
                    copy_directory(child, destination / name)
                finally:
                    os.close(child)
            elif stat.S_ISREG(mode):
                child = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=fd)
                with os.fdopen(child, "rb") as reader:
                    if not stat.S_ISREG(os.fstat(reader.fileno()).st_mode):
                        raise ValueError("ledger snapshot file changed type")
                    with (destination / name).open("xb") as writer:
                        shutil.copyfileobj(reader, writer)
            else:
                raise ValueError("ledger snapshots must contain only regular files and directories")

    # Open each component relative to its directory fd; even a concurrent symlink replacement
    # cannot make a live ledger writer redirect the snapshot outside the instance.
    fd = os.open(source, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        copy_directory(fd, target, create=False)
    finally:
        os.close(fd)


def _fork_source_git(
    root: Path, job_id: str, *, session_id: str, session_root: str,
    events: list[dict[str, Any]], transcript_cwd: str | None,
) -> tuple[Path, Path]:
    """Bind Git to the recorded head, not the owner's current promotion state."""
    starts = [
        event for event in events
        if event["session_id"] == session_id and event["kind"] == "runner_started"
    ]
    if starts:
        cwd = starts[-1]["body"].get("cwd")
    elif session_id == session_root:
        # Legacy first activations can use their own Pi header. A resumed session's
        # header describes its original cwd, which may predate a promotion/demotion.
        cwd = transcript_cwd
    else:
        raise ValueError("the source head's workspace provenance is unavailable")
    owner = _fork_path(root, "watch", job_id)
    if isinstance(cwd, str) and Path(cwd) == owner / "head":
        parts = ("watch", job_id)
    elif isinstance(cwd, str) and Path(cwd) == owner / "storm" / "head":
        parts = ("watch", job_id, "storm")
    else:
        raise ValueError("the source head's recorded workspace is unavailable or unrecognized")
    head = _fork_path(root, *parts, "head")
    mirror = _fork_path(root, *parts, "repo.git")
    if not mirror.is_dir():
        raise ValueError("the source head's Git object store is unavailable")
    return head, mirror


def _fork_execution(store: Any, job_id: str, *, at_seq: int | None, instance_root: Path | None) -> dict[str, Any]:
    """Stage independent artifacts, then publish a chat owner last.

    at_seq is an inclusive GLOBAL console event seq belonging to the parent. Transcript
    entries are mapped using entry_appended IDs (including inherited context). Ledger files
    are a current snapshot, not historical replay. Git uses the latest explicit git_checkpoint
    {commit: <full SHA>} through the cutoff when supplied, otherwise committed parent HEAD;
    branch_source exposes that legacy-history limitation. Dirty parent edits are never copied.
    """
    from firestorm.driver.scheduler import DispatchStore  # noqa: PLC0415
    from firestorm.watch.supervise import Records  # noqa: PLC0415

    if store.fork_metadata(job_id):
        # This checkout and object store are agent-writable. Even rev-parse
        # can invoke a promisor fetch through their Git configuration.
        raise ValueError("nested forks are unavailable until Git snapshot operations are isolated")
    if instance_root is None:
        raise ValueError("forking requires an instance root")
    root = instance_root.resolve()
    # The ordinary settings path also supports saved workflow graphs, without
    # installing a bundle, importing the parent, or resolving credentials.
    parent_config = job_settings(store, job_id)
    if parent_config.text_only:
        # Forks resume the copied transcript in a tool-enabled chat.
        raise ValueError("cannot fork a text-only conversation")
    snapshot = store.fork_snapshot(job_id, at_seq)
    dispatch_path = _fork_path(root, "dispatch.sqlite3")
    if not dispatch_path.is_file():
        raise ValueError("the parent dispatch history is unavailable")
    dispatch = DispatchStore(dispatch_path, migrate=False)
    fork_root = ledger_target = activation_root = None
    try:
        records = Records(dispatch.watches)
        previous = records.head(snapshot["session_id"])
        if previous is None or previous.watch_id != job_id:
            raise ValueError("the recorded session is not the parent's head")
        session_root = previous.session_root
        transcript_dir = _fork_path(root, "activations", session_root, "pi-session")
        events = snapshot["events"]
        # A rotated session has a different root; do not splice its history into this one.
        heads = {row.activation_id: row.session_root for row in records.heads(job_id)}
        transcript_events = [event for event in events if heads.get(event["session_id"]) == session_root]
        slug = uuid.uuid4().hex[:12]
        fork_id = f"conv-fork-{slug}"
        staged_root = _fork_path(root, "watch", fork_id)
        staged_ledger = _fork_path(root, "ledgers", fork_id)
        bootstrap = f"fork-{slug}"
        staged_activation = _fork_path(root, "activations", bootstrap)
        if store.job(fork_id) or any(path.exists() for path in (staged_root, staged_ledger, staged_activation)):
            raise ValueError("fork identity collision; try again")
        # Only artifacts successfully created by this call are eligible for rollback cleanup.
        staged_root.mkdir(parents=True, mode=0o700)
        fork_root = staged_root
        new_head = fork_root / "head"
        text, _, transcript_cwd = _fork_transcript(
            transcript_dir, transcript_events, new_session_id=str(uuid.uuid4()), cwd=new_head,
        )
        parent_prefix = parent_config.policy.branch_prefix
        # Keep the project's namespace, not an ever-growing chain of ancestor job prefixes.
        namespace, slash, _ = parent_prefix.rpartition("/")
        prefix = namespace + slash if slash else parent_prefix
        branch_prefix = f"{prefix}fork-{slug}-"
        branch = f"{branch_prefix}work"
        # Start from ordinary chat defaults, not the parent's graph, actor defaults, template,
        # secret mounts, subgoals, parent relationship or standing minion authority.
        options = _supervisor_options(
            job_id=fork_id,
            title=f"Fork of {store.job(job_id)['title']}"[:MAX_SUPERVISOR_TITLE],
            goal="Respond to the director's messages. This fork is interactive; do not continue autonomous work.",
            project={
                "name": parent_config.repo,
                "forge": _fork_remote_url(parent_config.forgejo_url),
                "clone": _fork_remote_url(parent_config.clone_url),
                "trusted_ref": parent_config.trusted_ref,
            },
            interactive=True,
            apex=False,
            minions=[],
            tokens=1,
            chat_model=parent_config.chat_model,
        )
        options["slots"] = 1
        options["agent_credential"] = False
        options["repair"]["branch_prefix"] = branch_prefix
        validate_source(fork_id, SUPERVISE, options)
        branch_source = "parent_head"
        checkpoints = [event for event in transcript_events if event["kind"] == "git_checkpoint"] if at_seq is not None else []
        # A checkpoint belongs to the head that recorded it, even if a later
        # activation resumed the same transcript in a different clone.
        source_session = checkpoints[-1]["session_id"] if checkpoints else snapshot["session_id"]
        parent_head, mirror = _fork_source_git(
            root, job_id, session_id=source_session, session_root=session_root,
            events=transcript_events, transcript_cwd=transcript_cwd,
        )
        if checkpoints:
            checkpoint = checkpoints[-1]["body"].get("commit")
            if not isinstance(checkpoint, str) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", checkpoint):
                raise ValueError("invalid recorded Git checkpoint")
            commit = _fork_git(mirror, "rev-parse", "--verify", f"{checkpoint}^{{commit}}")
            branch_source = "checkpoint"
        elif (parent_head / ".git").exists():
            commit = _fork_git(parent_head, "rev-parse", "--verify", "HEAD^{commit}")
        else:
            # Normal cleanup retains this exact committed HEAD in the bare store.
            # Never substitute trunk or the mirror's default HEAD for missing history.
            commit = _fork_git(mirror, "rev-parse", "--verify", "refs/firestorm/saved-head^{commit}")
        # A separate object database, refs and worktree. No checkout/reset/push runs in the parent.
        _fork_git(
            fork_root, "clone", "--bare", "--no-hardlinks", "--dissociate", str(mirror), str(fork_root / "repo.git")
        )
        _fork_git(fork_root / "repo.git", "remote", "set-url", "origin", options["clone"])
        _fork_git(fork_root / "repo.git", "config", "user.name", options["repair"]["author_name"])
        _fork_git(fork_root / "repo.git", "config", "user.email", options["repair"]["author_email"])
        # A storm may have a detached HEAD not advertised by the bare mirror's branch refs.
        # Fetch that exact object explicitly, including when the parent borrows an object store.
        _fork_git(fork_root / "repo.git", "fetch", "--no-tags", str(mirror), commit)
        _fork_git(fork_root / "repo.git", "worktree", "add", "-b", branch, str(new_head), commit)
        staged_ledger.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        staged_ledger.mkdir(mode=0o700)
        ledger_target = staged_ledger
        _fork_ledgers(_fork_path(root, "ledgers", job_id), ledger_target)
        staged_activation.mkdir(parents=True, mode=0o700)
        activation_root = staged_activation
        destination = activation_root / "pi-session"
        destination.mkdir(mode=0o700)
        header = json.loads(text.splitlines()[0])
        (destination / f"fork_{header['id']}.jsonl").write_text(text)
        provenance = {
            "parent_job_id": job_id,
            "forked_from_seq": snapshot["seq"],
            "branch": branch,
            "branch_source": branch_source,
            "commit_sha": commit,
        }
        now = datetime.now(UTC).isoformat()
        # Stage scheduler records without claiming any live runner or resource. On a web-store
        # rejection this transaction rolls back, and no partial conversation can be admitted.
        with dispatch.watches.q.transaction(mode="IMMEDIATE") as tx:
            tx.insert_supervisor_branch(
                watch_id=fork_id, branch=branch, base=options["trusted_ref"], sha=commit, created_at=now
            )
            tx.insert_supervisor_head(
                activation_id=bootstrap,
                watch_id=fork_id,
                session_root=bootstrap,
                started_at=now,
                goal_digest=hashlib.sha256(options["goal"].encode()).hexdigest(),
            )
            tx.finish_supervisor_head(
                activation_id=bootstrap, state="lost", detail="Independent fork snapshot", finished_at=now
            )
            store.register_fork(
                fork_id,
                options["title"],
                options=options,
                defaults=_default_supervisor_defaults(),
                provenance=provenance,
                activation_id=bootstrap,
                events=transcript_events,
            )
        # Cross-database staging is deliberately fail-closed. Only now is admission enabled;
        # a process crash before this point leaves a paused, inspectable conversation.
        with store.q.transaction(mode="IMMEDIATE") as tx:
            tx.set_job_state(job_id=fork_id, state="running")
        fork_root = ledger_target = activation_root = None
        wake_dispatcher(root)
        return {
            "kind": "conversation",
            "conversation_id": fork_id,
            "job_id": fork_id,
            "url": f"/conversations/{fork_id}",
            **provenance,
        }
    except OSError as exc:
        raise ValueError("fork artifacts are unavailable or changed while being copied") from exc
    finally:
        dispatch.db.close()
        if fork_root is not None:
            # If rollback itself fails, retain the artifacts of the paused owner for recovery.
            # Never leave a visible owner referring to artifacts we just deleted.
            store.discard_unpublished_fork(fork_root.name)
        for path in (fork_root, ledger_target, activation_root):
            if path is not None and path.exists():
                shutil.rmtree(path)


def close_implementer(store: Any, job_id: str, session_id: str) -> None:
    session = store.session(session_id)
    if not session or session["job_id"] != job_id or session["persona"] != INTERACTIVE_IMPLEMENTER:
        raise ValueError("this storm has no such interactive conversation")
    if session["status"] == "archived":
        return
    if conversation := store.conversation_for_job(job_id):
        close_conversation(store, conversation["id"])
        return
    storm = store.job(job_id)
    if not storm or storm["state"] == storms.ARCHIVED:
        raise ValueError("this storm is unavailable")
    if storm["state"] != storms.STOPPED:
        storms.finish(store, job_id)
    store.submit_watch_trigger(job_id, source="console", reason="close interactive conversation")


def _repo(source: str) -> str:
    found = re.search(r'(?m)^\s*repo = "([^"]+)"', source)
    if not found:
        raise ValueError("the supervisor workflow names no repo")
    return found.group(1)
