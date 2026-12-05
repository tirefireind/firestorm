"""What a supervisor's head may ask Firestorm for, checked where it asks, and the
supervisor jobs those asks and the director make.

The head calls a tool; the console records one command here and answers at once
that it is queued. The dispatcher takes the commands on its next tick, carries them
out with the forge credential the head never holds, and tells the head what came of
each. A command that cannot be meant is refused here, before anything is queued.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any

from firestorm import storms
from firestorm.bundles.personas import INTERACTIVE_IMPLEMENTER
from firestorm.bundles.binding import adapter, applied_job_settings, resolve, standing_targets
from firestorm.chat_models import validate_chat_model
from firestorm.watch.cases import read_supervisor_usage
from firestorm.watch.config import MAX_GOAL, MAX_SUPERVISOR_TITLE, SUPERVISE, validate_source

BRANCH = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,119}")
#: The longest brief a task is handed. A brief names the task's part of the goal; the goal and the
#: repository's rules reach the implementer whole, so a long brief only adds the head's own demands.
MAX_BRIEF = 400


def _actions(instance_root: Path | None = None, job_id: str | None = None, *, template: str | None = None) -> Any:
    """What a prime may ask for: every prime's actions as `prime_actions.star` declares them, and those its
    job's applied Stormfile adds."""
    from firestorm.bundles.actions import for_job, prime_actions  # noqa: PLC0415 -- they read limits from here

    return for_job(instance_root, job_id, template=template, invoke=True) if job_id is not None else prime_actions()


def _checked(action: str, payload: Any, actions: Any = None) -> dict[str, Any]:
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

CONVERSATION_ACTIONS = APEX_ONLY - {"spawn_supervisor", "stop_supervisor"}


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


def job_settings(store: Any, job_id: str, *, instance_root: Path | None = None) -> Any:
    """A storm's configuration, including the capacity set for it in the applied bundle."""
    from firestorm.workflow import OrchestrationWorkflow  # noqa: PLC0415 -- workflow imports this package

    if instance_root and (direct := standing_targets(instance_root).get(job_id)):
        return direct[0]
    if row := store.conversation_configuration(job_id) or store.storm_configuration(job_id):
        config = validate_source(job_id, row["kind"], row["options"])
    else:
        bundle = store.current_graph_bundle(job_id)
        if bundle is None:
            raise ValueError("supervisor workflow is unavailable")
        workflow = OrchestrationWorkflow()
        workflow.load(source=bundle["source"], personas=bundle["personas"])
        [source] = workflow.sources.values()
        config = replace(source["settings"], id=job_id)
    return applied_job_settings(instance_root, config)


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
    if not session or session["persona"] != "supervisor" or session["status"] != "running":
        raise ValueError("supervisor activation is not live")
    job_id = session["job_id"]
    conversation = store.conversation_for_job(job_id)
    selected = job_template(store, job_id)
    actions = _actions(
        instance_root or (dispatch_path.parent if dispatch_path is not None else None),
        None if conversation else job_id,
        template=selected,
    )
    action = actions.aliases.get(action, action)
    if conversation and (conversation["mode"] != "summit" or action not in CONVERSATION_ACTIONS):
        raise ValueError(f"{action} is unavailable in this conversation")
    payload = _checked(action, payload, actions)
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
    return _queue(store, dispatch_path, command_id, job_id, activation_id, action, payload, "supervisor")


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
        store.wq.insert_supervisor_command(
            id=command_id,
            job_id=job_id,
            activation_id=activation_id,
            action=action,
            payload=json.dumps(payload),
            payload_hash=digest,
        )
    store.submit_watch_trigger(job_id, source=trigger, reason=action)
    return {"command_id": command_id, "duplicate": False}


def take(store: Any, job_id: str) -> list[dict[str, Any]]:
    """Claim pending commands while holding their capacity until the dispatcher settles them."""
    with store.db:
        # A single dispatcher consumes commands serially. A previous claim still
        # held at the next sweep means its dispatcher was interrupted.
        store.wq.recover_supervisor_reservations(job_id=job_id)
        pending = store.wq.pending_supervisor_commands(job_id=job_id).fetchall()
        for command in pending:
            if store.wq.take_supervisor_command(id=command.id):
                store.wq.reserve_taken_assignment(id=command.id)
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


def packaged_project() -> dict[str, str]:
    """The project the packaged supervisor workflow names: the one agents start in by default."""
    from firestorm.workflow import packaged_chart  # noqa: PLC0415 -- workflow imports this package

    source = packaged_chart("supervise")
    found = {key: re.search(rf'(?m)^\s*{key} = "([^"]*)",', source) for key in PROJECT_SETTINGS}
    if not all(found.values()):
        raise ValueError("the packaged supervisor workflow does not name its project")
    settings = {key: match.group(1) for key, match in found.items()}
    return {"name": settings.pop("repo"), **settings}


#: How an agent started from the console works, as the prime it starts: its minions (None keeps the
#: packaged workflow's), its assignment tokens, and subgoals that hold it to the mode.
AGENT_MODES: dict[str, dict[str, Any]] = {
    # The three ways the director starts work, then a read-only look.
    "implementer": {
        "label": "Interactive implementer",
        "minions": [],
        "tokens": 1,
        "interactive": True,
        "subgoals": [],
        "does": "Work directly with a coding agent on its own branch of this project. It waits for "
        "your messages until you close the conversation.",
    },
    "summit": {
        "label": "Apex session",
        "minions": [],
        "subgoals": [],
        "does": "Your apex session: a conversation with no minions that reads every storm and the checkout, "
        "and is the only one that steers, pauses, stops or starts other storms. It starts with your message.",
    },
    "prime": {
        "label": "Drive a goal (a new storm)",
        "minions": None,
        "subgoals": [],
        "does": "A new storm from the project's prime template: it plans, spawns tasks and merges approved, "
        "green pull requests into its branches until the goal is done, in its own domain.",
    },
    "investigate": {
        "label": "Investigate",
        "minions": [],
        "subgoals": ["Investigate and report what you find; change nothing."],
        "does": "A read-only conversation over the checkout, CI, history and every job's sessions; it changes nothing.",
    },
}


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
    project: dict[str, str] | None = None,
    mode: str = "prime",
    apex: bool = False,
    instance_root: Path | None = None,
    template: str | None = None,
    chat_model: dict[str, str] | None = None,
    initial_prompt: str | None = None,
) -> dict[str, Any]:
    """Start a supervisor on its own goal with the project's applied prime template."""
    from firestorm.workflow import packaged_chart  # noqa: PLC0415 -- workflow imports this package

    payload = _checked(
        "spawn_supervisor", {"name": name, "title": title, "goal": goal, **({"readable": readable} if readable else {})}
    )
    job_id = f"sv-{payload['name']}"
    if store.job(job_id):
        raise ValueError(f"there is already a job {job_id}")
    if mode not in AGENT_MODES:
        raise ValueError(f"mode is one of {', '.join(AGENT_MODES)}")
    shape = AGENT_MODES[mode]
    source = supervisor_source(
        packaged_chart("supervise"),
        job_id=job_id,
        title=title,
        goal=goal,
        parent=parent,
        readable=[str(Path(path).expanduser()) for path in readable or []],
        project=project,
        minions=shape["minions"],
        subgoals=shape["subgoals"],
        tokens=shape.get("tokens"),
        apex=apex,
        interactive=shape.get("interactive", False),
        initial_prompt=initial_prompt,
    )
    if template is not None:
        source = source.replace(
            'role = "supervisor",', f'role = "supervisor",\n    template = {_literal(template)},', 1
        )
    source = _with_chat_model(source, chat_model)
    tracker = "goal:" + _repo(source)
    if instance_root:
        repository = project or packaged_project()
        if resolve(
            instance_root,
            job_id,
            repository=(repository["forge"].rstrip("/"), repository["name"]),
            template=template,
            invoke=True,
        ):
            store.register_storm(job_id, title, tracker, source)
            return {"job_id": job_id, "configuration_revision": 1}
    if template is not None:
        raise ValueError("the named prime template is not applied to this repository")
    revision = store.register_job(
        job_id,
        title,
        tracker,
        chart="supervise",
        configured_source=source,
        note=f"Goal of {job_id}" + (f", under {parent}" if parent else ""),
        project=project or packaged_project(),
    )
    return {"job_id": job_id, "graph_revision": revision}


def create_agent(
    store: Any,
    *,
    task: str,
    readable: list[str] | None = None,
    project: str | None = None,
    mode: str = "prime",
    instance_root: Path | None = None,
    chat_model: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Start a project conversation or publish a storm for the dispatcher."""
    from firestorm.names import generate  # noqa: PLC0415 -- names is a leaf; keep commands' imports lean
    from firestorm.workflow import packaged_chart  # noqa: PLC0415 -- workflow imports this package

    if not isinstance(task, str) or not task.strip():
        raise ValueError("describe the task")
    if mode not in AGENT_MODES:
        raise ValueError(f"mode is one of {', '.join(AGENT_MODES)}")
    if len(task) > MAX_GOAL:
        raise ValueError(f"the opening message is limited to {MAX_GOAL} characters")
    apex = mode == "summit"
    chosen = store.project(project) if project else packaged_project()
    if chosen is None:
        raise ValueError(f"there is no project {project}")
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
            goal=brief,
            readable=readable,
            project=chosen,
            instance_root=instance_root,
            chat_model=chat_model,
        )
        return {**made, "kind": "storm", "url": f"/jobs/{owner_id}"}

    shape = AGENT_MODES[mode]
    source = supervisor_source(
        packaged_chart("supervise"),
        job_id=owner_id,
        title=title,
        goal="Respond to the director's messages in this Apex session." if apex else brief,
        readable=[str(Path(path).expanduser()) for path in readable or []],
        project=chosen,
        minions=[],
        subgoals=shape["subgoals"],
        tokens=shape.get("tokens"),
        apex=apex,
        interactive=shape.get("interactive", False),
        initial_prompt=task if apex else None,
    )
    store.register_conversation(owner_id, title, mode, _with_chat_model(source, chat_model))
    return {
        "kind": "conversation",
        "conversation_id": owner_id,
        "job_id": owner_id,
        "url": f"/conversations/{owner_id}",
    }


def _with_chat_model(source: str, chat_model: dict[str, str] | None) -> str:
    if chat_model is None:
        return source
    choice = json.dumps(validate_chat_model(chat_model), sort_keys=True)
    return source.replace('role = "supervisor",', f'role = "supervisor",\n    chat_model = {choice},', 1)


def close_conversation(store: Any, conversation_id: str) -> None:
    store.close_conversation(conversation_id)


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


def supervisor_repo() -> str:
    """The repository a supervisor started from the console works in: its packaged workflow's."""
    from firestorm.workflow import packaged_chart  # noqa: PLC0415 -- workflow imports this package

    return _repo(packaged_chart("supervise"))


def _repo(source: str) -> str:
    found = re.search(r'(?m)^\s*repo = "([^"]+)"', source)
    if not found:
        raise ValueError("the supervisor workflow names no repo")
    return found.group(1)
