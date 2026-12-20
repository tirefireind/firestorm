"""What a prime can ask Firestorm to do, from its one declaration in Starlark (`prime_actions.star`).

The declaration gives each action its arguments, their constraints and what it does. From it come the
manifest the pi tool builds its schema from (`pi/actions.json`, kept current by a test), the check a
command passes before it is queued, and what carrying one out does: its implementation runs against a
`ctx` of harness bindings, and each binding it calls becomes an effect the dispatcher carries out, in
order, through the Python that owns it. A job's own Starlark can declare more actions over the same
bindings: a rule or target in its Stormfile names them, its bundle records where each is implemented, and
`for_job` loads them from the bundle's own copy of its libraries.
"""

from __future__ import annotations

import json
import os
import re
import sys
from collections import OrderedDict
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import Any

import starlark as sl

from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS, function_parts, new_module
from firestorm.plugins.agent import conversation_modes

#: Each harness binding on `ctx`, and the dispatcher's action that carries it out.
BINDINGS = {
    "tasks.spawn": "spawn_task",
    "search.scout": "scout",
    "tasks.stop": "stop_task",
    "pulls.open": "open_pull",
    "pulls.register": "register_pr",
    "pulls.edit": "edit_pull",
    "pulls.close": "close_pull",
    "pulls.rebase": "rebase_pull",
    "pulls.review": "request_review",
    "pulls.dismiss_review": "dismiss_review",
    "pulls.rerun_ci": "rerun_ci",
    "branches.create": "create_branch",
    "branches.adopt": "adopt_branch",
    "branches.refresh": "refresh_trusted_ref",
    "incidents.record": "record_external_incident",
    "incidents.investigate": "investigate_failure",
    "topics.negative_finding": "record_negative_finding",
    "ledgers.track": "track_ledger",
    "ledgers.untrack": "untrack_ledger",
    "goal.grade": "grade_turn",
    "goal.steer": "steer_goal",
    "goal.queue_item": "queue_plan_item",
    "goal.finish": "finish",
    "job.set_title": "set_title",
    "minions.attach": "attach_minion",
    "minions.invoke": "invoke_minion",
    "primes.spawn": "spawn_supervisor",
    "primes.stop": "stop_supervisor",
    "storms.message": "send_storm_message",
    "storms.subgoals": "steer_subgoals",
    "storms.create": "create_storm",
    "storms.pause": "pause_storm",
    "storms.resume": "resume_storm",
    "storms.stop": "cancel_storm",
    "storms.archive": "archive_storm",
    "storms.start_conversation": "start_conversation",
    "storms.close_conversation": "close_conversation",
    "storms.retire_legacy_helper": "retire_legacy_helper",
    "storms.answer_consultation": "answer_consultation",
    "plans.discard": "discard_plan_items",
}
SOURCE = files("firestorm_starlark").joinpath("bundles", "prime_actions.star").read_text()
#: Where the pi tool reads the manifest from when its runner is given none.
MANIFEST = Path(__file__).resolve().parents[3] / "pi" / "actions.json"


def _limits() -> dict[str, Any]:
    """The limits the host enforces elsewhere too, so the declaration does not restate them."""
    from firestorm.goal_loop import GRADES, MAX_FOCUS_ITEMS, MAX_FOCUS_LEDGERS  # noqa: PLC0415
    from firestorm.watch.commands import BRANCH, MAX_BRIEF, MAX_SCOUT_PATHS, MAX_SCOUT_QUESTION  # noqa: PLC0415
    from firestorm.titles import MAX_JOB_TITLE  # noqa: PLC0415
    from firestorm.watch.config import MAX_GOAL  # noqa: PLC0415

    return {
        "BRANCH": r"(?!.*\.\.)" + BRANCH.pattern,
        "MAX_BRIEF": MAX_BRIEF,
        "MAX_SCOUT_PATHS": MAX_SCOUT_PATHS,
        "MAX_SCOUT_QUESTION": MAX_SCOUT_QUESTION,
        "MAX_GOAL": MAX_GOAL,
        "MAX_JOB_TITLE": MAX_JOB_TITLE,
        "GRADES": list(GRADES),
        "START_CONVERSATION_MODES": list(conversation_modes("action_start_conversation")),
        "MAX_FOCUS_LEDGERS": MAX_FOCUS_LEDGERS,
        "MAX_FOCUS_ITEMS": MAX_FOCUS_ITEMS,
    }


def _refuse_apply(*_args: Any) -> None:
    raise ValueError("an action library declares actions; it applies no flowsets")


class Actions:
    def __init__(self, extra: str = "", loader: Any = None) -> None:
        self._effects: list[tuple[str, dict[str, Any]]] | None = None
        module = new_module(_refuse_apply)
        module.add_callable("_host_binding", self._record)
        module.add_callable("_host_limits", _limits)
        text = "\n".join([SOURCE, extra or "CUSTOM = []"])
        try:
            sl.eval(module, sl.parse("prime_actions.star", text, dialect=STARLARK_DIALECT), STARLARK_GLOBALS, loader)
        except sl.StarlarkError as exc:
            raise ValueError(f"the action declarations do not evaluate: {exc}") from exc
        self._frozen = module.freeze()
        #: Each action's doc, aliases and args, by name.
        self.manifest: dict[str, dict[str, Any]] = self._frozen.call("manifest")
        #: Each alias, and the action it names.
        self.aliases = {alias: name for name, spec in self.manifest.items() for alias in spec["aliases"]}

    def manifest_document(self) -> dict[str, Any]:
        return {"version": 1, "actions": self.manifest}

    def _record(self, binding: str, kwargs: dict[str, Any]) -> None:
        if self._effects is None:
            raise ValueError("a harness binding is called only by an action's implementation")
        if binding not in BINDINGS:
            raise ValueError(f"no binding {binding}")
        self._effects.append((binding, {key: value for key, value in kwargs.items() if value is not None}))

    def effects(self, action: str, payload: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
        """The harness bindings `action`'s implementation calls with `payload`, in order."""
        self._effects = []
        try:
            self._frozen.call("run_action", action, payload)
        except sl.StarlarkError as exc:
            lines = [line.strip() for line in str(exc).splitlines() if line.strip().startswith("error:")]
            raise ValueError(f"{action}: {(lines[-1] if lines else str(exc))[:400]}") from exc
        finally:
            effects, self._effects = self._effects, None
        return effects

    def check(self, action: str, payload: Any) -> dict[str, Any]:
        """The validated, normalized payload, or a refusal naming what is wrong."""
        if action not in self.manifest:
            raise ValueError(f"unknown supervisor action {action!r}; the actions are {sorted(self.manifest)}")
        args = self.manifest[action]["args"]
        if not isinstance(payload, dict) or set(payload) - set(args):
            raise ValueError(f"{action} takes only {sorted(args)}")
        payload = dict(payload)
        for name, spec in args.items():
            if name not in payload:
                if spec["mandatory"]:
                    raise ValueError(f"{action} needs {name}")
                continue
            value = payload[name]
            if spec["type"] == "int" and isinstance(value, str):
                digits = value.strip()
                if re.fullmatch(r"[+-]?[0-9]+", digits):
                    try:
                        value = int(digits, 10)
                    except ValueError:
                        pass  # An overlong integer string is still rejected by _fits.
            if not _fits(spec, value):
                raise ValueError(f"{action}: {name} is not a valid {spec.get('kind') or spec['type']}")
            payload[name] = value
            if spec["type"] != "string":
                continue
            text = _string_value(spec, value)
            if spec.get("max_len") is not None and len(text) > spec["max_len"]:
                raise ValueError(
                    f"{action}: a {name} must be at most {spec['max_len']} characters, and this one is "
                    f"{len(text)}" + (f" ({spec['doc']})" if spec.get("doc") else "")
                )
        return payload


def _matches(spec: dict[str, Any], value: str) -> bool:
    return spec.get("pattern") is None or re.fullmatch(spec["pattern"], value) is not None

def _string_value(spec: dict[str, Any], value: str) -> str:
    return value.strip() if spec.get("strip") else value



def _fits(spec: dict[str, Any], value: Any) -> bool:
    kind = spec["type"]
    if kind == "string":
        if not isinstance(value, str):
            return False
        text = _string_value(spec, value)
        return (
            _matches(spec, text)
            and (not spec.get("values") or text in spec["values"])
            and (spec.get("min_len") is None or len(text) >= spec["min_len"])
        )
    if kind == "bool":
        return type(value) is bool
    if kind == "int":
        return (
            type(value) is int
            and (spec.get("min") is None or value >= spec["min"])
            and (spec.get("max") is None or value <= spec["max"])
        )
    if kind == "string_list":
        return (
            isinstance(value, list)
            and (spec.get("min_len") is None or len(value) >= spec["min_len"])
            and (spec.get("max_len") is None or len(value) <= spec["max_len"])
            and all(isinstance(entry, str) and _matches(spec, entry) for entry in value)
        )
    if kind == "object":
        if not isinstance(value, dict):
            return False
        if spec.get("check") == "ledger":
            from firestorm.flows.ledgers import Ledger  # noqa: PLC0415 -- keeps Starlark ledgers out of the bridge

            try:
                Ledger.from_json(value)  # A LedgerError is a ValueError, and says why.
            except KeyError as exc:
                raise ValueError(f"a ledger needs {exc.args[0]}") from exc
        return True
    return False


@cache
def prime_actions() -> Actions:
    """The actions every prime has."""
    return Actions()


def _literal(value: Any) -> str:
    """`value` as a Starlark literal."""
    if value is None or isinstance(value, bool):
        return {None: "None", True: "True", False: "False"}[value]
    if isinstance(value, (int, float, str)):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ", ".join(_literal(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{" + ", ".join(f"{_literal(key)}: {_literal(item)}" for key, item in value.items()) + "}"
    raise ValueError(f"no Starlark literal for {value!r}")


def library(own: dict[str, dict[str, Any]]) -> str:
    """The Starlark that declares a target's own actions (as its bundle records them) as CUSTOM: each one's
    implementation loaded from the library that defines it."""
    loads, declared = [], []
    for index, (name, spec) in enumerate(sorted(own.items())):
        label, function = function_parts(spec["implementation"], legacy=True)
        loads.append(f"load({_literal(label)}, _own_{index} = {_literal(function)})")
        declared.append(
            f"_runtime_action({_literal(name)}, _own_{index}, args = {_literal(spec['args'])}, doc = {_literal(spec['doc'])}, "
            f"aliases = {_literal(spec['aliases'])})"
        )
    return "\n".join([*loads, "CUSTOM = [", *(f"    {line}," for line in declared), "]"])


_JOB_CACHE_SIZE = 64
_JOBS: OrderedDict[str, Actions] = OrderedDict()


def target_actions(bundle: Any, target: dict[str, Any]) -> Actions:
    """What a job of `target` may ask for: every prime's actions and the target's own, from `bundle`."""
    own = target.get("actions") or {}
    if not own:
        return prime_actions()
    from firestorm.bundles.manifest import bundle_loader  # noqa: PLC0415 -- bundle build checks action declarations

    key = bundle.manifest_id + ":" + json.dumps(own, sort_keys=True)
    if key not in _JOBS:
        clash = sorted(set(own) & {*prime_actions().manifest, *prime_actions().aliases})
        if clash:
            raise ValueError(f"{target['name']} declares actions every prime already has: {', '.join(clash)}")
        _JOBS[key] = Actions(extra=library(own), loader=bundle_loader(bundle))
        if len(_JOBS) > _JOB_CACHE_SIZE:
            _JOBS.popitem(last=False)
    else:
        _JOBS.move_to_end(key)
    return _JOBS[key]


def for_job(
    instance: Path | None,
    job_id: str,
    *,
    template: str | None = None,
    invoke: bool = False,
    repository: tuple[str, str] | None = None,
) -> Actions:
    """What job `job_id` may ask for: its applied target's own actions besides every prime's."""
    from firestorm.bundles.binding import resolve  # noqa: PLC0415 -- binding reads bundles, which read this

    found = (
        resolve(instance, job_id, template=template, invoke=invoke, repository=repository)
        if instance is not None
        else None
    )
    return target_actions(found.bundle, found.target) if found is not None else prime_actions()


def main() -> None:
    """Write the manifest the pi tool reads: `bazel run //projects/firestorm:write_actions_manifest`."""
    workspace = os.environ.get("BUILD_WORKSPACE_DIRECTORY")
    target = (
        Path(sys.argv[1])
        if len(sys.argv) > 1
        else Path(workspace) / "projects" / "firestorm" / "pi" / "actions.json"
        if workspace
        else MANIFEST
    )
    target.write_text(json.dumps(prime_actions().manifest_document(), indent=1, sort_keys=True) + "\n")
    print(target)


if __name__ == "__main__":
    main()
