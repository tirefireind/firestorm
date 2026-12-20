"""Replay ordered scenario inputs through one pinned flow without executing its effects."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from copy import deepcopy
from itertools import zip_longest
from typing import Any

from firestorm.bundles.manifest import canonical
from firestorm.bundles.runtime import RuleError

Row = dict[str, Any]
Effects = list[Row]
_MISSING = object()


def replay(
    evaluate: Callable[..., dict[str, Any]],
    log: Iterable[Row],
    *,
    attrs: dict[str, Any],
    resources: dict[str, Any] | None = None,
) -> Iterator[Effects]:
    """Yield the new effects of each input row, including empty steps.

    For a restart, supply the saved prefix before new rows using a fresh host pinned
    to the same bundle. Iterating the prefix reconstructs which requests were offered
    and which were answered; neither plans nor expected effects are replay inputs.
    """
    event: dict[str, Any] = {}
    replies: dict[str, Any] = {}
    seen: dict[str, Any] = {}
    started = finished = False

    for index, row in enumerate(log, 1):
        where = f"log entry {index}"
        match row:
            case {"kind": "facts", "event": dict(facts)}:
                if "now" in facts:
                    raise ValueError(f"{where}: supply now in a clock row, not facts")
                event.update(facts)
                started = True
            case {"kind": "clock", "now": int(now)} if type(now) is int:
                if "now" in event and now < event["now"]:
                    raise ValueError(f"{where}: clock moved backwards")
                event["now"] = now
            case {"kind": "reply", "key": str(key), "result": result}:
                if key not in seen:
                    raise ValueError(f"{where}: reply to undeclared actor future {key!r}")
                if key in replies:
                    raise ValueError(f"{where}: duplicate reply to actor future {key!r}")
                replies[key] = result
            case _:
                raise ValueError(f"{where}: invalid input row {row!r}")

        if not started or finished:
            yield []
            continue

        try:
            plan = evaluate(event, attrs, replies, resources=resources)
        except RuleError as exc:
            exc.add_note(f"While applying {where} ({row['kind']}).")
            raise
        actors = plan["actors"]
        for key, previous in seen.items():
            if key not in actors:
                raise RuleError(f"{where}: flow omitted previously declared actor future {key!r}")
            if canonical(actors[key]) != canonical(previous):
                raise RuleError(f"{where}: flow reused actor future {key!r} with a different request")

        effects = [
            {"kind": "actor", "key": key, "request": request} for key, request in actors.items() if key not in seen
        ]
        seen = actors
        effects.extend({"kind": "publication", **value} for value in plan["publications"])
        effects.extend({"kind": "completion", "result": value} for value in plan["completions"])
        finished = bool(plan["publications"] or plan["completions"])
        yield deepcopy(effects)


def _show(value: object) -> str:
    return "<missing>" if value is _MISSING else repr(value)


def assert_effects(actual: Iterable[Effects], expected: Iterable[Effects]) -> None:
    """Compare effects per input row and stop at the first difference."""
    for index, (observed, wanted) in enumerate(zip_longest(actual, expected, fillvalue=_MISSING), 1):
        if observed is _MISSING or wanted is _MISSING:
            raise AssertionError(f"log entry {index}: expected {_show(wanted)}, got {_show(observed)}")
        for effect, (found, required) in enumerate(zip_longest(observed, wanted, fillvalue=_MISSING), 1):
            if found is _MISSING or required is _MISSING or canonical(found) != canonical(required):
                raise AssertionError(
                    f"log entry {index}, effect {effect}: expected {_show(required)}, got {_show(found)}"
                )
