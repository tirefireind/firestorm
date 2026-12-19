"""The instance policy: optional compute backpressure and priority for worker admission.

One versioned Starlark file per instance, edited in the console like a job's
workflow. `load_policy` is its schema: a revision that does not load is refused
when it is saved, and the dispatcher keeps the last one that did.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from importlib.resources import files
from typing import Any

import starlark

from firestorm.workflow import _complaint

#: The classes a source may give a request, nearest to trunk first by default.
CLASSES = ("unblock", "review", "follow_up", "new")


def packaged_policy() -> str:
    return files("firestorm_starlark").joinpath("bundles", "instance.star").read_text()


@dataclass(frozen=True)
class InstancePolicy:
    # Retained for existing policies and their admit() hooks, not a scheduler limit.
    slots: int | None = None
    compute: int | None = None
    costs: dict[str, int] = field(default_factory=dict)
    order: tuple[str, ...] = CLASSES
    _module: Any = None
    _tuner: Any = None

    @property
    def advises(self) -> bool:
        return self._tuner is not None

    def tune(self, snapshot: dict[str, Any]) -> Any:
        """Evaluate the optional advisory hook on data alone; the host validates its result."""
        if self._tuner is None:
            return None
        try:
            return self._tuner.call("tune", snapshot)
        except starlark.StarlarkError as exc:
            raise _complaint(exc) from exc

    def cost(self, role: str) -> int:
        return self.costs.get(role, 1)

    def rank(self, request_class: str) -> int:
        return self.order.index(request_class) if request_class in self.order else len(self.order)

    def admit(self, request: dict[str, Any], usage: dict[str, Any]) -> str | None:
        """None to admit; otherwise why the request waits."""
        if self._module is None:
            return None
        try:
            verdict = self._module.call("admit", request, usage)
        except starlark.StarlarkError as exc:
            return f"the policy's admit() failed: {_complaint(exc)}"[:300]
        if verdict is None:
            return None
        if not isinstance(verdict, str) or not verdict.strip():
            return "the policy's admit() returned something other than None or a reason"
        return verdict[:300]


def load_policy(source: str) -> InstancePolicy:
    """Load and check one revision. Raises ValueError naming what is wrong."""
    if not isinstance(source, str) or not source.strip() or len(source) > 65536:
        raise ValueError("instance policy Starlark must contain at most 65536 characters")
    seen: dict[str, Any] = {"costs": {}}

    def capacity(slots: int | None = None, compute: int | None = None) -> None:
        if "slots" in seen:
            raise ValueError("capacity may only be declared once")
        for name, value in (("slots", slots), ("compute", compute)):
            if value is not None and (type(value) is not int or not 1 <= value <= 256):
                raise ValueError(f"capacity {name} must be an integer from 1 to 256")
        seen.update(slots=slots, compute=compute)

    def cost(role: str, compute: int) -> None:
        if not isinstance(role, str) or not re.fullmatch(r"[a-z][a-z_]{0,31}", role):
            raise ValueError("cost names a role")
        if type(compute) is not int or not 0 <= compute <= 256:
            raise ValueError(f"cost of {role} must be an integer from 0 to 256")
        if role in seen["costs"]:
            raise ValueError(f"the cost of {role} is declared twice")
        seen["costs"][role] = compute

    def priority(order: list) -> None:
        if "order" in seen:
            raise ValueError("priority may only be declared once")
        if not isinstance(order, list) or sorted(order) != sorted(CLASSES):
            raise ValueError(f"priority orders exactly the classes {list(CLASSES)}")
        seen["order"] = tuple(order)

    module = starlark.Module()
    module.add_callable("capacity", capacity)
    module.add_callable("cost", cost)
    module.add_callable("priority", priority)
    try:
        starlark.eval(module, starlark.parse("instance.star", source), starlark.Globals.standard())
    except starlark.StarlarkError as exc:
        raise _complaint(exc) from exc
    if "slots" not in seen:
        raise ValueError("the instance policy declares capacity(compute = ...) or capacity()")
    frozen = module.freeze()
    hook = frozen if re.search(r"(?m)^def +admit *\(", source) else None
    return InstancePolicy(
        slots=seen["slots"],
        compute=seen["compute"],
        costs=dict(seen["costs"]),
        order=seen.get("order", CLASSES),
        _module=hook,
        _tuner=frozen if re.search(r"(?m)^def +tune *\(", source) else None,
    )


#: What a WatchService run on its own is held to: nothing but its own slots.
UNBOUNDED = InstancePolicy()
