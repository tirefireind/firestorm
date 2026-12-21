"""Metadata available to rule evaluation without importing a host or opening a client."""

from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Protocol

MAX_COROUTINE_FUTURES = 63


@dataclass(frozen=True)
class EffectSignature:
    """A conservative contract for abstract interpretation, not a grant."""

    inputs: tuple[str, ...]
    result: str
    grant: str
    lease: str | None = None
    filesystems: frozenset[str] = frozenset()

    def check_access(self, access: "HostAccess") -> None:
        if self.grant not in access.grants:
            raise PermissionError(f"effect requires {self.grant}")
        if self.lease is not None and not access.holds(self.lease):
            raise PermissionError(f"effect requires a live {self.lease} lease")
        if self.filesystems and access.filesystem not in self.filesystems:
            raise PermissionError("effect is not permitted in this filesystem sandbox")


@dataclass(frozen=True)
class HostAccess:
    """Only the host supplies this context, after binding the job and its resources."""

    grants: frozenset[str]
    holds: Callable[[str], bool]
    filesystem: str = "none"
    storm_id: str | None = None


@dataclass(frozen=True)
class Effect:
    signature: EffectSignature
    # A handoff without a standalone executor is interpreted by its bound host runner.
    invoke: Callable[..., Any] | None = None
    # A pinned rule coroutine's constructor; it collects data, never invokes the executor.
    starlark: str = ""

    def run(self, access: HostAccess, /, *args: Any, **kwargs: Any) -> Any:
        self.signature.check_access(access)
        if self.invoke is None:
            raise ValueError("effect requires a bound host runner")
        return self.invoke(*args, **kwargs)


class Plugin(Protocol):
    @property
    def name(self) -> str: ...

    @property
    def facts(self) -> Mapping[str, Callable[..., Any]]: ...

    @property
    def effects(self) -> Mapping[str, Effect]: ...


@dataclass(frozen=True)
class NativePlugin:
    name: str
    facts: Mapping[str, Callable[..., Any]] = field(default_factory=dict)
    effects: Mapping[str, Effect] = field(default_factory=dict)


def _register[T](bindings: dict[str, T], incoming: Mapping[str, T]) -> None:
    if overlap := bindings.keys() & incoming.keys():
        raise ValueError(f"duplicate plugin binding: {', '.join(sorted(overlap))}")
    bindings.update(incoming)


class PluginRegistry:
    """Trusted startup registration. Never hand this object or an executor to Starlark."""

    def __init__(self, plugins: Iterable[Plugin]) -> None:
        names: set[str] = set()
        facts: dict[str, Callable[..., Any]] = {}
        effects: dict[str, Effect] = {}
        owners: dict[str, str] = {}
        for plugin in plugins:
            if plugin.name in names:
                raise ValueError(f"duplicate plugin {plugin.name}")
            names.add(plugin.name)
            _register(facts, plugin.facts)
            _register(effects, plugin.effects)
            owners.update(dict.fromkeys(plugin.effects, plugin.name))
        self.facts = MappingProxyType(facts)
        self.effects = MappingProxyType(effects)
        self.effect_plugins = MappingProxyType(owners)
        self.signatures = MappingProxyType({name: effect.signature for name, effect in effects.items()})
