"""Bind a saved reference to its declared execution ABI, never by trial evaluation."""

from __future__ import annotations

from collections.abc import Callable
from functools import cached_property, partial
from typing import TYPE_CHECKING, Any

from firestorm.bundles.history import HistoricalRules, verify_rule_layers
from firestorm.bundles.manifest import Bundle
from firestorm.bundles.runtime import RuleError, RuleRuntime, is_graph
from firestorm.bundles.stormfile import function_parts

if TYPE_CHECKING:
    from firestorm.statechart import StateChart


class PinnedRules:
    def __init__(self, bundle: Bundle, manifest_id: str | None = None) -> None:
        self.bundle = bundle
        self.manifest_id = bundle.manifest_id
        if manifest_id is not None and self.manifest_id != manifest_id:
            raise RuleError("pinned bundle does not match its recorded revision")

    @cached_property
    def native(self) -> RuleRuntime:
        verify_rule_layers(self.bundle)
        return RuleRuntime(self.bundle)

    @cached_property
    def history(self) -> HistoricalRules:
        return HistoricalRules(self.bundle, self.manifest_id)

    def policy(self, ref: dict[str, str] | str) -> Callable[..., Any]:
        return partial(self.native.call if is_graph(ref) else self.history.call, ref)

    def traced_policy(self, ref: dict[str, str]) -> Callable[..., tuple[Any, list[str]]]:
        if is_graph(ref):
            return partial(self.native.evaluate, ref)
        call = self.policy(ref)

        def evaluate(*args: Any) -> tuple[Any, list[str]]:
            return call(*args), []

        return evaluate

    def decision(self, ref: dict[str, str]) -> StateChart:
        if not is_graph(ref):
            return self.history.chart(ref)
        from firestorm.statechart import StateChart  # noqa: PLC0415 -- the decision adapter uses the graph runtime

        label, name = function_parts(ref)
        manifest, layers = self.bundle.manifest, self.bundle.layers
        graph = self.native.graph(ref)
        sources = {key: layers[layer] for key, layer in manifest["modules"].items()}
        return StateChart.from_graph(
            graph,
            name,
            label,
            sources,
            prelude=layers[manifest["prelude"]] if "prelude" in manifest else None,
            chart_prelude=layers[manifest["machine_prelude"]] if "machine_prelude" in manifest else None,
        )
