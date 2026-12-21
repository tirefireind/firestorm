"""Import Firestorm Starlark into pytest, without executing it as Python."""

from __future__ import annotations

import json
import re
import sys
from argparse import ArgumentTypeError
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from importlib.abc import Loader, MetaPathFinder
from importlib.util import spec_from_loader
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import starlark as sl

from firestorm.bundles.history import HistoricalRules
from firestorm.bundles.manifest import Bundle, build, bundle_loader
from firestorm.bundles.stormfile import (
    STARLARK_DIALECT,
    STARLARK_GLOBALS,
    Evaluation,
    StormfileError,
    new_starlark_module,
    resolve_label,
)

_NAMESPACE = "storm_modules"
_PUBLIC_NAME = re.compile(r"[a-zA-Z][a-zA-Z_0-9]*")


def _sources(entry: Path, workspace: Path, labels: Iterable[str]) -> dict[str, str]:
    """Capture the same literal load labels that the production bundle loader expects."""
    sources: dict[str, str] = {}
    visiting: list[str] = []

    def visit(label: str) -> None:
        if label in visiting:
            raise StormfileError("cyclic Starlark load: " + " -> ".join([*visiting, label]))
        if label in sources:
            return
        text = resolve_label(label, entry, workspace=workspace).read_text(encoding="utf-8")
        visiting.append(label)
        for load in sl.parse(label, text, dialect=STARLARK_DIALECT).loads():
            visit(load.module_id)
        visiting.pop()
        sources[label] = text

    for label in labels:
        visit(label)
    return sources


@dataclass(frozen=True)
class _ImportedFunction:
    bundle: Bundle
    history: HistoricalRules
    label: str
    name: str

    def reference(self) -> dict[str, str]:
        return {"kind": "function", "label": self.label, "name": self.name}

    def __call__(self, *args: Any) -> Any:
        return self.history.call(self.reference(), *args)


@pytest.fixture
def storm_flow() -> Callable[[_ImportedFunction], Callable[..., dict[str, Any]]]:
    """Open a fresh replay host for a function imported by this plugin."""

    def open_flow(function: _ImportedFunction) -> Callable[..., dict[str, Any]]:
        if not isinstance(function, _ImportedFunction):
            raise TypeError("storm_flow requires a function imported from storm_modules")
        return partial(HistoricalRules(function.bundle, function.bundle.manifest_id).replay, function.reference())

    return open_flow


class _StormImports(MetaPathFinder, Loader):
    def __init__(self, workspace: Path, package: str, modules: Mapping[str, str]) -> None:
        for alias in modules:
            if not _PUBLIC_NAME.fullmatch(alias):
                raise ValueError(f"invalid Python name for a Starlark module: {alias!r}")
        self._labels = dict(modules)
        entry = workspace / package / "Stormfile"
        sources = _sources(entry, workspace, modules.values())
        self._bundle = build(Evaluation(deployments=[], modules=sources, directory=entry.parent))
        self._history = HistoricalRules(self._bundle, self._bundle.manifest_id)
        self._loader = bundle_loader(self._bundle)

    def find_spec(self, fullname, path=None, target=None):
        if fullname == _NAMESPACE:
            return spec_from_loader(fullname, self, is_package=True)
        parent, _, alias = fullname.rpartition(".")
        if parent == _NAMESPACE and alias in self._labels:
            return spec_from_loader(fullname, self, is_package=False)
        return None

    def create_module(self, spec) -> None:
        return None  # Use the normal Python module object.

    def exec_module(self, module: ModuleType) -> None:
        if module.__name__ == _NAMESPACE:
            return
        label = self._labels[module.__name__.rsplit(".", 1)[1]]

        def get_export(name: str) -> Any:
            if not _PUBLIC_NAME.fullmatch(name):
                raise AttributeError(name)
            # Ask Starlark itself which names can be loaded, using the pinned bundle loader.
            load = f"load({json.dumps(label)}, _export = {json.dumps(name)})\n"

            def evaluate(expression: str) -> Any:
                ast = sl.parse("pytest_import.star", load + expression, dialect=STARLARK_DIALECT)
                return sl.eval(new_starlark_module(), ast, STARLARK_GLOBALS, self._loader)

            kind = evaluate("type(_export)")
            if kind == "function":
                bound = _ImportedFunction(self._bundle, self._history, label, name)
                setattr(module, name, bound)
                return bound
            # Do not cache Python data: mutating a returned dict or list must not
            # change what another test reads from the frozen Starlark module.
            return evaluate("_export")

        module.__getattr__ = get_export


def _owns_name(name: str) -> bool:
    return name == _NAMESPACE or name.startswith(f"{_NAMESPACE}.")


@contextmanager
def _installed(workspace: Path, package: str, modules: Mapping[str, str]) -> Iterator[None]:
    if any(isinstance(finder, _StormImports) for finder in sys.meta_path) or any(
        _owns_name(name) for name in sys.modules
    ):
        raise RuntimeError(f"the Python namespace {_NAMESPACE!r} is already in use")
    finder = _StormImports(workspace, package, modules)
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.meta_path.remove(finder)
        for name in list(sys.modules):
            if _owns_name(name):
                del sys.modules[name]


def _module_alias(value: str) -> tuple[str, str]:
    alias, sep, label = value.partition("=")
    if not sep or not _PUBLIC_NAME.fullmatch(alias) or not label:
        raise ArgumentTypeError("expected ALIAS=LABEL for a Starlark module")
    return alias, label


def pytest_addoption(parser) -> None:
    group = parser.getgroup("Firestorm Starlark")
    group.addoption("--storm-package", default="", help="Bazel package for relative Starlark load labels")
    group.addoption("--storm-module", action="append", type=_module_alias, default=[], metavar="ALIAS=LABEL")


def pytest_configure(config) -> None:
    # Bazel starts the pytest shim at the workspace root in the test's runfiles.
    # Pytest's rootpath can instead point to the package containing its config.
    workspace = config.invocation_params.dir
    modules = dict(config.getoption("storm_module"))
    imports = _installed(workspace, config.getoption("storm_package"), modules)
    imports.__enter__()
    config.add_cleanup(partial(imports.__exit__, None, None, None))
