"""The wrapper makes real Starlark imports available during pytest collection."""

import importlib

import pytest
from storm_modules import example, review_turn
from storm_modules.review import glob, review_workflow

from firestorm.bundles.runtime import record


def test_shipped_review_library():
    assert glob("projects/**", "projects/firestorm/BUILD.bazel")
    assert not glob("tools/**", "projects/firestorm/BUILD.bazel")
    assert callable(review_workflow)
    decision = review_turn.scope(record(number=41), record(min_pr=42), record(circuit_paused=False, legacy=False))
    assert decision["turn"] == "out_of_scope"
    assert decision["dispatch"] is False
    assert decision["reason"] == "below the floor #42"


def test_loads_from_transitive_storm_library_and_shipped_defs():
    assert example.next_review_key(record(number=41, head="abc")) == "42@abc"


def test_only_declared_modules_and_public_names_are_importable():
    with pytest.raises(ModuleNotFoundError, match="storm_modules.helper"):
        importlib.import_module("storm_modules.helper")
    with pytest.raises(AttributeError, match="_hold"):
        _ = review_turn._hold


def test_mutating_a_python_result_does_not_change_the_export():
    defaults = example.DEFAULTS
    defaults["number"] = 5
    assert example.DEFAULTS == {"number": 41}
