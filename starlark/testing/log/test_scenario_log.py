"""Exercise the log runner against a persisted Stormfile bundle, without any effects service."""

from __future__ import annotations

import json
import shutil
from functools import partial
from itertools import chain, islice
from pathlib import Path

import pytest
from firestorm.testing.scenario_log import assert_effects, replay
from saved_fixture import build_saved_fixture

from firestorm.bundles.history import HistoricalRules
from firestorm.bundles.manifest import read, write
from firestorm.bundles.runtime import RuleError

_LOG = [
    {"kind": "clock", "now": 100},
    {"kind": "facts", "event": {"subject": "schema", "verify": False}},
    {"kind": "clock", "now": 105},
    {"kind": "reply", "key": "metadata", "result": {"result": "tag"}},
    {"kind": "facts", "event": {"verify": True}},
    {"kind": "reply", "key": "inspect", "result": {"result": "evidence"}},
    {"kind": "clock", "now": 108},
    {"kind": "reply", "key": "verify", "result": {"result": True}},
    {"kind": "clock", "now": 110},
]


@pytest.fixture
def pinned(tmp_path: Path) -> Path:
    sources = shutil.copytree(Path(__file__).with_name("fixtures"), tmp_path / "src", copy_function=shutil.copyfile)
    bundle = build_saved_fixture(sources / "Stormfile")
    store = write(bundle, tmp_path / bundle.manifest_id.removeprefix("sha256:"))
    (sources / "scenario.star").write_text('fail("the checkout changed after pinning")\n')
    return store


def _open(pinned):
    bundle = read(pinned)
    [deployment] = bundle.iter_deployments()
    [target] = deployment.targets
    return partial(HistoricalRules(bundle, bundle.manifest_id).replay, target["implementation"]), target["attr"]


def _play(pinned, log):
    host, attrs = _open(pinned)
    return replay(host, log, attrs=attrs, resources={"fixture": "bundle test"})


def _actor(key, actor, deadline, **inputs):
    return {
        "kind": "actor",
        "key": key,
        "request": {
            "actor": actor,
            "inputs": inputs,
            "deadline": deadline,
            "retry": {"attempts": 1, "initial": 0, "cap": 0},
        },
    }


def _expected(pinned, subject="schema"):
    _, attrs = _open(pinned)
    actor = attrs["actor"]
    return [
        [],
        [_actor("inspect", actor, 120, subject=subject), _actor("metadata", actor, 60, subject=subject)],
        [],
        [],
        [],
        [_actor("verify", actor, 180, subject="evidence", tag="tag", fixture="bundle test")],
        [],
        [{"kind": "publication", "result": {"checked": True, "at": 108}, "publish": False, "max_body_chars": None}],
        [],
    ]


def test_replays_in_order_and_restarts_at_every_prefix(pinned):
    expected = _expected(pinned)
    assert_effects(_play(pinned, _LOG), expected)

    for cut in range(len(_LOG) + 1):
        saved = json.loads(json.dumps(_LOG[:cut]))
        restarted = _play(pinned, chain(saved, _LOG[cut:]))
        assert_effects(islice(restarted, cut), expected[:cut])
        assert_effects(restarted, expected[cut:])


def test_clock_before_reply_changes_the_flow_decision(pinned):
    earlier = {"kind": "clock", "now": 104}
    inputs = [*_LOG[:2], earlier, *_LOG[3:6], _LOG[-1]]
    expected = [*_expected(pinned)[:5], [{"kind": "completion", "result": {"checked": False}}], []]
    assert_effects(_play(pinned, inputs), expected)


def test_reports_first_mismatch_before_reading_later_rows(pinned):
    expected = _expected(pinned)
    expected[1].reverse()
    # If replay runs beyond the mismatching offer, it will see a malformed clock.
    inputs = [*_LOG[:2], {"kind": "clock", "now": "later"}]
    with pytest.raises(AssertionError, match=r"log entry 2, effect 1: expected .*metadata.*got .*inspect"):
        assert_effects(_play(pinned, inputs), expected)


@pytest.mark.parametrize(
    ("prefix", "next_row", "message"),
    [
        (1, _LOG[3], "reply to undeclared actor future 'metadata'"),
        (4, _LOG[3], "duplicate reply to actor future 'metadata'"),
        (3, _LOG[0], "clock moved backwards"),
    ],
)
def test_rejects_invalid_log_order(pinned, prefix, next_row, message):
    with pytest.raises(ValueError, match=f"log entry {prefix + 1}: {message}"):
        list(_play(pinned, [*_LOG[:prefix], next_row]))


@pytest.mark.parametrize(("original", "updated"), [("schema", "different"), (False, 0)])
def test_cannot_reissue_an_old_future_with_new_inputs(pinned, original, updated):
    inputs = [
        _LOG[0],
        {"kind": "facts", "event": {"subject": original}},
        {"kind": "facts", "event": {"subject": updated}},
    ]
    with pytest.raises(RuleError, match="log entry 3: flow reused actor future 'inspect' with a different request"):
        list(_play(pinned, inputs))


def test_numeric_publish_flag_does_not_match_boolean_expectation(pinned):
    facts = {"kind": "facts", "event": {**_LOG[1]["event"], "publish": 0}}
    inputs = [_LOG[0], facts, *_LOG[2:]]
    with pytest.raises(AssertionError, match=r"log entry 8, effect 1: expected .*'publish': False.*got .*'publish': 0"):
        assert_effects(_play(pinned, inputs), _expected(pinned))


def test_reordering_map_keys_does_not_change_requests_or_expectations(pinned):
    original = {"file": "schema", "language": "sql"}
    reordered = {"language": "sql", "file": "schema"}
    inputs = [
        _LOG[0],
        {"kind": "facts", "event": {"subject": original}},
        {"kind": "facts", "event": {"subject": reordered}},
    ]
    assert_effects(_play(pinned, inputs), _expected(pinned, subject=reordered)[:3])
