"""Exercise the $0 advisor against the same SQLite and Starlark as the dispatcher."""

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from firestorm.instance import CLASSES, load_policy, packaged_policy
from firestorm.store import Store
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.tuner import Advisor, Observation, _activity, _queues, _usage

NOW = datetime(2026, 12, 16, tzinfo=UTC)
OBS = Observation("source-review", "slots", "manifest-A", 2, 1, 4, None, {})
POLICY = """\
capacity()
def admit(request, usage):
    return None
def tune(sample):
    if sample["rollback_value"] != None:
        return {"value": sample["rollback_value"], "reason": "prior value", "rollback": True}
    return {"value": sample["current"]["current"] + 1, "reason": "needs capacity", "rollback": False}
"""


def test_cadence_cooldown_and_rollback_survive_restart(tmp_path: Path) -> None:
    path = tmp_path / "web.sqlite3"
    store = Store(path)
    policy = load_policy(POLICY)
    advisor = Advisor(store)
    advisor.run(policy, 1, NOW, lambda: [OBS])
    store.db.close()
    store = Store(path)
    advisor = Advisor(store)

    def proposal():
        return store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name)

    def too_soon():
        pytest.fail("the advisor sampled twice within one interval")

    advisor.run(policy, 1, NOW + timedelta(seconds=59), too_soon)
    assert proposal() is None
    advisor.run(policy, 1, NOW + timedelta(seconds=60), lambda: [OBS])
    initial = proposal()
    assert (initial.before_value, initial.proposed_value, initial.rollback_of) == (2, 3, None)
    assert json.loads(initial.evidence)["previous"]["binding"] == "manifest-A"
    assert store.tunable_overrides(OBS.target_id) == {}

    advisor.run(policy, 1, NOW + timedelta(seconds=120), lambda: [OBS])
    assert proposal().id == initial.id  # Kept advisory; not assumed to have been applied.
    applied = replace(OBS, current=3, changed_at=int(NOW.timestamp()) + 150)
    advisor.run(policy, 1, NOW + timedelta(seconds=180), lambda: [applied])
    assert proposal().id == initial.id  # New live configuration has only one sample.
    advisor.run(policy, 1, NOW + timedelta(seconds=240), lambda: [applied])
    restored = proposal()
    assert (restored.before_value, restored.proposed_value, restored.rollback_of) == (3, 2, initial.id)
    assert store.tunable_overrides(OBS.target_id) == {}  # Neither decision mutates live settings.
    assert policy.admit({}, {}) is None


def test_cooldown_blocks_other_adjustments_and_unchanged_advice_is_not_reissued(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    policy = load_policy("""\
capacity()
def tune(sample):
    value = 1 if sample["current"]["signals"]["reduce"] else 3
    return {"value": value, "reason": "slot change", "rollback": False}
""")
    advisor = Advisor(store)

    def tick(seconds, *, reduce=False):
        advisor.run(policy, 1, NOW + timedelta(seconds=seconds), lambda: [replace(OBS, signals={"reduce": reduce})])
        return store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name)

    assert tick(0) is None
    original = tick(60)
    assert original.proposed_value == 3
    for at in range(120, 660, 60):
        assert tick(at, reduce=True).id == original.id
    revised = tick(660, reduce=True)
    assert revised.proposed_value == 1 and revised.id != original.id, store.q.last_tuner_cycle().observations
    for at in range(720, 1321, 60):
        assert tick(at, reduce=True).id == revised.id


@pytest.mark.parametrize(
    ("body", "fault"),
    [
        ('return {"value": 100, "reason": "bad", "rollback": False}', "within the declared bounds"),
        ('return {"value": 1, "reason": "bad", "rollback": True}', "eligible prior value"),
        ('return {"value": True, "reason": "bad", "rollback": False}', "within the declared bounds"),
        ('fail("broken tuner")', "broken tuner"),
    ],
)
def test_invalid_hook_output_never_proposes(tmp_path: Path, body: str, fault: str) -> None:
    store = Store(tmp_path / "web.sqlite3")
    policy = load_policy(f"capacity()\ndef tune(sample):\n    {body}\n")
    advisor = Advisor(store)
    for offset in (0, 60):
        advisor.run(policy, 1, NOW + timedelta(seconds=offset), lambda: [OBS])
    assert store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name) is None
    assert fault in json.loads(store.q.last_tuner_cycle().observations)[OBS.target_id]["fault"]


def test_missing_hook_does_not_sample_and_revision_change_resets_hysteresis(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    advisor = Advisor(store)
    advisor.run(load_policy("capacity()\n"), 1, NOW, lambda: pytest.fail("legacy policy sampled"))
    assert store.q.last_tuner_cycle() is None
    advisor.run(load_policy(POLICY), 2, NOW, lambda: [OBS])
    advisor.run(load_policy(POLICY), 3, NOW + timedelta(seconds=60), lambda: [OBS])
    assert store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name) is None
    advisor.run(load_policy(POLICY), 3, NOW + timedelta(seconds=300), lambda: [OBS])
    assert store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name) is None
    advisor.run(load_policy(POLICY), 3, NOW + timedelta(seconds=360), lambda: [OBS])
    assert store.q.last_tuner_proposal(target_id=OBS.target_id, param_name=OBS.param_name).proposed_value == 3


def test_telemetry_separates_worker_pressure_from_heads_and_background() -> None:
    scheduler = Scheduler()

    def request(key, cls, held, **kw):
        return Request("sample", key, cls, "worker", "ready", None, held=held, **kw)

    scheduler.offer(
        "sample",
        [
            request("pr:2", "review", "no free slot", slots_only_wait=True),
            request("pr:3", "unblock", "instance compute exhausted"),
            request("head", "new", "no free slot", worker=False),
            request("search", "new", "no free slot", background=True),
        ],
        NOW,
    )
    queue = _queues(scheduler)["sample"]
    assert queue["depth"] == {"unblock": 1, "review": 1, "follow_up": 0, "new": 0}
    assert queue["slot_wait"] == {"unblock": 0, "review": 1, "follow_up": 0, "new": 0}
    cases = [
        SimpleNamespace(slot=0, phase="tool"),
        SimpleNamespace(slot=1, phase="idle"),
        SimpleNamespace(slot=2, phase="unknown"),
        SimpleNamespace(slot=-1, phase="tool"),
    ]
    service = SimpleNamespace(
        config=SimpleNamespace(slots=4), admission_cases=lambda: cases, admission_phase=lambda case: case.phase
    )
    assert _activity(service) == {"active_workers": 1, "unknown_workers": 1, "active_cycle_ratio": 0.25}


def test_usage_reduces_only_numerical_signals_and_preserves_unknown_credit_cost() -> None:
    expected_since = (NOW - timedelta(minutes=5)).isoformat()

    def credits(since):
        assert since == expected_since
        return [{"job_id": "a", "calls": 2, "credits": 1.5}, {"job_id": "b", "calls": 3, "credits": None}]

    def backpressure(since):
        assert since == expected_since
        return [{"job_id": "a", "retries": 2, "backoff_ms": 400, "cause": "not a policy input"}]

    usage = _usage(SimpleNamespace(usage_credits=credits, backpressure=backpressure), NOW)
    assert usage["a"] == {"credits": 1.5, "calls": 2, "unpriced_calls": 0, "retries": 2, "backoff_ms": 400}
    assert usage["b"] == {"credits": 0.0, "calls": 3, "unpriced_calls": 3, "retries": 0, "backoff_ms": 0}


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, 3),
        ({"retries": 1}, None),
        ({"retries": 2}, None),  # Keep review capacity even under pressure.
        ({"retries": 2, "depth": {"unblock": 0, "review": 0}}, 1),
        ({"credits": 60.0}, None),  # Credit dead band.
        ({"credits": 80.0, "depth": {"unblock": 0, "review": 0}}, 1),
        ({"backoff_ms": 10000, "depth": {"unblock": 0, "review": 0}}, 1),
        ({"unknown_workers": 1}, None),
        ({"active_cycle_ratio": 0.5}, None),
        ({"unpriced_calls": 1}, None),
        ({"slot_wait": dict.fromkeys(CLASSES, 0)}, None),
    ],
)
def test_packaged_policy_reads_all_signals(changes, expected) -> None:
    signals = {
        "credits": 10.0,
        "retries": 0,
        "backoff_ms": 0,
        "unpriced_calls": 0,
        "unknown_workers": 0,
        "active_cycle_ratio": 1.0,
        "depth": {"unblock": 0, "review": 1},
        "slot_wait": {"review": 1},
        **changes,
    }
    policy = load_policy(packaged_policy())
    sample = {"current": 2, "minimum": 1, "maximum": 4, "signals": signals}
    proposal = policy.tune({"current": sample, "previous": sample, "rollback_value": expected})
    if expected is None:
        assert proposal is None
    else:
        assert (proposal["value"], proposal["rollback"]) == (expected, True)
    # A sample with unknown activity does not corroborate the current signal.
    unstable = {**sample, "signals": {**signals, "unknown_workers": 1}}
    assert policy.tune({"current": sample, "previous": unstable, "rollback_value": None}) is None
    # No decision can move beyond the Stormfile bounds.
    at_bound = {**sample, "current": 1 if expected == 1 else 4}
    assert policy.tune({"current": at_bound, "previous": at_bound, "rollback_value": None}) is None
