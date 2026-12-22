from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import add_job

from firestorm.envelopes import activation_dispatch, branch_cause, input_cause, pull_cause
from firestorm.store import Store

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def at(seconds):
    return BASE + timedelta(seconds=seconds)


def start(store, name, seconds, root=None):
    store.register_activation(
        activation_id=name, job_id="job", role="mender", task_ref=name, tasking=name, root_id=root, now=at(seconds)
    )


def finish(store, name, seconds):
    store.set_session_status(name, "archived", ended_at=at(seconds).isoformat())


def spend(store, name, sequence, response, usd):
    return store.append_runner_event(
        name,
        {
            "activation_id": name,
            "sequence": sequence,
            "type": "message_end",
            "message": {"role": "assistant", "responseId": response, "usage": {"cost": {"total": usd}}},
        },
    )


def test_aggregate_survives_restart_with_overlapping_descendants(tmp_path: Path):
    path = tmp_path / "console.db"
    store = Store(path)
    add_job(store, "job", "Job", "manual")
    root = activation_dispatch("root")
    start(store, "root", 0)
    start(store, "a", 2, root)
    start(store, "b", 4, root)
    assert spend(store, "a", 1, "a1", 1.25)
    assert spend(store, "b", 1, "b1", 2.5)
    finish(store, "root", 5)
    finish(store, "a", 7)
    store.db.close()

    store = Store(path)
    start(store, "b", 10, root)  # Repeat registration cannot move or duplicate the interval.
    assert not spend(store, "a", 1, "a1", 1.25)  # Journal replay.
    assert spend(store, "a", 2, "a1", 1.25)  # Same response at a distinct journal position.
    live = store.envelopes.usage(root, now=at(10))
    assert live["model_calls"] == 2
    assert live["cost_usd"] == pytest.approx(3.75)
    assert live["descendant_activations"] == 2
    assert live["concurrent_descendants"] == 1
    assert live["peak_concurrent_descendants"] == 2
    assert live["wall_seconds"] == 10

    finish(store, "b", 12)
    finish(store, "b", 17)
    closed = store.envelopes.usage(root, now=at(20))
    assert closed["wall_seconds"] == 12
    assert closed["concurrent_descendants"] == 0
    assert closed["peak_concurrent_descendants"] == 2
    store.db.close()


def test_spend_and_journal_cursor_rollback_together(tmp_path, monkeypatch):
    store = Store(tmp_path / "console.db")
    add_job(store, "job", "Job", "manual")
    start(store, "root", 0)
    root = activation_dispatch("root")

    def fail(*_):
        raise RuntimeError("lost write")

    with monkeypatch.context() as patch:
        patch.setattr(store.envelopes, "charge", fail)
        with pytest.raises(RuntimeError, match="lost write"):
            spend(store, "root", 1, "same-response", 0.75)
    assert store.console_session("root")["runner_cursor"] == 0
    assert not store.uq.model_calls_for_activation(activation_id="root").fetchall()
    assert store.envelopes.usage(root)["cost_usd"] == 0
    assert spend(store, "root", 1, "same-response", 0.75)
    assert store.envelopes.usage(root)["cost_usd"] == 0.75
    store.db.close()


def test_activation_cannot_change_root(tmp_path: Path):
    store = Store(tmp_path / "console.db")
    add_job(store, "job", "Job", "manual")
    start(store, "one", 0)
    start(store, "two", 0)
    start(store, "child", 1, activation_dispatch("one"))
    with pytest.raises(ValueError, match="conflicting plan dispatch"):
        start(store, "child", 2, activation_dispatch("two"))
    assert store.envelopes.root(activation_dispatch("child")) == activation_dispatch("one")
    store.db.close()


def runner_event(store, name, sequence, kind, seconds, **fields):
    return store.append_runner_event(
        name,
        dict(type=kind, sequence=sequence, activation_id=name, recorded_at=at(seconds).isoformat(), **fields),
    )


def test_independent_owner_turn_and_inherited_repair_on_a_resident_actor(tmp_path):
    store = Store(tmp_path / "console.db")
    add_job(store, "job", "Job", "manual")
    store.register_activation(
        activation_id="head", job_id="job", role="supervisor", task_ref="goal", tasking="goal", now=at(0)
    )
    runner_event(store, "head", 1, "agent_start", 1, causal_command_id="initial:head")
    spend(store, "head", 2, "opening", 1.25)
    runner_event(store, "head", 3, "agent_settled", 3)
    runner_event(store, "head", 4, "agent_start", 10, causal_command_id="owner")
    spend(store, "head", 5, "owner", 2.5)
    runner_event(store, "head", 6, "agent_settled", 12)

    start(store, "critic", 13)
    review = activation_dispatch("critic")
    with store.q.transaction(mode="IMMEDIATE"):
        store.envelopes.link(input_cause("head", "review-repair:42"), review)
    runner_event(store, "head", 7, "agent_start", 15, causal_command_id="review-repair:42")
    finish(store, "head", 19)
    assert spend(store, "head", 8, "repair", 4.0)  # Late journal drain still bills the right root.
    finish(store, "critic", 18)

    assert store.envelopes.usage(activation_dispatch("head"), now=at(25))["wall_seconds"] == 3
    owner = store.envelopes.usage(input_cause("head", "owner"), now=at(25))
    assert (owner["wall_seconds"], owner["cost_usd"]) == (2, 2.5)
    inherited = store.envelopes.usage(review, now=at(25))
    assert (inherited["wall_seconds"], inherited["cost_usd"]) == (6, 4.0)
    assert inherited["review_repair_turns"] == 1
    store.db.close()


def test_pull_keeps_its_origin_across_review_and_finishing_activations(tmp_path):
    store = Store(tmp_path / "console.db")
    repo = "owner/repo"
    forge = f"https://forge/{repo}"
    for job in ("job", "review"):
        add_job(store, job, job, "manual")
    store.register_activation(
        activation_id="mend",
        job_id="job",
        role="mender",
        task_ref="new",
        tasking="new",
        causes=(branch_cause(forge, "repair"),),
        now=at(0),
    )
    pull = SimpleNamespace(number=42, head_ref="repair", head_repo=repo, base_repo=repo)
    fork = SimpleNamespace(number=43, head_ref="repair", head_repo="fork/repo", base_repo=repo)
    root = store.envelopes.pull_root(forge, repo, pull)
    assert root == activation_dispatch("mend")
    assert store.envelopes.pull_root(forge, repo, fork) is None
    for name, job, role, seconds in (("critic", "review", "critic", 2), ("finisher", "job", "mender", 4)):
        store.register_activation(
            activation_id=name,
            job_id=job,
            role=role,
            task_ref="pr:42",
            tasking=name,
            root_id=store.envelopes.pull_root(forge, repo, pull),
            causes=(pull_cause(forge, 42),),
            now=at(seconds),
        )
        assert spend(store, name, 1, name, 0.5)
    assert store.envelopes.usage(root, now=at(6))["cost_usd"] == 1.0
    assert store.envelopes.usage(root, now=at(6))["descendant_activations"] == 2
    assert store.envelopes.usage(root, now=at(6))["review_activations"] == 1
    store.db.close()
