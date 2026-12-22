"""Durable mailbox acceptance tests: real dispatch SQLite, controlled clock, fake runner."""

import asyncio
import json
import sqlite3
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest
from job_fixtures import add_job

from firestorm.bundles.manifest import Bundle, BundleError, _topology_problems, build_stormfile
from firestorm.bundles.stormfile import actor_bundle, model_ref, prompt_ref
from firestorm.driver.scheduler import DispatchStore
from firestorm.mailbox import Mailbox, OutboundFull, failure_id
from firestorm.mailbox_host import MailboxHost
from firestorm.mailbox_view import project, snapshot, snapshots
from firestorm.runtime.runner_client import RunnerBusy, RunnerClient, RunnerSuspended, RunnerUnsupported
from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store


@pytest.fixture
def box(tmp_path):
    db = sqlite3.connect(tmp_path / "dispatch.sqlite3")
    mailbox = Mailbox(db)
    for actor in ("a", "b", "c", "d"):
        mailbox.configure(actor, {})  # explicitly bound legacy declarations
    yield mailbox
    db.close()


def post(box, id, *, sender="a", target="b", now=0, **kwargs):
    return box.send(sender, target, {"message": id}, id=id, now=now, **kwargs)


def finish(box, id, *, now):
    box.delivered(id, "runner", now=now)
    box.acknowledge(id, now=now)
    box.settle(id, now=now)


def test_delivery_ack_settle_durable_and_idempotent(box, tmp_path):
    assert post(box, "one")["status"] == "queued"
    box.delivered("one", "runner", now=1)
    box.delivered("one", "runner", now=2)
    assert box.get("one")["delivered_at"] == 1
    reopened = Mailbox(sqlite3.connect(tmp_path / "dispatch.sqlite3"), migrate=False)
    assert reopened.get("one")["state"] == "delivered"
    assert post(reopened, "one")["duplicate"]
    with pytest.raises(ValueError, match="different envelope"):
        reopened.send("a", "b", {"message": "changed"}, id="one", now=3)
    reopened.settle("one", now=3)
    assert reopened.get("one")["state"] == "delivered"
    reopened.acknowledge("one", now=4)
    reopened.settle("one", now=5)
    reopened.settle("one", now=6)
    row = reopened.get("one")
    assert (row["state"], row["acked_at"], row["settled_at"]) == ("settled", 4, 5)
    reopened.db.close()


def test_async_wait_fifo_promotion_and_sender_cap(box):
    box.configure("b", {"max_queue_depth": 1})
    box.configure("a", {"max_outbound_parked": 2})
    assert post(box, "one")["status"] == "queued"
    assert post(box, "two", now=1)["status"] == "backpressured"
    assert post(box, "three", now=1)["status"] == "backpressured"
    with pytest.raises(OutboundFull):
        post(box, "full", now=2)
    # An outbound cap doesn't prevent sending to a different target with headroom.
    assert post(box, "other", target="c", now=2)["status"] == "queued"
    # A different sender is not charged to a's allowance.
    assert post(box, "four", sender="c", now=2)["status"] == "backpressured"
    finish(box, "one", now=5)
    assert box.get("two")["state"] == "queued"
    assert box.get("two")["backpressure_wait_s"] == 4
    assert box.get("three")["state"] == "backpressured"
    # New arrivals never jump the parked FIFO.
    assert post(box, "five", sender="d", now=6)["status"] == "backpressured"
    finish(box, "two", now=10)
    assert box.get("three")["state"] == "queued"
    assert box.get("three")["backpressure_wait_s"] == 9
    assert box.get("four")["state"] == "backpressured"


def test_ttl_expires_all_unacked_states_but_not_acked(box):
    box.configure("b", {"max_queue_depth": 1})
    post(box, "delivered", ttl_seconds=5)
    box.delivered("delivered", "runner", now=1)
    post(box, "parked", ttl_seconds=5)
    post(box, "queued", target="c", ttl_seconds=5)
    post(box, "acked", target="d", ttl_seconds=5)
    box.delivered("acked", "runner", now=1)
    box.acknowledge("acked", now=2)
    box.maintain(now=5)
    for id in ("delivered", "parked", "queued"):
        assert box.get(id)["state"] == "dead_lettered"
        assert box.get(id)["dead_letter_reason"] == "acknowledgement TTL expired"
    assert box.get("parked")["backpressure_wait_s"] == 5
    assert box.get("acked")["state"] == "acknowledged"
    assert post(box, "next", now=6)["status"] == "queued"


def test_message_and_failure_ids_fit_runner_protocol(box):
    id = "x" * 128
    assert post(box, id)["id"] == id
    assert len(failure_id(id)) <= 128
    with pytest.raises(ValueError, match="128"):
        post(box, id + "x")


def test_late_runner_rejection_keeps_unacknowledged_ttl_classification(box):
    post(box, "late-rejection", ttl_seconds=2)
    box.delivered("late-rejection", "runner", now=1)
    box.settle("late-rejection", now=3, rejected=True)
    assert box.get("late-rejection")["state"] == "dead_lettered"
    assert box.get("late-rejection")["dead_letter_reason"] == "acknowledgement TTL expired"


def test_late_ack_cannot_resurrect_dead_letter(box):
    post(box, "late", ttl_seconds=5)
    box.delivered("late", "runner", now=1)
    box.acknowledge("late", now=5)
    box.settle("late", now=6)
    assert box.get("late")["state"] == "dead_lettered"


def test_declared_directed_edge_enforced_in_host(box):
    box.configure("a", {"name": "sender", "send_to": ["receiver"], "accepts": []})
    box.configure("b", {"name": "receiver", "accepts": ["sender"], "send_to": []})
    post(box, "allowed")
    with pytest.raises(ValueError, match="undeclared directed edge"):
        post(box, "reverse", sender="b", target="a")
    with pytest.raises(ValueError, match="undeclared directed edge"):
        post(box, "unknown", target="c")
    with pytest.raises(ValueError, match="undeclared directed edge"):
        post(box, "intruder", sender="c")


@pytest.mark.parametrize(
    "field,value",
    [
        ("max_queue_depth", 0),
        ("max_outbound_parked", -1),
        ("max_queue_depth", True),
        ("accepts", ["*"]),
        ("send_to", ["b", "b"]),
        ("send_to", "b"),
    ],
)
def test_bad_actor_declaration(field, value):
    with pytest.raises(ValueError):
        actor_bundle("a", "supervisor", model_ref("p/m"), prompt_ref("p.md"), **{field: value})


def test_compile_directed_topology():
    def topology(*actors):
        bundle = Bundle({"flowsets": [{"flows": [{"attr": {"actors": list(actors)}}]}]})
        return bundle.iter_deployments()

    def actor(name, **kwargs):
        return actor_bundle(name, "supervisor", model_ref("p/m"), prompt_ref("p.md"), **kwargs)

    a = actor("a", send_to=["b"], accepts=[])
    b = actor("b", accepts=["a"], send_to=[])
    assert not _topology_problems(topology(a, b))
    assert not _topology_problems(topology(a, b, a))
    assert "unknown actor b" in " ".join(_topology_problems(topology(a)))
    assert "reciprocal accepts" in " ".join(_topology_problems(topology(a, actor("b"))))
    assert "reciprocal send_to" in " ".join(_topology_problems(topology(actor("a"), b)))
    assert "conflicting" in " ".join(_topology_problems(topology(a, actor("a"), b)))


def test_stormfile_compiler_preserves_and_validates_mailbox_declarations(tmp_path):
    source = """
load("//projects/firestorm/defs:minions.star", "review_minion")
r = git_repo(name = "r", forge = "https://forge", repo = "o/r", clone = "ssh://forge/o/r.git")
i = forge_identity(login = "reviewer", token = env_secret("TOKEN"))
a = actor_bundle(name = "a", role = "critic", model = ModelRef("p/m"),
    template = PromptRef("prompts/critic.md.j2"), send_to = ["b"], accepts = [], max_queue_depth = 3)
b = actor_bundle(name = "b", role = "critic", model = ModelRef("p/m"),
    template = PromptRef("prompts/critic.md.j2"), accepts = ["a"], send_to = [], max_outbound_parked = 4)
one = review_minion(name = "one", repo = r, critic = a, identity = i)
two = review_minion(name = "two", repo = r, critic = b, identity = i)
apply([flowset(name = "directed", flows = [one, two])])
"""
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(source)
    bundle = build_stormfile(stormfile)
    first, second = bundle.manifest["flowsets"][0]["flows"]
    assert first["attr"]["critic"]["send_to"] == ["b"]
    assert first["attr"]["critic"]["max_queue_depth"] == 3
    assert second["attr"]["critic"]["max_queue_depth"] == 16
    assert second["attr"]["critic"]["max_outbound_parked"] == 4
    stormfile.write_text(source.replace('accepts = ["a"]', "accepts = []"))
    with pytest.raises(BundleError, match="reciprocal accepts"):
        build_stormfile(stormfile)


def event(sequence, kind, now, **kwargs):
    return {
        "runner_sequence": sequence,
        "type": kind,
        "recorded_at": datetime.fromtimestamp(now, timezone.utc).isoformat(),
        **kwargs,
    }


def test_ack_requires_accepted_journal_and_settlement_is_causal(box):
    post(box, "one")
    post(box, "two")
    box.delivered("one", "runner", now=1)
    box.delivered("two", "runner", now=1)
    box.observe("b", "runner", event(1, "owner_message", 2, command_id="one"))
    assert box.get("one")["state"] == "delivered"
    box.observe("b", "runner", event(2, "command_result", 3, command_id="one", status="accepted"))
    assert box.get("one")["state"] == "acknowledged"
    box.observe("b", "runner", event(3, "agent_settled", 4, aborted=True))
    assert box.get("one")["state"] == "acknowledged"
    box.observe("b", "runner", event(4, "agent_settled", 5))
    assert box.get("one")["state"] == "settled"
    assert box.get("two")["state"] == "delivered"
    box.observe("b", "runner", event(4, "agent_settled", 6))
    assert box.get("one")["settled_at"] == 5


@pytest.mark.parametrize("ack_first", [True, False])
def test_failed_turn_rejects_observed_mailbox_input_without_replaying_it(box, ack_first):
    post(box, "one")
    post(box, "two")
    box.delivered("one", "runner", now=1)
    box.delivered("two", "runner", now=1)
    box.observe("b", "runner", event(1, "owner_message", 2, command_id="one"))
    if ack_first:
        box.observe("b", "runner", event(2, "command_result", 3, command_id="one", status="accepted"))
    box.observe("b", "runner", event(4, "agent_settled", 5, model_error_sequence=3))
    if not ack_first:
        box.observe("b", "runner", event(5, "command_result", 6, command_id="one", status="accepted"))
    assert box.get("one")["state"] == "rejected"
    assert box.get("two")["state"] == "delivered"


def test_settlement_can_precede_rpc_acceptance_record(box):
    post(box, "one")
    box.delivered("one", "runner", now=1)
    box.observe("b", "runner", event(1, "owner_message", 2, command_id="one"))
    box.observe("b", "runner", event(2, "agent_settled", 3))
    assert box.get("one")["state"] == "delivered"
    box.observe("b", "runner", event(3, "command_result", 4, command_id="one", status="accepted"))
    assert box.get("one")["state"] == "settled"


def test_expired_parked_allowance_is_reusable_across_targets(box):
    box.configure("a", {"max_outbound_parked": 1})
    box.configure("b", {"max_queue_depth": 1})
    box.configure("c", {"max_queue_depth": 1})
    post(box, "busy-b")
    post(box, "busy-c", target="c")
    post(box, "expired", ttl_seconds=2)
    assert post(box, "new", target="c", now=3)["status"] == "backpressured"
    assert box.get("expired")["state"] == "dead_lettered"


@pytest.fixture
def host_rig(tmp_path):
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    store = Store(tmp_path / "web.sqlite3")
    for actor in ("a", "b"):
        dispatch.watches.mailbox.configure(actor, {})
        add_job(store, actor, actor, "goal:repo")
        store.register_activation(
            activation_id=f"{actor}-runner", job_id=actor, role="supervisor", task_ref="goal", tasking="test"
        )
    sends = []

    class Runner:
        async def send_message(self, id, message, *, expires_at=None):
            sends.append((id, message))
            return {"status": "accepted"}

    host = MailboxHost(dispatch.watches.mailbox, store, tmp_path, messenger=lambda sid: Runner())
    yield host, store, sends
    dispatch.db.close()
    store.db.close()


def test_host_waits_for_a_concurrent_dispatch_writer(host_rig, monkeypatch):
    host, _, _ = host_rig
    assert host.mailbox.db.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    assert host.mailbox.db.execute("PRAGMA busy_timeout").fetchone()[0] > 0
    post(host.mailbox, "expired", ttl_seconds=1)
    locked, release, committed = Event(), Event(), Event()

    def worker():
        with closing(DispatchStore(host.instance_root / "dispatch.sqlite3", migrate=False).db) as db:
            mailbox = Mailbox(db, migrate=False)
            with mailbox.transaction(immediate=True):
                post(mailbox, "worker-message", now=2)
                locked.set()
                assert release.wait(5)
            committed.set()

    def trace(sql):
        if "BEGIN IMMEDIATE" in sql.upper():
            release.set()

    pending = host.mailbox.pending

    def read_snapshot():
        rows = pending()
        if host.mailbox.db.in_transaction and not release.is_set():
            # A DEFERRED transaction reaches the read before requesting the
            # write lock. Commit the competing write while it has that snapshot.
            release.set()
            assert committed.wait(5)
        return rows

    monkeypatch.setattr(host.mailbox, "pending", read_snapshot)
    with ThreadPoolExecutor(max_workers=1) as pool:
        writer = pool.submit(worker)
        try:
            assert locked.wait(5)
            host.mailbox.db.set_trace_callback(trace)
            asyncio.run(host.run_once(now=2))
        finally:
            host.mailbox.db.set_trace_callback(None)
            release.set()
            writer.result(timeout=5)

    assert host.mailbox.get("expired")["state"] == "dead_lettered"
    assert host.mailbox.get("worker-message")["state"] == "delivered"


def test_host_delivery_retries_stable_id_and_ack_from_journal(host_rig):
    host, store, sends = host_rig
    post(host.mailbox, "one")
    asyncio.run(host.run_once(now=1))
    asyncio.run(host.run_once(now=2))
    assert [id for id, _ in sends] == ["one", "one"]
    assert host.mailbox.get("one")["state"] == "delivered"
    for sequence, kind, kwargs in [
        (1, "owner_message", {"command_id": "one"}),
        (2, "command_result", {"command_id": "one", "status": "accepted"}),
        (3, "agent_settled", {}),
    ]:
        record = event(sequence, kind, sequence + 2, **kwargs)
        record["sequence"] = record.pop("runner_sequence")
        record["activation_id"] = "b-runner"
        store.append_runner_event("b-runner", record)
    asyncio.run(host.run_once(now=4000))  # replay on-time ack before restart-time TTL
    assert host.mailbox.get("one")["state"] == "settled"
    assert len(sends) == 2


def test_dispatch_replays_durable_journal_without_console_and_retries_partial_line(host_rig):
    host, store, _ = host_rig
    post(host.mailbox, "one", ttl_seconds=5)
    asyncio.run(host.run_once(now=1))
    records = []
    for sequence, kind, kwargs in [
        (1, "owner_message", {"command_id": "one"}),
        (2, "command_result", {"command_id": "one", "status": "accepted"}),
        (3, "agent_settled", {}),
    ]:
        record = event(sequence, kind, sequence + 1, **kwargs)
        record["sequence"] = record.pop("runner_sequence")
        record["activation_id"] = "b-runner"
        records.append(json.dumps(record) + "\n")
    path = host.instance_root / "activations/b-runner/events.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text(records[0] + records[1][:-1])  # no newline means not durable yet
    asyncio.run(host.run_once(now=2))
    assert host.mailbox.get("one")["state"] == "delivered"
    assert host.mailbox.cursor("b-runner") == 1
    with path.open("a") as stream:
        stream.write("\n" + records[2])
    asyncio.run(host.run_once(now=4000))
    assert [event["runner_sequence"] for event in store.events("b-runner")] == [1, 2, 3]
    # Dispatch imported each event once even though the console was absent.
    assert host.mailbox.get("one")["state"] == "settled"
    assert host.mailbox.get("one")["acked_at"] == 3
    assert host.mailbox.cursor("file:b-runner") == path.stat().st_size
    # Recovery resumes at the durable byte cursor with no duplicate effects.
    reopened = MailboxHost(host.mailbox, store, host.instance_root)
    reopened.replay()
    assert host.mailbox.get("one")["settled_at"] == 4


def test_fanout_and_reply_share_cost_root_across_replay(host_rig):
    host, store, _ = host_rig
    host.mailbox.configure("c", {})
    add_job(store, "c", "c", "goal:repo")
    store.register_activation(activation_id="c-runner", job_id="c", role="supervisor", task_ref="goal", tasking="test")
    root = "activation:a-runner"
    post(host.mailbox, "one", plan_root_id=root, correlation_id="caller-label")
    post(host.mailbox, "two", target="c", plan_root_id=root)
    asyncio.run(host.run_once(now=1))

    for sid, message in (("b-runner", "one"), ("c-runner", "two")):
        records = []
        for sequence, kind, fields in [
            (1, "owner_message", {"command_id": message}),
            (2, "command_result", {"command_id": message, "status": "accepted"}),
            (3, "agent_start", {"causal_command_id": message}),
            (4, "message_end", {"message": {"role": "assistant", "usage": {"cost": {"total": 1.25}}}}),
            (5, "agent_settled", {}),
        ]:
            record = event(sequence, kind, sequence + 1, **fields)
            record["sequence"] = record.pop("runner_sequence")
            records.append(json.dumps({**record, "activation_id": sid}) + "\n")
        path = host.instance_root / f"activations/{sid}/events.jsonl"
        path.parent.mkdir(parents=True)
        path.write_text("".join(records))

    restarted = MailboxHost(host.mailbox, store, host.instance_root, messenger=host.messenger)
    asyncio.run(restarted.run_once(now=9))
    assert post(host.mailbox, "reply", sender="b", target="a", parent_msg_id="one", now=9)["status"] == "queued"
    asyncio.run(restarted.run_once(now=10))
    assert host.mailbox.get("reply")["plan_root_id"] == root
    assert store.envelopes.root("mailbox:reply") == root
    assert store.envelopes.usage(root)["cost_usd"] == 2.5
    assert store.envelopes.usage(root)["model_calls"] == 2
    assert store.envelopes.usage(root)["message_fanout"] == 3
    assert store.envelopes.usage("activation:b-runner")["cost_usd"] == 0
    assert store.envelopes.usage("caller-label") is None


def test_host_never_broadcasts_and_does_not_rebind_uncertain_delivery(host_rig):
    host, store, sends = host_rig
    post(host.mailbox, "one")
    asyncio.run(host.run_once(now=1))
    store.set_session_status("b-runner", "archived")
    store.register_activation(
        activation_id="replacement", job_id="b", role="supervisor", task_ref="goal", tasking="replacement"
    )
    asyncio.run(host.run_once(now=2))
    assert len(sends) == 1
    assert host.mailbox.get("one")["state"] == "delivered"
    with pytest.raises(ValueError, match="rebound"):
        host.mailbox.delivered("one", "replacement", now=3)


def test_backpressure_is_immediate_and_host_promotes_after_settle(host_rig):
    host, _, sends = host_rig
    host.mailbox.configure("b", {"max_queue_depth": 1})
    assert post(host.mailbox, "one")["status"] == "queued"
    assert post(host.mailbox, "two", now=1)["status"] == "backpressured"
    assert not sends  # send() never calls the runner
    asyncio.run(host.run_once(now=2))
    assert [id for id, _ in sends] == ["one"]
    host.mailbox.acknowledge("one", now=3)
    host.mailbox.settle("one", now=4)
    asyncio.run(host.run_once(now=5))
    assert [id for id, _ in sends] == ["one", "two"]
    assert host.mailbox.get("two")["backpressure_wait_s"] == 3


def test_ttl_notifies_sender_first_and_failed_notice_escalates(host_rig):
    host, store, sends = host_rig
    post(host.mailbox, "one", ttl_seconds=5)
    asyncio.run(host.run_once(now=5))
    assert host.mailbox.get("one")["state"] == "dead_lettered"
    assert host.mailbox.get(failure_id("one"))["to_actor"] == "a"
    assert not store.list_consultations()
    assert sends[0][0] == failure_id("one")
    asyncio.run(host.run_once(now=6))
    assert len([r for r in host.mailbox.messages() if r["kind"] == "escalation"]) == 1
    store.set_session_status("a-runner", "archived")
    asyncio.run(host.run_once(now=4000))
    assert len(store.list_consultations()) == 1
    assert json.loads(store.consultation("a")["evidence_refs"]) == ["actor_message:one"]
    asyncio.run(host.run_once(now=4001))
    assert len(store.list_consultations()) == 1


def test_paused_sender_gets_durable_recovery_before_human(host_rig):
    host, store, _ = host_rig
    store.q.set_job_state(job_id="a", state="paused")
    store.db.commit()
    post(host.mailbox, "one", ttl_seconds=5)
    asyncio.run(host.run_once(now=5))
    assert host.mailbox.get(failure_id("one"))["state"] == "queued"
    assert not store.list_consultations()


def test_sender_without_any_session_can_raise_human_consultation(host_rig):
    host, store, _ = host_rig
    add_job(store, "no-session", "No session", "goal:repo")
    post(host.mailbox, "one", sender="no-session", ttl_seconds=5)
    asyncio.run(host.run_once(now=5))
    question = store.consultation("no-session")
    assert question["job_id"] == "no-session"
    assert question["session_id"] == "" and question["state"] == "awaiting_owner"


def test_ttl_absent_sender_consultation_fallback(host_rig):
    host, store, _ = host_rig
    store.set_session_status("a-runner", "archived")
    post(host.mailbox, "one", ttl_seconds=5)
    asyncio.run(host.run_once(now=5))
    assert host.mailbox.get(failure_id("one")) is None
    assert store.consultation("a")["state"] == "awaiting_owner"


def test_unbound_is_not_unrestricted_legacy_authority(box):
    assert not box.policy("new-actor")["bound"]
    assert post(box, "unbound", target="new-actor")["status"] == "backpressured"
    box.maintain(now=1)
    assert box.get("unbound")["state"] == "backpressured"
    box.configure("new-actor", {"accepts": []})
    box.maintain(now=2)
    assert box.get("unbound")["state"] == "rejected"
    assert "topology" in box.get("unbound")["dead_letter_reason"]
    box.configure("new-actor", {})
    assert box.policy("new-actor")["bound"]
    assert post(box, "legacy", target="new-actor", now=3)["status"] == "queued"


def test_queued_messages_are_revalidated_before_delivery(host_rig):
    host, _, sends = host_rig
    post(host.mailbox, "one")
    host.mailbox.configure("b", {"accepts": []})
    asyncio.run(host.run_once(now=1))
    assert host.mailbox.get("one")["state"] == "rejected"
    assert all(id != "one" for id, _ in sends)


@pytest.mark.parametrize("exit_event", [None, "pi_process_exited", "runner_stopped"])
def test_acknowledged_runner_loss_releases_capacity_without_redelivery(host_rig, exit_event):
    host, store, sends = host_rig
    host.mailbox.configure("b", {"max_queue_depth": 1})
    post(host.mailbox, "one")
    post(host.mailbox, "two", now=1)
    asyncio.run(host.run_once(now=2))
    host.mailbox.acknowledge("one", now=3)
    if exit_event:
        host.mailbox.observe("b", "b-runner", event(1, exit_event, 4))
    else:
        store.set_session_status("b-runner", "archived")
    asyncio.run(host.run_once(now=5))
    assert host.mailbox.get("one")["state"] == "rejected"
    assert host.mailbox.get("two")["state"] != "backpressured"
    assert [id for id, _ in sends].count("one") == 1


def test_no_primary_runner_never_routes_to_lone_worker(host_rig):
    host, store, sends = host_rig
    store.set_session_status("b-runner", "archived")
    store.register_activation(activation_id="worker", job_id="b", role="mender", task_ref="task", tasking="work")
    post(host.mailbox, "one")
    asyncio.run(host.run_once(now=1))
    assert not sends and host.mailbox.get("one")["state"] == "queued"
    store.register_activation(
        activation_id="replacement", job_id="b", role="supervisor", task_ref="goal", tasking="work"
    )
    asyncio.run(host.run_once(now=2))
    assert sends[0][0] == "one"
    assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "replacement"


def test_recovery_creation_and_handled_marker_commit_together(host_rig, monkeypatch):
    host, _, _ = host_rig
    post(host.mailbox, "one", ttl_seconds=1)
    host.mailbox.maintain(now=1)
    saved = host.mailbox.q.failure_handled

    def fail(*args, **kwargs):
        raise RuntimeError("simulated crash before handled marker")

    monkeypatch.setattr(host.mailbox.q, "failure_handled", fail)
    with pytest.raises(RuntimeError, match="simulated crash"):
        host.failures(1)
    assert host.mailbox.get(failure_id("one")) is None
    monkeypatch.setattr(host.mailbox.q, "failure_handled", saved)
    host.failures(2)
    assert host.mailbox.get(failure_id("one"))
    assert not list(host.mailbox.q.unhandled_failures(host.mailbox.db))


def test_interrupted_old_recovery_reuses_envelope_after_sender_rotation(host_rig):
    host, store, sends = host_rig
    post(host.mailbox, "one", ttl_seconds=1)
    host.mailbox.maintain(now=1)
    host.mailbox.send(
        "b",
        "a",
        {"message": "failure", "session_id": "a-runner", "failed_message_id": "one"},
        id=failure_id("one"),
        kind="escalation",
        parent_msg_id="one",
        now=1,
        system=True,
    )
    store.set_session_status("a-runner", "archived")
    store.register_activation(activation_id="new-a", job_id="a", role="supervisor", task_ref="goal", tasking="work")
    post(host.mailbox, "independent", sender="b", target="a", now=2)
    asyncio.run(host.run_once(now=3))
    assert any(id == "independent" for id, _ in sends)
    assert json.loads(host.mailbox.get(failure_id("one"))["payload_json"])["session_id"] == "a-runner"
    assert not list(host.mailbox.q.unhandled_failures(host.mailbox.db))


def test_definitive_protocol_refusal_never_clears_observed_input(box):
    post(box, "one")
    box.delivered("one", "runner", now=1)
    box.observe("b", "runner", event(1, "owner_message", 2, command_id="one"))
    box.protocol_refused("one", now=3)
    assert box.get("one")["state"] == "delivered"
    assert box.q.delivery(box.db, id="one")["session_id"] == "runner"
    assert not list(box.q.protocol_refusals(box.db))


def test_mixed_version_cutover_preserves_queued_mail_without_uncertain_pin(host_rig):
    host, store, _ = host_rig

    async def exercise():
        with tempfile.TemporaryDirectory(prefix="mailbox-upgrade-") as short:
            root = Path(short)
            old_requests, admitted = [], []

            async def old_resident(reader, writer):
                request = json.loads(await reader.readline())
                old_requests.append(request)
                # Original binaries know legacy send_message but not mailbox deadlines.
                result = (
                    {"ok": True, "status": "accepted"}
                    if request["operation"] == "send_message"
                    else {"ok": False, "error": "unsupported operation"}
                )
                writer.write(json.dumps(result).encode() + b"\n")
                await writer.drain()
                writer.close()
                await writer.wait_closed()

            old_server = await asyncio.start_unix_server(old_resident, path=str(root / "old.sock"))
            journal = host.instance_root / "activations/new-b/events.jsonl"
            new_runner = RunnerHost(
                activation_id="new-b",
                cwd=root,
                session_dir=journal.parent / "pi",
                journal_path=journal,
                control_socket=root / "new.sock",
                events_socket=root / "e.sock",
            )

            async def command(kind, **fields):
                admitted.append((kind, fields))
                return {"success": True}

            new_runner.rpc, new_runner._phase = SimpleNamespace(command=command), "running"
            new_server = await asyncio.start_unix_server(new_runner._control_client, path=str(root / "new.sock"))
            host.messenger = lambda sid: RunnerClient(
                root / ("old.sock" if sid == "b-runner" else "new.sock"), root / "e.sock"
            )
            try:
                post(host.mailbox, "upgrade", now=time.time(), ttl_seconds=60)
                await host.run_once()
                row = host.mailbox.get("upgrade")
                assert row["state"] == "queued" and row["delivered_at"] is None
                assert host.mailbox.q.delivery(host.mailbox.db, id="upgrade") is None
                assert [r["operation"] for r in old_requests] == ["send_causal_mailbox_message"]
                view = snapshot(host.instance_root / "dispatch.sqlite3", actor="b")
                assert view["protocol_refusals"][0]["session_id"] == "b-runner"
                assert view["actors"][0]["bottleneck"] == "runner_protocol"
                # Do not repeatedly retry an immutable, known-incompatible resident.
                await host.run_once()
                assert len(old_requests) == 1
                # A compatible replacement can take unqualified mail before TTL even
                # if the old binary is still registered as running during cutover.
                store.register_activation(
                    activation_id="new-b", job_id="b", role="supervisor", task_ref="goal", tasking="resume"
                )
                await host.run_once()
                assert host.mailbox.get("upgrade")["state"] == "acknowledged"
                assert host.mailbox.q.delivery(host.mailbox.db, id="upgrade")["session_id"] == "new-b"
                assert len(admitted) == 1 and admitted[0][0] == "prompt"
                assert admitted[0][1]["expires_at"] == row["queued_at"] + row["ttl_seconds"]
                host.mailbox.send(
                    "a",
                    "b",
                    {"message": "explicit old address", "session_id": "b-runner"},
                    id="caller-pinned",
                    now=time.time(),
                    ttl_seconds=60,
                )
                await host.run_once()
                pinned = host.mailbox.get("caller-pinned")
                assert pinned["state"] == "queued"
                assert json.loads(pinned["payload_json"])["session_id"] == "b-runner"
                assert host.mailbox.q.delivery(host.mailbox.db, id="caller-pinned") is None
                assert len(admitted) == 1  # never redirect a caller-pinned address
            finally:
                old_server.close()
                new_server.close()
                await old_server.wait_closed()
                await new_server.wait_closed()

    asyncio.run(exercise())


def test_incompatible_resident_wait_uses_original_ttl_and_sender_first_recovery(host_rig):
    host, store, sends = host_rig
    compatible = host.messenger
    refused = []

    class OldResident:
        async def send_message(self, id, text, *, expires_at=None):
            refused.append((id, expires_at))
            raise RunnerUnsupported("unsupported operation")

    host.messenger = lambda sid: OldResident() if sid == "b-runner" else compatible(sid)
    post(host.mailbox, "wait-for-compatible", ttl_seconds=5)
    asyncio.run(host.run_once(now=1))
    assert host.mailbox.get("wait-for-compatible")["state"] == "queued"
    asyncio.run(host.run_once(now=4))
    queued = host.mailbox.get("wait-for-compatible")
    assert (queued["queued_at"], queued["ttl_seconds"], queued["state"]) == (0, 5, "queued")
    assert refused == [("wait-for-compatible", 5)]
    asyncio.run(host.run_once(now=5))
    assert host.mailbox.get("wait-for-compatible")["state"] == "dead_lettered"
    assert host.mailbox.get(failure_id("wait-for-compatible"))["to_actor"] == "a"
    assert any(id == failure_id("wait-for-compatible") for id, _ in sends)
    assert not store.list_consultations()
    assert store.console_session("b-runner")["status"] == "running"  # no forced rotation
    assert host.mailbox.q.delivery(host.mailbox.db, id="wait-for-compatible") is None


@pytest.mark.parametrize("log_name", ["events.jsonl", "lifecycle.jsonl"])
def test_retirement_journal_excludes_runner_before_session_is_archived(host_rig, log_name):
    host, store, sends = host_rig
    record = event(1, "runner_stopped", 1)
    record["sequence"] = record.pop("runner_sequence")
    record["activation_id"] = "b-runner"
    path = host.instance_root / "activations" / "b-runner" / log_name
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps(record) + "\n")
    post(host.mailbox, "fresh", ttl_seconds=10)
    store.register_activation(
        activation_id="replacement", job_id="b", role="supervisor", task_ref="goal", tasking="replacement"
    )

    asyncio.run(host.run_once(now=2))

    assert store.console_session("b-runner")["status"] == "running"
    assert not host.target("b", "b-runner")
    assert [id for id, _ in sends] == ["fresh"]
    assert host.mailbox.q.delivery(host.mailbox.db, id="fresh")["session_id"] == "replacement"


@pytest.mark.parametrize("request_may_have_arrived", [False, True])
def test_closed_socket_only_unbinds_definitely_unadmitted_first_attempt(host_rig, tmp_path, request_may_have_arrived):
    host, store, sends = host_rig
    control = tmp_path / "mail-control.sock"
    client = RunnerClient(control, tmp_path / "mail-events.sock")
    replacement = host.messenger
    host.messenger = lambda sid: client if sid == "b-runner" else replacement(sid)
    requests = []

    async def drop_response(reader, writer):
        requests.append(json.loads(await reader.readline()))
        writer.close()
        await writer.wait_closed()

    async def exercise():
        server = await asyncio.start_unix_server(drop_response, path=control, cleanup_socket=False)
        try:
            if not request_may_have_arrived:
                server.close()
                await server.wait_closed()
                assert control.is_socket()
            post(host.mailbox, "one", ttl_seconds=10)
            await host.run_once(now=1)
        finally:
            server.close()
            await server.wait_closed()
        # A failed connection on retry is not proof that the first request was unadmitted.
        await host.run_once(now=2)
        assert (host.mailbox.get("one")["queued_at"], host.mailbox.get("one")["ttl_seconds"]) == (0, 10)
        if request_may_have_arrived:
            assert [request["expires_at"] for request in requests] == [10]
            assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "b-runner"
        else:
            assert requests == []
            assert host.mailbox.get("one")["state"] == "queued"
            assert host.mailbox.q.delivery(host.mailbox.db, id="one") is None

        store.set_session_status("b-runner", "archived")
        store.register_activation(
            activation_id="replacement", job_id="b", role="supervisor", task_ref="goal", tasking="replacement"
        )
        await host.run_once(now=3)
        if request_may_have_arrived:
            assert sends == []
            assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "b-runner"
            await host.run_once(now=10)
            assert host.mailbox.get("one")["state"] == "dead_lettered"
        else:
            assert [id for id, _ in sends] == ["one"]
            assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "replacement"

    asyncio.run(exercise())


def test_busy_runner_does_not_pin_fresh_mail_during_recovery(host_rig):
    host, store, _ = host_rig
    attempts = []

    def messenger(sid):
        client = RunnerClient(Path("control.sock"), Path("events.sock"))

        async def request(_path, body):
            attempts.append((sid, body["expires_at"]))
            if sid == "b-runner":
                return {"ok": False, "error": "runner request failed: retry causal input when settled"}
            return {"ok": True, "status": "accepted"}

        client._request = request
        return client

    host.messenger = messenger
    post(host.mailbox, "one", ttl_seconds=10, plan_root_id="activation:a-runner")
    asyncio.run(host.run_once(now=1))
    assert host.mailbox.get("one")["state"] == "queued"
    assert host.mailbox.q.delivery(host.mailbox.db, id="one") is None
    store.set_session_status("b-runner", "archived")
    store.register_activation(
        activation_id="replacement", job_id="b", role="supervisor", task_ref="goal", tasking="replacement"
    )
    asyncio.run(host.run_once(now=2))
    assert attempts == [("b-runner", 10), ("replacement", 10)]
    assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "replacement"
    assert store.envelopes.root("mailbox:one") == "activation:a-runner"


@pytest.mark.parametrize("refusal", [RunnerBusy, RunnerUnsupported])
def test_refused_retry_keeps_an_earlier_uncertain_binding(host_rig, refusal):
    host, _, _ = host_rig
    attempts = 0

    class Runner:
        async def send_message(self, id, text, *, expires_at=None):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TimeoutError
            raise refusal("no input admitted")

    host.messenger = lambda sid: Runner()
    post(host.mailbox, "one")
    asyncio.run(host.run_once(now=1))
    asyncio.run(host.run_once(now=2))
    assert attempts == 2
    assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "b-runner"


def test_suspension_is_retryable_on_the_same_incarnation(host_rig):
    host, _, _ = host_rig
    attempts = []

    class Runner:
        async def send_message(self, id, text, *, expires_at=None):
            attempts.append((id, expires_at))
            if len(attempts) == 1:
                raise RunnerSuspended("storm execution is suspended")
            return {"status": "accepted"}

    host.messenger = lambda sid: Runner()
    post(host.mailbox, "one")
    asyncio.run(host.run_once(now=1))
    assert host.mailbox.get("one")["state"] == "delivered"
    assert len(host.mailbox.messages()) == 1  # no recovery for mere suspension
    asyncio.run(host.run_once(now=2))
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    assert host.mailbox.q.delivery(host.mailbox.db, id="one")["session_id"] == "b-runner"


def test_expired_control_handler_never_prompts_after_compaction(host_rig):
    host, store, _ = host_rig
    store.set_session_status("a-runner", "archived")

    async def exercise():
        with tempfile.TemporaryDirectory(prefix="mailbox-ttl-") as short:
            root = Path(short)
            journal = host.instance_root / "activations/b-runner/events.jsonl"
            runner = RunnerHost(
                activation_id="b-runner",
                cwd=root,
                session_dir=journal.parent / "pi",
                journal_path=journal,
                control_socket=root / "c.sock",
                events_socket=root / "e.sock",
            )
            calls = []

            async def command(kind, **fields):
                calls.append(kind)
                return {"success": True}

            runner.rpc = SimpleNamespace(command=command)
            runner._phase = "running"
            gate, received, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

            async def compact():
                try:
                    await gate.wait()
                finally:
                    runner._compaction_task = None

            compaction = asyncio.create_task(compact())
            runner._compaction_task = compaction
            send = runner.send_message

            async def observe(request, **kwargs):
                received.set()
                try:
                    return await send(request, **kwargs)
                finally:
                    finished.set()

            runner.send_message = observe
            server = await asyncio.start_unix_server(runner._control_client, path=str(root / "c.sock"))
            host.messenger = lambda sid: RunnerClient(root / "c.sock", root / "e.sock")
            try:
                post(host.mailbox, "deadline", now=time.time(), ttl_seconds=0.3)
                await host.run_once()
                assert received.is_set()
                assert host.mailbox.get("deadline")["state"] == "dead_lettered"
                gate.set()
                await asyncio.wait_for(finished.wait(), timeout=1)
                host.replay()
                assert not calls  # not even prompt/steer after the socket client timed out
                assert host.mailbox.get("deadline")["state"] == "dead_lettered"
            finally:
                gate.set()
                await compaction
                server.close()
                await server.wait_closed()

    asyncio.run(exercise())


def test_stalled_receivers_do_not_start_healthy_delivery_after_ttl(host_rig):
    host, store, sends = host_rig
    current = [0.0]
    gate = asyncio.Event()
    seen = []

    class Runner:
        def __init__(self, sid):
            self.sid = sid

        async def send_message(self, id, text, *, expires_at=None):
            seen.append(id)
            if id.startswith("stall-"):
                if len(seen) == 8:
                    current[0] = 4.0
                    gate.set()
                await gate.wait()
            return {"status": "accepted"}

    for n in range(9):
        actor = f"receiver-{n}"
        add_job(store, actor, actor, "goal:repo")
        store.register_activation(activation_id=actor, job_id=actor, role="supervisor", task_ref="goal", tasking="work")
        host.mailbox.configure(actor, {})
        post(host.mailbox, f"stall-{n}" if n < 8 else "expired-healthy", target=actor, ttl_seconds=3)
    host.messenger = Runner
    host.clock = lambda: current[0]
    asyncio.run(host.run_once())
    assert "expired-healthy" not in seen
    assert host.mailbox.get("expired-healthy")["state"] == "dead_lettered"


def test_critical_paths_support_deeper_than_python_recursion_limit(box):
    post(box, "base")
    base = box.get("base")
    messages = [
        {
            **base,
            "id": str(n),
            "parent_msg_id": str(n - 1) if n else None,
            "correlation_id": "deep",
            "queued_at": n,
            "acked_at": n,
            "settled_at": n + 1,
            "state": "settled",
        }
        for n in range(1500)
    ]
    view = project(messages, [], now=1500)
    [path] = view["critical_paths"]
    assert len(path["sequence"]) == 1500 and path["duration_s"] == 1500


def test_bottleneck_cycle_projection_and_correlation_path(box, tmp_path):
    box.configure("b", {"max_queue_depth": 1})
    post(box, "one")
    post(box, "two", now=1)
    box.observe("a", "a-runner", event(1, "runner_ready", 0))
    box.observe("a", "a-runner", event(2, "agent_start", 2))
    box.observe("a", "a-runner", event(3, "turn_start", 3))
    box.observe("a", "a-runner", event(4, "message_end", 5, message={"role": "assistant"}))
    box.observe("a", "a-runner", event(5, "agent_settled", 6))
    finish(box, "one", now=7)
    finish(box, "two", now=8)
    box.send("b", "c", {"message": "child"}, id="child", parent_msg_id="one", now=8)
    view = snapshot(tmp_path / "dispatch.sqlite3", now=10)
    a = next(r for r in view["actors"] if r["actor"] == "a")
    assert (a["active_s"], a["waiting_provider_s"], a["waiting_mailbox_s"], a["idle_s"]) == (2, 2, 2, 4)
    assert sum(a[key] for key in ("active_s", "waiting_provider_s", "waiting_mailbox_s", "idle_s")) == 10
    path = next(p for p in view["critical_paths"] if p["correlation_id"] == "one")
    assert path["sequence"] == ["one", "child"]
    assert path["duration_s"] == 9  # 7 + (10 - 8), no unrelated gap
    assert path["bottleneck_actor"] == "b"
    post(box, "queued-b", target="b", now=9)
    post(box, "parked-b", target="b", now=9)
    pressure = snapshot(tmp_path / "dispatch.sqlite3", actor="b", now=10)
    assert pressure["actors"][0]["bottleneck"] == "mailbox_headroom"
    assert pressure["actors"][0]["backpressured_depth"] == 1
    assert project([], [], now=10) == {"actors": [], "critical_paths": []}


def test_cycle_sweep_preserves_phase_priority_and_parked_boundaries():
    def message(index, a, b, state):
        return {
            "id": str(index),
            "correlation_id": str(index),
            "parent_msg_id": None,
            "from_actor": "a",
            "to_actor": "b",
            "queued_at": 0,
            "acked_at": None,
            "settled_at": None,
            "state": state,
            "backpressured_at": a,
            "backpressure_wait_s": b - a,
        }

    messages = [
        message(1, -2, 4, "queued"),  # began before the cycle
        message(2, 3, 10, "queued"),  # overlaps first interval
        message(3, 9, 7, "queued"),  # empty/inverted interval
        message(4, 11, 11, "backpressured"),  # open through now
    ]
    events = [
        {"actor": "a", "session_id": session, "at": at, "phase": phase}
        for at, session, phase in [
            (1, "one", "waiting_provider"),
            (2, "one", "active"),
            (2, "one", "idle"),  # last row at the same time wins
            (5, "two", "idle"),
            (3, "two", "active"),  # even for unsorted input, last eligible row wins
            (4, "three", "waiting_provider"),
            (6, "two", "idle"),
            (8, "three", "idle"),
            (12, "three", "active"),  # no duration at now
            (13, "three", "waiting_provider"),
        ]
    ] + [{"actor": "future", "session_id": "not-yet", "at": 13, "phase": "active"}]
    a, _, future = project(messages, events, now=12)["actors"]
    cycle = ("active_s", "waiting_provider_s", "waiting_mailbox_s", "idle_s")
    assert [a[key] for key in cycle] == [3, 3, 5, 1]
    assert a["cycle_started_at"] == 0
    assert a["backpressure_wait_s"] == 14  # summed per message, unlike disjoint cycle time
    assert future["cycle_started_at"] == 12
    assert all(future[key] == 0 for key in cycle)


def test_batched_views_keep_full_correlations_and_only_relevant_refusals(box, tmp_path):
    post(box, "root")
    finish(box, "root", now=2)
    post(box, "long", sender="b", target="c", parent_msg_id="root", now=2)
    post(box, "short", sender="b", target="d", parent_msg_id="root", now=7)
    post(box, "unrelated", sender="a", target="a", now=8)
    with box.transaction():
        box.q.record_refusal(box.db, id="short", session_id="d-runner", now=8, reason="unsupported")
    path = tmp_path / "dispatch.sqlite3"
    actors = ["a", "b", "c", "d", "unknown"]
    views = snapshots(path, actors, now=10)
    assert views == {actor: snapshot(path, actor, now=10) for actor in actors}
    [critical_path] = views["d"]["critical_paths"]
    assert critical_path["sequence"] == ["root", "long"]  # d participated, but not on the longest branch
    assert views["d"]["actors"][0]["bottleneck"] == "runner_protocol"
    assert [r["message_id"] for r in views["b"]["protocol_refusals"]] == ["short"]
    assert "protocol_refusals" not in views["a"]
    assert "protocol_refusals" not in views["c"]
    assert [p["correlation_id"] for p in views["a"]["critical_paths"]] == ["root", "unrelated"]
    assert views["unknown"] == {"actors": [], "critical_paths": []}
    assert snapshots(tmp_path / "missing.sqlite3", actors, now=10) is None
