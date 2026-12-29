"""A summit: a prime with no minions attached, the director's partner for surveying and planning. It
waits quietly for the director instead of being told to dispatch work it cannot, steers other primes'
goals and plans, and is promoted in place by attaching its minions."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from types import SimpleNamespace

import pytest
from starlette.testclient import TestClient
from test_supervise import NOW, Rig, _park_chat, _saved_chat, pull, seed_review_job

from firestorm import app as app_module
from firestorm.bundles.personas import coordinator_actor_defaults
from firestorm.driver.scheduler import DispatchStore
from firestorm.mailbox_host import MailboxHost
from firestorm.mcp import build_control_server
from firestorm.plugins.forgejo import ForgejoError
from firestorm.runtime.journal import EventJournal, runner_journal_path
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.legacy_retirement import legacy_retirement


def summit(rig: Rig) -> str:
    cfg = rig.web.storm_configuration("sv-netauth")
    rig.web.revise_storm_configuration(
        "sv-netauth",
        expected_revision=cfg["revision"],
        options={**cfg["options"], "minions": []},
        note="A summit",
    )
    return rig.start()


def test_a_summit_waits_quietly_for_the_director_until_it_is_promoted(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = summit(rig)
    rig.settle(head)
    rig.tick(10)
    rig.tick(20)
    assert "Nothing of yours is in flight" not in rig.told(head)
    # Promoted in place: with an implementer attached, an idle prime is told to dispatch again.
    rig.ask(head, "attach_minion", minion="mend")
    rig.tick(30)
    rig.settle(head)
    rig.tick(40)
    rig.settle(head)
    rig.tick(50)
    assert "attached the mend minion" in rig.told(head) and "Nothing of yours is in flight" in rig.told(head)


def test_a_prime_steers_another_primes_goal_and_plan_but_never_its_own_goal(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = summit(rig)
    commands.create_supervisor(
        rig.web, name="other", title="Other", goal="The old goal.", project=rig.web.projects()[0]
    )
    rig.ask(head, "steer_goal", job="sv-other", goal="Retire the walker owners first.", reason="survey found it")
    rig.ask(head, "steer_goal", job="sv-netauth", goal="Something easier.", reason="tired")
    rig.ask(
        head,
        "queue_plan_item",
        job="sv-other",
        item="walker-owner",
        done="WalkerOwner leaves Godot.",
        depends=["survey"],
        note="From the summit's survey.",
    )
    rig.tick(10)
    rig.settle(head)
    rig.tick(20)
    told = rig.told(head)
    assert commands.job_goal(rig.web, "sv-other") == "Retire the walker owners first."
    assert "restated sv-other's goal: its prime starts again on a fresh session with it" in told
    assert "refused: a prime does not restate its own goal; the director does" in told
    assert commands.job_goal(rig.web, "sv-netauth") != "Something easier."
    queued = json.loads((tmp_path / "ledgers" / "sv-other" / "plan.jsonl").read_text().splitlines()[-1])
    assert {key: queued[key] for key in ("event", "item", "done", "depends", "by")} == {
        "event": "queued",
        "item": "walker-owner",
        "done": "WalkerOwner leaves Godot.",
        "depends": ["survey"],
        "by": "head:sv-netauth",
    }
    assert "queued walker-owner on sv-other's plan" in told


def test_apex_drives_conversations_and_answers_worker_consultations(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Survey the work.", mode="summit")
    service = rig.make(apex["job_id"])
    rig.tick(0, service=service)
    [head] = [launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "supervisor"]
    rig.ask(head, "steer_subgoals", job="sv-netauth", subgoals=["Preserve existing shader descriptors."])
    rig.ask(head, "start_conversation", mode="implementer", task="Inspect shader cache layout.")
    rig.tick(10, service=service)
    rig.settle(head)
    rig.tick(20, service=service)
    assert commands.job_subgoals(rig.web, "sv-netauth") == ["Preserve existing shader descriptors."]
    [conversation] = [entry for entry in rig.web.conversations() if entry["mode"] == "implementer"]
    conv_job = conversation["job_id"]
    rig.web.register_activation(
        activation_id="impl-1", job_id=conv_job, role="implementer", task_ref=f"goal:{conv_job}", tasking="Inspect"
    )
    rig.ask(head, "send_storm_message", job=conversation["id"], message="Check pipeline descriptors too.")
    rig.tick(30, service=service)
    [message] = rig.dispatch.watches.mailbox.messages()
    assert message["to_actor"] == conv_job and message["state"] == "queued"
    assert "Check pipeline descriptors too." in json.loads(message["payload_json"])["message"]
    assert json.loads(message["payload_json"])["session_id"] is None
    assert not rig.web.pending_session_messages("impl-1")

    class Runner:
        async def send_message(self, id, message, *, expires_at=None):
            return {"status": "accepted"}

    host = MailboxHost(rig.dispatch.watches.mailbox, rig.web, rig.runners.root, messenger=lambda sid: Runner())
    asyncio.run(host.run_once(now=(NOW + timedelta(seconds=31)).timestamp()))
    for sequence, kind, extra in [
        (1, "owner_message", {"command_id": message["id"]}),
        (2, "command_result", {"command_id": message["id"], "status": "accepted"}),
        (3, "agent_settled", {}),
    ]:
        rig.web.append_runner_event(
            "impl-1",
            {
                "activation_id": "impl-1",
                "sequence": sequence,
                "type": kind,
                "recorded_at": (NOW + timedelta(seconds=31 + sequence)).isoformat(),
                **extra,
            },
        )
    # A detached conversation is excluded from Store.jobs() by default, but not replay.
    assert conv_job not in {job["id"] for job in rig.web.jobs()}
    restarted = MailboxHost(rig.dispatch.watches.mailbox, rig.web, rig.runners.root)
    asyncio.run(restarted.run_once(now=(NOW + timedelta(seconds=5000)).timestamp()))
    assert restarted.mailbox.get(message["id"])["state"] == "settled"
    assert len(restarted.mailbox.messages()) == 1

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = None
    runtime.reply_locks = {}
    runtime.owner_question_ttl = 3600
    cid = asyncio.run(
        runtime.question(
            conv_job,
            "Descriptor layout",
            "Should cache keys include pipeline flags?",
            session_id="impl-1",
            details={
                "decision_needed": "Include pipeline flags in cache key?",
                "understanding": "Avoids stale shader reuse.",
                "unresolved_reason": "Changes binary cache format.",
                "options": [
                    {"id": "include", "label": "Include flags", "consequence": "Cold cache once.", "recommended": True},
                    {"id": "skip", "label": "Keep format", "consequence": "Manual invalidation."},
                ],
            },
        )
    )
    assert rig.web.list_consultations(job_id=conv_job)[0]["id"] == cid
    rig.ask(
        head,
        "answer_consultation",
        job=conversation["id"],
        consultation_id=cid,
        expected_revision=1,
        option_id="include",
    )
    rig.runners.summaries["impl-1"] = {"agent_phase": "settled", "is_streaming": False}
    rig.ask(head, "close_conversation", job=conversation["id"])
    rig.tick(40, service=service)
    decision = rig.web.consultation_detail(cid)
    assert decision["state"] == "applied"
    assert decision["decision"]["answered_by"] == ("apex:" + apex["job_id"])
    assert decision["messages"][-1]["role"] == "apex"
    assert rig.web.job(conv_job)["state"] == "running"
    [reply] = rig.web.q.deliverable_replies(session_id="impl-1").fetchall()
    assert reply.consultation_id == cid and reply.status == "queued"

    class ReplyRunner:
        async def send_message(self, key, message, attachments):
            assert key == reply.idempotency_key
            assert f"Apex ({apex['job_id']}) answered your question: Include flags." in message
            return {"status": "accepted"}

    asyncio.run(runtime._deliver_pending_replies("impl-1", ReplyRunner()))
    assert rig.web.q.reply(idempotency_key=reply.idempotency_key).status == "accepted"
    rig.settle("impl-1")
    rig.ask(head, "close_conversation", job=conversation["id"])
    rig.tick(41, service=service)
    assert rig.web.job(conv_job)["state"] == "done"


def record_helper_exit(rig: Rig, sid: str) -> None:
    rig.web.append_runner_event(
        sid,
        {
            "activation_id": sid,
            "sequence": rig.web.console_session(sid)["runner_cursor"] + 1,
            "type": "runner_stopped",
            "stop_command_id": f"hibernate:{sid}",
        },
    )


def test_starting_apex_can_dry_run_a_legacy_child(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    rig.ask(head, "start_conversation", mode="implementer", task="Audit one adapter.")
    rig.tick(1)
    [child] = [conversation["id"] for conversation in rig.web.conversations()]
    rig.settle(head)
    rig.ask(head, "retire_legacy_helper", job=child)
    rig.tick(2)
    assert '"assignment": "Audit one adapter."' in rig.told(head)
    assert rig.web.job(child)["state"] == "running"


@pytest.mark.parametrize(
    "mode,status", [("implementer", "running"), ("investigate", "running"), ("implementer", "hibernated")]
)
def test_legacy_retirement_retains_implementation_and_transcript(tmp_path: Path, mode: str, status: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode=mode, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER)[
        "job_id"
    ]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    transcript = _saved_chat(tmp_path, sid)
    workspace = rig.runners.launched[-1]["cwd"]
    workspace.mkdir(parents=True, exist_ok=True)
    unpublished = workspace / "findings.md"
    unpublished.write_text("unpublished audit notes")
    if status == "hibernated":
        rig.web.set_session_status(sid, status, ended_at=NOW.isoformat())
        record_helper_exit(rig, sid)
    else:
        rig.settle(sid)
        rig.runners.summaries[sid].update(phase="running", active_tools=0, pending_messages=False)

    def call(**kwargs):
        return asyncio.run(
            legacy_retirement(
                rig.web.path,
                rig.dispatch_path,
                job,
                caller=commands.CONTROL_MCP_OWNER,
                driver=rig.runners.driver,
                **kwargs,
            )
        )

    preview = call()
    assert preview["head"] == sid and preview["head_status"] == status and preview["blockers"] == []
    assert preview["assignment"] == "Audit one adapter."
    assert rig.web.job(job)["state"] == "running"
    assert not [e for e in rig.web.events(sid) if e["type"] == "conversation_legacy_retired"]
    with pytest.raises(ValueError, match="independent completion evidence"):
        call(expected_head=sid, expected_event=preview["event"])
    result = call(
        expected_head=sid, expected_event=preview["event"], evidence="Compared the report to fixture A; audit log #42."
    )
    assert result["state"] == "done" and result["workspace_retained"]
    events = rig.web.events(sid)
    [retired] = [e for e in events if e["type"] == "conversation_legacy_retired"]
    assert retired["verified_by"] == commands.CONTROL_MCP_OWNER and retired["reviewed_through"] == preview["event"]
    assert not [e for e in events if e["type"] in {"conversation_finish_requested", "conversation_auto_closed"}]
    if status == "running":
        # The retirement trigger must take the real close/stop/free path, not just
        # make the runner ineligible for future sweeps.
        rig.tick(1, service, sweep=False)
        assert sid in rig.runners.stopped
        assert rig.web.console_session(sid)["status"] == "archived"
        assert not rig.checkout.removed
    # Aged DONE implementers are ordinarily GC candidates, even without a worktree.
    assert not rig.web.q.worktree_gc_candidates(cutoff=10**12, job_id=job, worktree_modes='["implementer"]').fetchone()
    assert transcript.is_file() and unpublished.read_text() == "unpublished audit notes"
    rig.web.reopen_conversation(job, prompt="Please audit one more adapter.")
    assert rig.web.job(job)["state"] == "running"


@pytest.mark.parametrize(
    "race",
    ["input", "later_turn", "head", "mail", "outbound", "wake", "child", "pr", "repair", "consultation", "reply"],
)
def test_legacy_retirement_rechecks_after_dry_run(tmp_path: Path, race: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    if race == "wake":
        # Schedule while the activation still owns the timer; dry-run will expose it after parking.
        rig.web.schedule_agent_wake(sid, "follow-up", 60, "Check again.", now=NOW)
    rig.web.set_session_status(sid, "hibernated", ended_at=NOW.isoformat())
    record_helper_exit(rig, sid)

    def call(**kwargs):
        return asyncio.run(
            legacy_retirement(rig.web.path, rig.dispatch_path, job, caller=commands.CONTROL_MCP_OWNER, **kwargs)
        )

    preview = call()
    assert preview["blockers"] == (["pending timer or reopen/wake"] if race == "wake" else [])
    errors = {
        "input": "pending input",
        "mail": "pending actor mailbox",
        "outbound": "pending actor mailbox",
        "wake": "pending timer",
        "child": "open child",
        "pr": "unfinished owned pull request",
        "repair": "pending repair",
        "consultation": "pending consultation",
        "reply": "pending consultation reply",
        "later_turn": "head or transcript changed",
        "head": "head or transcript changed",
    }
    if race == "input":
        rig.web.queue_director_message(job, sid, "later-work", "Please keep working.")
    elif race == "later_turn":
        rig.web.append(sid, job, "owner_message", {"message": "Later work on the same head."})
    elif race == "head":
        rig.web.register_activation(
            activation_id="replacement",
            job_id=job,
            role="implementer",
            task_ref=f"goal:{job}",
            tasking="Audit another adapter.",
        )
    elif race == "mail":
        rig.dispatch.watches.mailbox.send("sv-netauth", job, {"message": "Keep going."}, system=True)
    elif race == "outbound":
        rig.dispatch.watches.mailbox.send(job, "sv-netauth", {"message": "Open handoff."}, system=True)
    elif race == "child":
        commands.create_agent(rig.web, task="Child audit", started_by=job)  # Older launches lack a parent link.
    elif race == "pr":
        repo = service.config.repo
        rig.web.register_pr_ownership(service.config.repo_key, pull(11, head_repo=repo, base_repo=repo), job)
    elif race == "repair":
        repo = service.config.repo
        rig.web.register_pr_ownership(
            service.config.repo_key, pull(11, head_repo=repo, base_repo=repo, state="closed", merged=True), job
        )
        with rig.web.db:
            rig.web.q.enqueue_pr_repair(
                owner_job_id=job,
                repo=service.config.repo_key,
                pr_number=11,
                head_sha="a" * 40,
                branch="arrdem/audit",
                base_ref="trunk",
                base_sha="b" * 40,
                patch_base_sha="b" * 40,
                validated_base_sha="b" * 40,
                publication="audit-review",
                policy_pin=None,
                prompt="Follow up on review.",
            )
    elif race in {"consultation", "reply"}:
        with rig.web.db:
            rig.web.q.open_consultation(
                id="question",
                job_id=job,
                session_id=sid,
                state="applied" if race == "reply" else "awaiting_owner",
                revision=1,
                title="Next audit?",
                question="Decide.",
                decision_needed="",
                understanding="",
                options="[]",
                evidence_refs="[]",
                unresolved_reason="",
                blocked_scope="",
                independent_work="[]",
                affected_assignments="[]",
            )
            if race == "reply":
                rig.web.q.queue_reply_once(idempotency_key="audit-reply", consultation_id="question", message="Yes.")

    with pytest.raises(ValueError, match=errors[race]):
        call(expected_head=sid, expected_event=preview["event"], evidence="Independently reviewed audit log #42.")
    assert rig.web.job(job)["state"] == "running"
    assert all(e["type"] != "conversation_legacy_retired" for e in rig.web.events(sid))
    if race == "input":
        assert rig.web.q.session_message(idempotency_key="later-work").status == "queued"


def test_legacy_retirement_refuses_claimed_open_pull(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", active_tools=0, pending_messages=False)
    branch = f"arrdem/{job}-work"
    service.work.records.add_branch(job, branch, "trunk", "a" * 40, NOW)
    repo, repo_key = service.config.repo, service.config.repo_key

    def call(**kwargs):
        return asyncio.run(
            legacy_retirement(
                rig.web.path,
                rig.dispatch_path,
                job,
                caller=commands.CONTROL_MCP_OWNER,
                driver=rig.runners.driver,
                **kwargs,
            )
        )

    preview = call()
    assert preview["blockers"] == []
    opening, checked = Event(), Event()

    def open_pull(**fields):
        assert not rig.web.wq.pending_job_commands(job_id=job).fetchone()
        assert not rig.web.q.conversation_has_unfinished_pulls(job_id=job)
        opening.set()
        assert checked.wait(timeout=10)
        return pull(11, head_ref=fields["head"], head_repo=repo, base_repo=repo)

    def apply_during_open():
        try:
            assert opening.wait(timeout=10)
            with pytest.raises(ValueError, match="claimed supervisor command"):
                call(expected_head=sid, expected_event=preview["event"], evidence="Verified audit log #42.")
        finally:
            checked.set()

    monkeypatch.setattr(rig.forgejo, "open_pull", open_pull)
    commands.submit(
        rig.web,
        dispatch_path=rig.dispatch_path,
        command_id="race-open-pull",
        activation_id=sid,
        action="open_pull",
        payload={"head": branch, "base": "trunk", "title": "Audit one adapter", "body": "Audit follow-up."},
    )
    with ThreadPoolExecutor(max_workers=1) as threads:
        apply = threads.submit(apply_during_open)
        rig.tick(1, service)
        apply.result(timeout=15)
    assert rig.web.job(job)["state"] == "running"
    assert rig.web.q.pr_owner(repo=repo_key, pr_number=11).owner_job_id == job
    assert "claimed supervisor command" not in call()["blockers"]
    assert "unfinished owned pull request" in call()["blockers"]


@pytest.mark.parametrize("stalled", [False, True], ids=["idle", "summary-timeout"])
def test_legacy_retirement_orders_live_probe_against_new_input(tmp_path: Path, stalled: bool) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    rig.tick(0, rig.make(job))
    [sid] = rig.web.active_conversation_sessions(job)
    rig.web.append_runner_event(sid, {"activation_id": sid, "sequence": 1, "type": "agent_settled"})

    # Run connection setup before retirement takes the writer lock. Then probe on a
    # separate connection at the exact point of contention, without waiting for
    # another thread to open the database or signal the async driver.
    other = Store(rig.web.path, migrate=False)
    probed = False

    class Driver:
        async def summary(self):
            nonlocal probed
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                other.queue_director_message(job, sid, "racing-input", "New work.")
            probed = True
            if stalled:
                await asyncio.Future()  # the real probe deadline must cancel this
            return {
                "phase": "running",
                "agent_phase": "settled",
                "is_streaming": False,
                "last_sequence": 1,
                "active_tools": 0,
                "pending_messages": False,
            }

    def retire():
        return asyncio.run(
            legacy_retirement(
                rig.web.path,
                rig.dispatch_path,
                job,
                caller=commands.CONTROL_MCP_OWNER,
                expected_head=sid,
                expected_event=rig.web.fork_snapshot(job, None)["seq"],
                evidence="Independent verification: completed audit #42.",
                driver=lambda _: Driver(),
            )
        )

    with closing(other.db):
        other.db.execute("PRAGMA busy_timeout = 0")
        if stalled:
            with pytest.raises(ValueError, match="live runner could not confirm idleness"):
                retire()
            assert other.queue_director_message(job, sid, "racing-input", "New work.")["status"] == "queued"
        else:
            assert retire()["state"] == "done"
            with pytest.raises(ValueError, match="closed"):
                other.queue_director_message(job, sid, "racing-input", "New work.")
        assert probed


def test_implementer_can_finish_only_its_own_conversation(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    other = commands.create_agent(rig.web, task="Check another adapter.")["job_id"]
    owner = commands.create_agent(
        rig.web, task="Fix one adapter.", started_by=other, parent_job_id=other,
    )["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(owner)
    _saved_chat(tmp_path, sid)

    with pytest.raises(ValueError, match="director's apex"):
        rig.ask(sid, "close_conversation", job=other, force=True)
    with pytest.raises(ValueError, match="takes only .*summary"):
        rig.ask(sid, "finish", summary="Close the other one.", job=other)
    rig.web.post_agent_notification(sid, "notice", "An old status update", "No action needed.")
    rig.web.schedule_agent_wake(sid, "follow-up", 60, "Check again.", now=NOW)
    assert rig.web.q.unread_agent_notifications().fetchall()
    assert rig.web.q.has_pending_agent_wakes(job_id=owner)

    rig.ask(sid, "finish", summary="Adapter fixed.")
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    assert rig.web.job(owner)["state"] == "running"
    record_helper_exit(rig, sid)
    rig.tick(2, service, sweep=False)

    assert rig.web.job(owner)["state"] == "done"
    assert rig.web.job(other)["state"] == "running"
    assert not rig.web.q.unread_agent_notifications().fetchall()
    assert not rig.web.q.has_pending_agent_wakes(job_id=owner)
    [receipt] = [event for event in rig.web.events(sid) if event["type"] == "conversation_auto_closed"]
    assert receipt["reason"] == "implementer_finished"


def test_apex_implementer_cannot_finish_even_with_a_legacy_receipt(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, task="Coordinate an adapter fix.")["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(owner)
    _saved_chat(tmp_path, sid)
    assert commands.job_settings(rig.web, owner).apex
    assert 'action="finish"' not in rig.runners.prompts[sid]
    with pytest.raises(ValueError, match="finish is unavailable"):
        rig.ask(sid, "finish", summary="Adapter fixed.")
    assert rig.web.q.conversation_finish_request(session_id=sid, parked=False) is None

    # Simulate a receipt accepted by an older console before the upgrade.
    with rig.web.q.transaction() as tx:
        tx.insert_event(
            job_id=owner, session_id=sid, kind="conversation_finish_requested",
            body=json.dumps({"type": "conversation_finish_requested", "command_id": "old-finish", "summary": "Done."}),
        )
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "running"  # No early handback on the stale receipt.

    service.idle_hibernate_seconds = 0
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    record_helper_exit(rig, sid)
    rig.tick(3, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"
    assert rig.web.q.conversation_finish_request(session_id=sid, parked=True)
    assert not rig.web.close_conversation(
        owner, idle_sessions=(), auto_close_at=NOW, finished_head=sid, has_pending_mail=lambda _: False,
    )
    assert rig.web.job(owner)["state"] == "running"
    assert not any(e["type"] == "conversation_auto_closed" for e in rig.web.events(sid))
    assert rig.web.close_conversation(owner)  # Explicit director close is unaffected.


@pytest.mark.parametrize("forge_available", [True, False])
def test_finish_checks_for_directly_published_prs_after_parking(tmp_path: Path, monkeypatch, forge_available: bool) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, task="Fix one adapter.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(owner)
    _saved_chat(tmp_path, sid)
    repo = service.config.repo
    pr = pull(91, head_ref=f"arrdem/{owner}-work", head_repo=repo, base_repo=repo)
    rig.forgejo.pulls[pr.number] = pr
    rig.ask(sid, "finish", summary="Adapter fixed.")  # Same turn as the direct publication.
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    assert not rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number)
    record_helper_exit(rig, sid)

    def unavailable():
        raise ForgejoError("Forgejo unavailable")

    with monkeypatch.context() as patch:
        if not forge_available:
            patch.setattr(rig.forgejo, "open_pulls", unavailable)
        rig.tick(2, service, sweep=False)
    assert rig.web.job(owner)["state"] == "running"
    if not forge_available:
        assert not rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number)
        rig.tick(3, service, sweep=False)
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number).owner_job_id == owner
    assert rig.web.job(owner)["state"] == "running"


def test_finish_refreshes_owned_pr_state_without_a_review_watch(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    owner = commands.create_agent(rig.web, task="Fix one adapter.", started_by=commands.CONTROL_MCP_OWNER)["job_id"]
    service = rig.make(owner)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(owner)
    _saved_chat(tmp_path, sid)
    repo = service.config.repo
    pr = pull(91, head_ref=f"arrdem/{owner}-work", head_repo=repo, base_repo=repo)
    rig.forgejo.pulls[pr.number] = pr
    rig.tick(1, service)
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number).state == "open"

    rig.forgejo.pulls[pr.number] = replace(pr, state="closed")
    rig.ask(sid, "finish", summary="The PR was closed.")
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    record_helper_exit(rig, sid)

    def unavailable(number):
        assert number == pr.number
        raise ForgejoError("Forgejo cannot verify the PR yet")

    with monkeypatch.context() as patch:
        patch.setattr(rig.forgejo, "pull", unavailable)
        rig.tick(3, service, sweep=False)
    assert rig.web.job(owner)["state"] == "running"
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number).state == "open"
    rig.tick(4, service, sweep=False)
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=pr.number).state == "closed"
    assert rig.web.job(owner)["state"] == "done"


def test_bounded_implementer_can_publish_but_has_no_apex_authority(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise.", mode="summit")["job_id"]
    parent = rig.make(apex)
    rig.tick(0, parent)
    head = rig.runners.launched[-1]["activation_id"]
    rig.ask(head, "start_conversation", mode="implementer", task="Fix one adapter.", bounded=True)
    rig.tick(1, parent)
    [job] = [c["id"] for c in rig.web.conversations() if c["id"] != apex]
    assert json.loads(rig.web.q.conversation_launch(job_id=job).launch)["options"]["apex"] is False
    assert not commands.job_settings(rig.web, job).apex
    assert job not in rig.web.cross_job_authorities()

    service = rig.make(job)
    rig.tick(2, service)
    [sid] = rig.web.active_conversation_sessions(job)
    assert not rig.runners.launched[-1].get("unsandboxed")
    prompt = rig.runners.prompts[sid]
    assert "inspect your own conversation" in prompt
    assert "steer storms across Firestorm" not in prompt
    assert 'action="finish"' in prompt
    with pytest.raises(ValueError, match="director's apex session"):
        rig.ask(sid, "create_storm", name="unavailable", title="Unavailable", goal="Unavailable")
    with pytest.raises(ValueError, match="director's apex session"):
        rig.ask(sid, "start_conversation", mode="implementer", task="Unavailable")

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = tmp_path / "bridge"
    token_path = runtime.runner_root / sid / "activation.token"
    token_path.parent.mkdir(parents=True)
    token_path.write_text("test-helper-token")
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    client = TestClient(app_module.app, headers={"Authorization": "Bearer test-helper-token"})
    response = client.post("/api/agent/look", json={"activation_id": sid, "what": "self"})
    assert response.status_code == 200, response.text
    assert response.json()["result"]["job_id"] == job
    for what, args in (
        ("overview", {}), ("storm", {"job_id": "sv-netauth"}), ("sessions", {"job_id": apex}),
        ("consultations", {"parent_job_id": apex, "subtree": True}),
    ):
        response = client.post("/api/agent/look", json={"activation_id": sid, "what": what, "arguments": args})
        assert response.status_code == 403, response.text
    response = client.post("/api/agent/bundles", json={"activation_id": sid, "action": "revise_capacity"})
    assert response.status_code == 403
    assert "capacity revisions require an apex session" in response.json()["error"]

    branch = "arrdem/helper-adapter"
    component_branch = "arrdem/helper-component"
    rig.ask(sid, "create_branch", branch=branch)
    rig.ask(sid, "create_branch", branch=component_branch)
    rig.ask(sid, "set_title", title="Repair the adapter")
    rig.tick(3, service)
    assert rig.forgejo.branch_head(branch)
    assert rig.web.job(job)["title"] == "Repair the adapter"
    repo = service.config.repo
    pr = pull(17, head_ref=branch, head_repo=repo, base_repo=repo)
    rig.forgejo.pulls[17] = pr
    rig.forgejo.pulls[18] = replace(pr, number=18, head_ref="arrdem/another-owners-branch")
    rig.ask(sid, "register_pr", pr=17)
    rig.ask(sid, "edit_pull", pr=17, title="Fix adapter compatibility")
    rig.ask(sid, "edit_pull", pr=18, title="Must not edit another owner's PR")
    rig.tick(4, service)
    assert rig.web.q.pr_owner(repo=service.config.repo_key, pr_number=17).owner_job_id == job
    assert rig.forgejo.pulls[17].title == "Fix adapter compatibility"
    assert rig.forgejo.pulls[18].title == pr.title
    rig.forgejo.pulls[19] = replace(pr, number=19, head_ref=component_branch)
    other = replace(pr, number=20, head_ref=component_branch)
    rig.forgejo.pulls[20] = other
    repo_key = service.config.repo_key
    rig.web.register_pr_ownership(repo_key, other, "sv-netauth")
    assert rig.web.q.pr_owner(repo=repo_key, pr_number=18) is None
    assert rig.web.q.pr_owner(repo=repo_key, pr_number=19) is None
    rig.ask(sid, "close_pull", pr=19, reason="Obsolete PR on my assigned branch.")
    rig.ask(sid, "close_pull", pr=17, reason="Obsolete registered PR.")
    rig.ask(sid, "close_pull", pr=18, reason="Unowned trunk PR.")
    rig.ask(sid, "close_pull", pr=20, reason="Another job's trunk PR.")
    rig.tick(5, service, sweep=False)
    assert rig.forgejo.pulls[19].state == "closed"
    assert rig.forgejo.pulls[17].state == "closed"
    assert rig.web.q.pr_owner(repo=repo_key, pr_number=17).state == "closed"
    assert rig.forgejo.pulls[18].state == "open"
    assert rig.forgejo.pulls[20].state == "open"
    assert {number for number, _ in rig.forgejo.comments} == {17, 19}
    rig.ask(sid, "finish", summary="Obsolete PRs closed.")
    assert any(event["type"] == "conversation_finish_requested" for event in rig.web.events(sid))


def test_apex_directly_closes_same_login_pulls_but_not_other_authors_or_forks(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="summit", task="Retire obsolete PRs.")["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    head = rig.runners.launched[-1]["activation_id"]
    config = service.config
    legacy = pull(17, head_repo=config.repo, base_repo=config.repo)
    tracked = pull(18, head_repo=config.repo, base_repo=config.repo)
    human = pull(19, head_repo=config.repo, base_repo=config.repo, author="arrdem")
    fork = pull(20, head_repo="other/fork", base_repo=config.repo)
    rig.web.register_pr_ownership(config.repo_key, tracked, "sv-netauth")
    for pr in (legacy, tracked, human, fork):
        rig.forgejo.pulls[pr.number] = pr
        rig.forgejo.branches[pr.head_ref] = pr.head_sha
        rig.ask(head, "close_pull", pr=pr.number, reason="Superseded.")
    rig.tick(1, service, sweep=False)

    assert [number for number, _ in rig.forgejo.comments] == [17, 18]
    assert all(rig.forgejo.pulls[n].state == "closed" for n in (17, 18))
    assert rig.forgejo.pulls[19] == human
    assert rig.forgejo.pulls[20] == fork
    owner = rig.web.q.pr_owner(repo=config.repo_key, pr_number=tracked.number)
    assert (owner.owner_job_id, owner.state) == ("sv-netauth", "closed")
    assert all(rig.forgejo.branch_head(p.head_ref) == p.head_sha for p in (legacy, tracked))


@pytest.mark.parametrize("mode", ["implementer", "summit"])
def test_director_conversations_keep_apex(tmp_path: Path, mode: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, task="Oversee the project.", mode=mode)["job_id"]
    assert commands.job_settings(rig.web, job).apex
    assert job in rig.web.cross_job_authorities()
    service = rig.make(job)
    rig.tick(0, service)
    assert rig.runners.launched[-1]["unsandboxed"]
    if mode == "implementer":
        assert "steer storms across Firestorm" in rig.runners.prompts[rig.runners.launched[-1]["activation_id"]]


def test_summit_is_rejected_for_agent_delegation(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    with pytest.raises(ValueError, match="use investigate for read-only research"):
        rig.ask(head, "start_conversation", mode="summit", task="Review the project.", bounded=True)
    with pytest.raises(ValueError, match="use investigate for read-only research"):
        commands.create_agent(rig.web, task="Review the project.", mode="summit", parent_job_id="sv-netauth")
    assert not rig.web.conversations()


def test_bounded_start_requires_an_apex_delegator(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    with pytest.raises(ValueError, match="^bounded completion requires a conversation delegated by Apex$"):
        commands.create_agent(rig.web, task="Finish the adapter.", mode="implementer", started_by=None, bounded=True)


def test_apex_can_start_a_prime_storm_only_without_bounded(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise.", mode="summit")["job_id"]
    assert commands.job_settings(rig.web, apex).apex
    task = "Drive the adapter migration."
    with pytest.raises(ValueError) as error:
        commands.create_agent(rig.web, task=task, mode="prime", started_by=apex, parent_job_id=apex, bounded=True)
    assert str(error.value) == (
        "bounded=True is not supported for mode='prime'; use it only with bounded conversation modes "
        "(implementer, investigate). Omit bounded when starting this storm."
    )

    made = commands.create_agent(rig.web, task=task, mode="prime", started_by=apex, parent_job_id=apex)
    assert made["kind"] == "storm"
    assert made["job_id"].startswith("sv-")
    assert rig.web.job(made["job_id"])


@pytest.mark.parametrize(
    "provenance",
    [
        {"started_by": "sv-netauth"},
        {"parent_job_id": "sv-netauth"},
        {"bounded": True},
        {"started_by": commands.CONTROL_MCP_OWNER, "parent_job_id": "sv-netauth"},
        {"started_by": commands.CONTROL_MCP_OWNER, "bounded": True},
    ],
)
def test_reopening_a_legacy_delegated_conversation_does_not_restore_apex(tmp_path: Path, provenance: dict) -> None:
    rig = Rig(tmp_path)
    job = "conv-legacy-helper"
    goal = "Finish the adapter."
    options = commands._supervisor_options(
        job_id=job, title=goal, goal=goal, project=rig.web.project("contact-light/source"),
        minions=[], interactive=True, apex=True,
    )
    rig.web.register_conversation_config(job, goal, "implementer", options=options, defaults={}, **provenance)
    # Seed the old launch shape directly, bypassing the current registration boundary.
    launch = json.loads(rig.web.q.conversation_launch(job_id=job).launch)
    assert launch["options"]["apex"] is False
    launch["options"]["apex"] = True
    launch["apex"] = True
    with rig.web.q.transaction() as tx:
        tx.update_conversation_launch(id=job, launch=json.dumps(launch))
        tx.set_job_state(job_id=job, state="done")
    assert rig.web.reopen_conversation(job)["state"] == "running"
    assert not rig.web.conversation_configuration(job).get("apex", False)
    assert not commands.job_settings(rig.web, job).apex
    assert job not in rig.web.cross_job_authorities()
    if provenance == {"bounded": True}:
        with pytest.raises(ValueError, match="without a recorded delegator"):
            rig.web.promote_conversation(job)
    else:
        rig.web.promote_conversation(job)
        rig.web.demote_storm(job)
        assert rig.web.conversation_configuration(job)["options"]["apex"] is False
        assert not commands.job_settings(rig.web, job).apex


@pytest.mark.parametrize("outcome", ["success", "provider_error", "retries_exhausted", "overflow_exhausted"])
def test_apex_bounded_helper_finishes_after_parking_and_reports_to_parent(tmp_path: Path, outcome: str) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise.", mode="summit")["job_id"]
    parent = rig.make(apex)
    rig.tick(0, parent)
    [head] = rig.web.active_conversation_sessions(apex)
    with pytest.raises(ValueError, match="unavailable"):
        rig.ask(head, "finish", summary="This is an ad hoc chat.")

    rig.ask(head, "start_conversation", mode="investigate", task="Audit one adapter.", bounded=True)
    rig.tick(1, parent)
    [job] = [c["id"] for c in rig.web.conversations() if c["id"] != apex]
    service = rig.make(job)
    rig.tick(2, service)
    [sid] = rig.web.active_conversation_sessions(job)
    assert 'action="finish"' in rig.runners.prompts[sid]
    transcript = _saved_chat(tmp_path, sid)
    rig.settle(sid)
    rig.tick(3, service)
    assert not rig.runners.stopped  # An ordinary end of turn is not completion.

    rig.runners.summaries[sid].update(agent_phase="running", is_streaming=True)
    rig.web.append_runner_event(sid, {
        "type": "agent_start", "activation_id": sid, "sequence": rig.web.console_session(sid)["runner_cursor"] + 1,
        "recorded_at": (datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
    })
    rig.ask(sid, "finish", summary="Audit complete; no PR needed.")
    rig.tick(4, service)
    assert rig.web.job(job)["state"] == "running" and not rig.runners.stopped
    summary = rig.runners.summaries[sid]
    if outcome != "success":
        failed = {"type": "message_end", "message": {"role": "assistant", "stopReason": "error"}}
        events = [failed, {"type": "agent_end"}]
        if outcome == "retries_exhausted":
            for attempt in (1, 2):
                events.extend([
                    {"type": "auto_retry_start", "attempt": attempt}, {"type": "agent_start"},
                    failed, {"type": "agent_end"},
                ])
            events.append({"type": "auto_retry_end", "success": False})
        elif outcome == "overflow_exhausted":
            events.extend([
                {"type": "compaction_start", "reason": "overflow"},
                {"type": "compaction_end", "willRetry": True},
                {"type": "agent_start"}, failed, {"type": "agent_end"},
            ])
        first = rig.web.console_session(sid)["runner_cursor"] + 1
        error_sequence = first + max(i for i, event in enumerate(events) if event == failed)
        sequence = first + len(events)
        events.append({"type": "agent_settled", "model_error_sequence": error_sequence})
        summary.update(
            phase="running", agent_phase="settled", is_streaming=False, last_sequence=sequence,
            settled_sequence=sequence, settled_model_error_sequence=error_sequence,
        )
        rig.tick(4, service, sweep=False)
        assert rig.web.console_session(sid)["status"] == "running"  # Wait for the finish turn journal.
        for n, event in enumerate(events, start=first):
            rig.web.append_runner_event(sid, {
                **event, "activation_id": sid, "sequence": n, "recorded_at": datetime.now(UTC).isoformat(),
            })
        assert rig.web.session_activity(sid, "running")["phase"] == "failed"
    else:
        rig.settle(sid)
        summary.update(phase="running", settled_sequence=summary["last_sequence"])
    rig.tick(5, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"

    service = rig.make(job)  # Restart between the stop request and reading the exit receipt.
    rig.tick(6, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernated"
    assert rig.web.job(job)["state"] == "running"  # Do not close ahead of journal replay.
    record_helper_exit(rig, sid)
    rig.tick(7, service, sweep=False)
    rig.tick(8, service, sweep=False)
    assert rig.web.job(job)["state"] == "done"
    [receipt] = [e for e in rig.web.events(sid) if e["type"] == "conversation_auto_closed"]
    assert receipt["reason"] == "helper_finished" and receipt["summary"] == "Audit complete; no PR needed."
    assert transcript.is_file()
    assert not any(e.text.startswith(f"Helper {job} finished:") for e in parent.work.records.events(apex))
    rig.settle(head)
    rig.tick(9, parent)
    [notice] = rig.web.pending_session_messages(head)
    assert notice.idempotency_key.startswith("agent-wake:parent-notice:")
    assert f"({job}) is done. Audit complete; no PR needed." in notice.message

    rig.web.reopen_conversation(job, prompt="Audit one more thing.")
    rig.tick(10, service)
    assert rig.web.job(job)["state"] == "running"


def test_mcp_bounded_helper_reports_completion_to_running_storm(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    parent = rig.service.job_id
    assert not commands.job_settings(rig.web, parent).apex
    repo = commands.job_settings(rig.web, parent).repo_key
    runtime = SimpleNamespace(store=rig.web, driver_path=rig.dispatch_path)
    tools = build_control_server(runtime, repository=repo)._tool_manager
    child = asyncio.run(
        tools.call_tool(
            "conversation_start",
            {"mode": "investigate", "task": "Audit one adapter.", "bounded": True, "parent_job_id": parent},
        )
    )["job_id"]
    assert rig.web.job(child)["parent_job_id"] == parent
    service = rig.make(child)
    rig.tick(1, service)
    [sid] = rig.web.active_conversation_sessions(child)
    _saved_chat(tmp_path, sid)
    summary = "Audit complete; no PR needed."
    rig.ask(sid, "finish", summary=summary)
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(2, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    record_helper_exit(rig, sid)
    rig.tick(3, service, sweep=False)
    rig.tick(4, service, sweep=False)  # Observing the finished helper again must not report twice.
    assert rig.web.job(child)["state"] == "done"
    assert rig.web.job(parent)["state"] == "running"

    message = f"Helper {child} finished: {summary}"
    assert [e.text for e in rig.service.work.records.wake_events(parent) if e.text == message] == [message]
    [trigger] = [t for t in rig.web.watch_triggers(parent) if t["source"] == "helper-completion"]
    assert trigger["reason"] == f"helper {child} finished"
    assert not rig.web.q.pending_parent_notice(job_id=parent)
    rig.settle(head)
    rig.tick(5, sweep=False)
    assert rig.told(head).count(message) == 1


@pytest.mark.parametrize("delivery", ["due", "queued", "uncertain", "in_flight", "lost_reply"])
def test_bounded_helper_finishes_despite_stale_automated_wakes(tmp_path: Path, delivery: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Fix one adapter.", started_by=commands.CONTROL_MCP_OWNER, bounded=True
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, sid)
    repo = service.config.repo
    pr = pull(17, head_repo=repo, base_repo=repo)
    live = replace(pr, state="closed", merged=True)
    rig.forgejo.pulls[17] = live
    rig.web.register_pr_ownership(service.config.repo_key, pr, job)
    assert rig.web.observe_owned_pr(service.config.repo_key, live, watch_id="cl-review", now=NOW)
    if delivery != "due":
        assert rig.web.fire_due_agent_wakes(job, NOW) == (1, False)
        [notice] = rig.web.pending_session_messages(sid)
        if delivery in {"in_flight", "uncertain", "lost_reply"}:
            assert rig.web.claim_agent_wake_message(notice.idempotency_key, sid)
        if delivery in {"uncertain", "lost_reply"}:
            # Neither a busy refusal before admission nor a lost response proves delivery to the broker.
            assert rig.web.finish_session_message_delivery(notice.idempotency_key, "uncertain", session_id=sid)

    rig.ask(sid, "finish", summary="Adapter merged.")
    records = service.work.records
    records.event(job, "An old command completed.", NOW)
    if delivery == "due":
        assert rig.web.fire_due_agent_wakes(job, NOW) == (0, False)
    else:
        assert not rig.web.claim_agent_wake_message(notice.idempotency_key, sid)
    if delivery == "in_flight":
        # Already admitted notices can race finish and reach SQLite later with their causal starts.
        for key in (notice.idempotency_key, f"wake:{job}:1"):
            for event in (
                {"type": "firestorm_notice", "command_id": key, "role": "notice", "message": "Old update."},
                {"type": "agent_start", "causal_command_id": key},
                {"type": "agent_settled"},
            ):
                rig.web.append_runner_event(sid, {
                    **event, "activation_id": sid, "sequence": rig.web.console_session(sid)["runner_cursor"] + 1,
                    "recorded_at": datetime.now(UTC).isoformat(),
                })
        assert rig.web.finish_session_message_delivery(notice.idempotency_key, "accepted", session_id=sid)
    assert rig.web.q.conversation_finish_request(session_id=sid, parked=False)
    events = records.wake_events(job)
    assert events
    asyncio.run(service.work._tell_head(sid, events, NOW))
    assert "An old command completed" not in rig.told(sid)
    assert not rig.web.pending_session_messages(sid)

    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    records.event(job, "A delayed command receipt arrived during parking.", NOW)
    if delivery in {"uncertain", "lost_reply"}:
        journal = EventJournal(runner_journal_path(tmp_path / "activations" / sid), sid)
        if delivery == "lost_reply":
            journal.append({"type": "command_result", "command_id": notice.idempotency_key, "status": "accepted"})
        journal.append({"type": "runner_stopped", "stop_command_id": f"hibernate:{sid}"})
    record_helper_exit(rig, sid)
    rig.tick(2, service, sweep=False)
    assert rig.web.job(job)["state"] == "done"
    if delivery in {"uncertain", "lost_reply"}:
        expected = "accepted" if delivery == "lost_reply" else "rejected"
        assert rig.web.q.session_message(idempotency_key=notice.idempotency_key).status == expected
        assert not rig.web.finish_session_message_delivery(notice.idempotency_key, "accepted", session_id=sid)
        receipts = [e for e in rig.web.events(sid) if e["type"] == "pr_owner_wake"]
        assert len(receipts) == (1 if delivery == "lost_reply" else 0)


@pytest.mark.parametrize("directed_wake", [False, True])
def test_command_trigger_drains_without_restarting_a_finishing_helper(tmp_path: Path, directed_wake: bool) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Fix one adapter.", started_by=commands.CONTROL_MCP_OWNER, bounded=True
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, sid)
    rig.ask(sid, "set_title", title="Adapter is fixed")
    rig.ask(sid, "finish", summary="Adapter fixed.")
    if directed_wake:
        rig.web.submit_watch_trigger(job, source="console", reason="wake")
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)

    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    assert rig.web.job(job)["title"] == "Adapter is fixed"
    assert rig.web.conversation_wake_pending(job) == directed_wake
    record_helper_exit(rig, sid)
    rig.tick(2, service, sweep=False)
    assert rig.web.job(job)["state"] == ("running" if directed_wake else "done")
    if not directed_wake:
        assert not rig.web.active_conversation_sessions(job)


def test_bounded_helper_stays_resident_for_an_applied_consultation_reply(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER, bounded=True
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, sid)

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = None
    runtime.reply_locks = {}
    runtime.owner_question_ttl = 3600
    cid = asyncio.run(
        runtime.question(
            job,
            "Adapter validation",
            "Which fixture should I validate?",
            session_id=sid,
            details={
                "decision_needed": "Choose a fixture.",
                "understanding": "Both cover the adapter.",
                "unresolved_reason": "Only one is in scope.",
                "options": [
                    {"id": "current", "label": "Current fixture", "consequence": "Current coverage.", "recommended": True},
                    {"id": "legacy", "label": "Legacy fixture", "consequence": "Historical coverage."},
                ],
            },
        )
    )
    rig.ask(sid, "finish", summary="Audit complete.")
    rig.web.answer_consultation_durable(
        job_id=job, consultation_id=cid, expected_revision=1, key="apex-decision", option_id="current"
    )
    assert rig.web.consultation_detail(cid)["state"] == "applied"
    assert rig.web.q.reply(idempotency_key="apex-decision").status == "queued"

    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "running"
    assert not rig.runners.stopped

    class ReplyRunner:
        async def send_message(self, key, message, attachments):
            assert key == "apex-decision"
            assert "Owner answered your question: Current fixture." in message
            return {"status": "accepted"}

    asyncio.run(runtime._deliver_pending_replies(sid, ReplyRunner()))
    assert rig.web.q.reply(idempotency_key="apex-decision").status == "accepted"


def _validation_question(runtime, job, sid):
    return asyncio.run(
        runtime.question(
            job,
            "Validation scope",
            "Is the second validation still needed?",
            session_id=sid,
            details={
                "decision_needed": "Choose a validation scope.",
                "understanding": "The first validation passed.",
                "unresolved_reason": "The second might no longer be necessary.",
                "options": [
                    {"id": "both", "label": "Validate both", "consequence": "Check both patches.", "recommended": True},
                    {"id": "one", "label": "Validate one", "consequence": "Leave the second unchecked."},
                ],
            },
        )
    )


@pytest.mark.parametrize("bounded", [True, False], ids=["helper", "standalone"])
def test_explicit_finish_retires_a_delivered_discussion(tmp_path, monkeypatch, bounded):
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Validate both patches.", started_by=commands.CONTROL_MCP_OWNER, bounded=bounded,
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, sid)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()

    class Runner:
        async def send_message(self, key, message, attachments):
            return {"status": "accepted"}

    with closing(runtime.store.db):
        cid = _validation_question(runtime, job, sid)
        assert rig.web.unread_question_notification(cid, 1)
        assert rig.web.consultation_by_id(cid)["state"] == "awaiting_owner"
        assert rig.web.job(job)["state"] == "needs_owner"
        rig.web.answer_consultation_durable(
            job_id=job, consultation_id=cid, expected_revision=1, key="clarify", message="What was validated?"
        )
        asyncio.run(runtime._deliver_pending_replies(sid, Runner()))
        assert rig.web.consultation_by_id(cid)["state"] == "discussing"
        assert not rig.web.q.conversation_has_pending_reply(job_id=job)
        if not bounded:
            # An owned merge alone must not close the same discussion.
            repo = service.config.repo
            pr = pull(11, head_repo=repo, base_repo=repo, state="closed", merged=True)
            rig.web.register_pr_ownership(service.config.repo_key, pr, job)
            assert not rig.web.close_conversation(job, idle_sessions=(sid,), auto_close_at=NOW)
            assert rig.web.consultation_by_id(cid)["state"] == "discussing"
        rig.ask(sid, "finish", summary="Both local validations passed.")
        rig.settle(sid)
        rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
        rig.tick(1, service, sweep=False)
        assert rig.web.console_session(sid)["status"] == "hibernating"
        rig.tick(2, service, sweep=False)
        record_helper_exit(rig, sid)
        rig.tick(3, service, sweep=False)
        assert rig.web.console_session(sid)["status"] == "hibernated"
        assert rig.web.job(job)["state"] == "done"
        assert rig.web.consultation_by_id(cid)["state"] == "superseded"
        assert not rig.web.unread_question_notification(cid, 1)
        assert rig.web.q.reply(idempotency_key="clarify").status == "accepted"
        assert len(rig.runners.launched) == 1


@pytest.mark.parametrize(
    ("timing", "response"),
    [("before_stop", "text"), ("during_stop", "text"), ("parked", "option"), ("parked", "ignore")],
)
def test_consultation_reply_reaches_only_the_correct_conversation_head(tmp_path, monkeypatch, timing, response):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Validate both patches.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    [first] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, first)
    rig.settle(first)
    rig.runners.summaries[first].update(phase="running", settled_sequence=1)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    monkeypatch.setattr(runtime, "runner_client", lambda _: None)
    cid = _validation_question(runtime, job, first)

    # A transport failure after acceptance leaves an ambiguous receipt at the same runner.
    # Retrying its command ID must not become a second turn or be rerouted.
    deliveries, calls = {}, []

    class Runner:
        def __init__(self, sid):
            self.sid = sid

        async def send_message(self, key, message, attachments):
            calls.append((self.sid, key))
            assert not rig.web.begin_hibernation(job, self.sid)
            if response == "text":
                with pytest.raises(ValueError, match="in flight"):
                    rig.web.supersede_agent_question(cid, 1, "Obsolete")
            if key not in deliveries:
                deliveries[key] = (self.sid, message)
                raise ConnectionError("lost acceptance receipt")
            assert deliveries[key] == (self.sid, message)
            return {"status": "accepted"}

    def answer():
        if response == "ignore":
            return asyncio.run(runtime.ignore_question(cid, 1, "Continue independently."))
        return asyncio.run(
            runtime.reply(
                job,
                "Validate both patches.",
                "owner-answer",
                consultation_id=cid,
                expected_revision=1,
                option_id="both" if response == "option" else None,
            )
        )

    key = f"ignore:{cid}" if response == "ignore" else "owner-answer"
    with closing(runtime.store.db):
        if timing == "before_stop":
            assert answer()["status"] == "queued"
        rig.tick(1, service, sweep=False)
        if timing == "before_stop":
            assert rig.web.console_session(first)["status"] == "running"
            target = first
        else:
            assert rig.web.console_session(first)["status"] == "hibernating"
            assert rig.web.job(job)["state"] == "needs_owner"
            assert not rig.web.conversation_wake_pending(job)
            if timing == "during_stop":
                assert answer()["status"] == "queued"
                asyncio.run(runtime._deliver_pending_replies(first, Runner(first)))
                assert not calls
            # Restart while the stop or queued answer only exists on disk.
            service = rig.make(job)
            service.own_scheduler = False
            rig.tick(2, service, sweep=False)
            assert rig.web.console_session(first)["status"] == "hibernated"
            service = rig.make(job)
            if timing == "parked":
                rig.tick(3, service, sweep=False)
                assert len(rig.runners.launched) == 1
                assert rig.web.consultation_by_id(cid)["state"] == "awaiting_owner"
                with pytest.raises(ValueError, match="consultation reply route"):
                    rig.web.promote_conversation(job)
                answer()
            assert rig.web.conversation_wake_pending(job)
            with pytest.raises(ValueError, match="consultation reply route"):
                rig.web.promote_conversation(job)
            rig.tick(4, service, sweep=False)
            fresh = rig.runners.launched[-1]
            target = fresh["activation_id"]
            assert target != first and fresh["start_idle"] and fresh["worker_session_root"] == first
            assert not rig.web.conversation_wake_pending(job)
            assert rig.web.consultation_by_id(cid)["session_id"] == first  # Keep authorship.
            asyncio.run(runtime._deliver_pending_replies(first, Runner(first)))
            assert not calls

        asyncio.run(runtime._deliver_pending_replies(target, Runner(target)))
        assert rig.web.q.reply(idempotency_key=key).status == "uncertain"
        assert not rig.web.begin_hibernation(job, target)
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_replies(target, Runner(target)))
        assert calls == [(target, key), (target, key)] and list(deliveries) == [key]
        assert rig.web.q.reply(idempotency_key=key).status == "accepted"
        assert not rig.web.conversation_wake_pending(job)
        assert rig.web.job(job)["state"] == "running"
        if response != "ignore":
            assert answer()["duplicate"]


@pytest.mark.parametrize("handoff_status", ["queued", "sending", "uncertain"])
def test_consultation_reply_after_losing_replacement(tmp_path, monkeypatch, handoff_status):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Validate both patches.")["job_id"]
    service = rig.make(job)
    service.idle_hibernate_seconds = 0
    rig.tick(0, service)
    [first] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, first)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    key = "owner-answer"
    message = "Validate both patches."
    with closing(runtime.store.db):
        cid = _validation_question(runtime, job, first)
        rig.settle(first)
        rig.runners.summaries[first].update(phase="running", settled_sequence=1)
        rig.tick(1, service, sweep=False)
        rig.tick(2, service, sweep=False)
        assert rig.web.console_session(first)["status"] == "hibernated"
        rig.web.answer_consultation_durable(
            job_id=job, consultation_id=cid, expected_revision=1, key=key, message=message
        )
        rig.tick(3, service, sweep=False)
        [replacement] = rig.web.active_conversation_sessions(job)
        assert replacement != first
        reply = rig.web.q.reply(idempotency_key=key)
        assert (reply.delivery_session_id, reply.status) == (replacement, "queued")
        assert not rig.web.conversation_wake_pending(job)
        if handoff_status != "queued":
            assert rig.web.claim_consultation_reply(replacement, key)
            if handoff_status == "uncertain":
                with rig.web.db:
                    rig.web.q.set_reply_status(idempotency_key=key, status="uncertain")
        assert not rig.runners.messages

        # Lose the first replacement after its startup handshake and the outbox handoff.
        # WatchService must observe the loss and archive the session, not gracefully park it.
        del rig.runners.summaries[replacement]
        service.own_scheduler = False
        rig.tick(120, service, sweep=False)
        assert rig.web.console_session(replacement)["status"] == "archived"
        assert rig.web.conversation_wake_pending(job) == (handoff_status == "queued")
        runtime.store.settle_owner_waits()
        if handoff_status == "queued":
            assert rig.web.job(job)["state"] == "needs_owner"
            assert rig.web.conversation_wake_pending(job)
        else:
            assert rig.web.consultation_by_id(cid)["state"] == "superseded"
            assert rig.web.job(job)["state"] == "running"
        service = rig.make(job)  # Reconstruct admission using only the persisted wake state.
        rig.tick(121, service, sweep=handoff_status != "queued")
        [fresh] = rig.web.active_conversation_sessions(job)
        assert fresh not in {first, replacement}
        assert rig.runners.launched[-1]["worker_session_root"] == first
        assert not rig.web.conversation_wake_pending(job)
        for _ in range(2):
            asyncio.run(runtime._deliver_pending_replies(fresh, rig.runners.messenger(fresh)))
        reply = rig.web.q.reply(idempotency_key=key)
        if handoff_status == "queued":
            assert rig.runners.messages == {fresh: [(key, message)]}
            assert (reply.delivery_session_id, reply.status) == (fresh, "accepted")
        else:
            assert not rig.runners.messages
            assert (reply.delivery_session_id, reply.status) == (replacement, "cancelled")


def test_host_mailbox_incident_needs_no_parked_reply_route_for_promotion(tmp_path):
    rig = Rig(tmp_path)
    job = commands.create_agent(rig.web, mode="implementer", task="Validate both patches.")["job_id"]
    _, parked = _park_chat(rig, tmp_path, job)
    cid = rig.web.mailbox_consultation(
        {
            "id": "mail:undeliverable",
            "correlation_id": "mail:original",
            "from_actor": job,
            "to_actor": "missing-target",
            "dead_letter_reason": "target retired",
        }
    )
    assert rig.web.consultation_by_id(cid)["session_id"] == parked
    assert rig.web.promote_conversation(job)["job_id"] == job
    assert rig.web.consultation_by_id(cid)["state"] == "awaiting_owner"


def test_pending_reply_to_another_session_blocks_close_but_not_head_parking(tmp_path, monkeypatch):
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Validate both patches.", started_by=commands.CONTROL_MCP_OWNER, bounded=True
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    other = "other-session"
    rig.web.register_activation(
        activation_id=other, job_id=job, role="implementer", task_ref="span:41", tasking="Other"
    )
    _saved_chat(tmp_path, sid)
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    runtime = app_module.Runtime()
    with closing(runtime.store.db):
        cid = _validation_question(runtime, job, other)
        rig.web.answer_consultation_durable(
            job_id=job, consultation_id=cid, expected_revision=1, key="other-answer", option_id="both"
        )
        assert rig.web.claim_consultation_reply(other, "other-answer")
        rig.ask(sid, "finish", summary="Both passed.")
        rig.settle(sid)
        rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
        rig.tick(1, service, sweep=False)
        assert rig.web.console_session(sid)["status"] == "hibernating"
        rig.tick(2, service, sweep=False)
        record_helper_exit(rig, sid)
        rig.tick(3, service, sweep=False)
        assert rig.web.job(job)["state"] == "running"
        assert rig.web.q.conversation_has_pending_reply(job_id=job)
        assert rig.web.q.reply(idempotency_key="other-answer").delivery_session_id == other
        assert not rig.web.conversation_wake_pending(job)


@pytest.mark.parametrize("bounded,blocker", [
    *[(True, blocker) for blocker in ("input", "mail", "wake", "pr", "child", "later_turn")],
    *[(True, f"consultation:{state}") for state in (
        "awaiting_lead", "awaiting_orchestrator", "awaiting_owner", "response_queued", "delivering",
    )],
    *[(True, f"reply:{status}") for status in ("queued", "sending", "uncertain")],
    (False, "child"),
])
def test_conversation_finish_keeps_pending_work(tmp_path: Path, bounded: bool, blocker: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER, bounded=bounded
    )["job_id"]
    service = rig.make(job)
    rig.tick(0, service)
    [sid] = rig.web.active_conversation_sessions(job)
    _saved_chat(tmp_path, sid)
    if blocker == "wake":
        rig.web.schedule_agent_wake(sid, "follow-up", 60, "Check again.", now=NOW)
    rig.ask(sid, "finish", summary="Done with the adapter.")
    rig.settle(sid)
    rig.runners.summaries[sid].update(phase="running", settled_sequence=1)
    rig.tick(1, service, sweep=False)
    assert rig.web.console_session(sid)["status"] == "hibernating"
    # Work raced the parking request, while there was still no exit receipt in the console.
    if blocker == "input":
        rig.web.queue_director_message(job, sid, "more-work", "Keep going.")
    elif blocker == "mail":
        rig.dispatch.watches.mailbox.send("sv-netauth", job, {"message": "Keep going."}, system=True)
    elif blocker == "pr":
        repo = service.config.repo
        rig.web.register_pr_ownership(service.config.repo_key, pull(11, head_repo=repo, base_repo=repo), job)
    elif blocker.startswith(("consultation:", "reply:")):
        kind, status = blocker.split(":")
        with rig.web.db:
            rig.web.q.open_consultation(
                id="question",
                job_id=job,
                session_id=sid,
                state=status if kind == "consultation" else "discussing",
                revision=1,
                title="Still waiting",
                question="What next?",
                decision_needed="",
                understanding="",
                options="[]",
                evidence_refs="[]",
                unresolved_reason="",
                blocked_scope="",
                independent_work="[]",
                affected_assignments="[]",
            )
            if kind == "reply":
                rig.web.q.queue_reply_once(idempotency_key="late-reply", consultation_id="question", message="More?")
                if status != "queued":
                    rig.web.q.bind_reply_delivery(idempotency_key="late-reply", session_id=sid)
                    rig.web.q.set_reply_status(idempotency_key="late-reply", status=status)
    elif blocker == "child":
        commands.create_agent(rig.web, task="Keep working.", parent_job_id=job)
    elif blocker == "later_turn":
        # Replayed late, but recorded after the request. A new run supersedes it.
        rig.web.append_runner_event(sid, {
            "type": "agent_start", "activation_id": sid, "sequence": rig.web.console_session(sid)["runner_cursor"] + 1,
            "recorded_at": datetime.now(UTC).isoformat(),
        })
        assert rig.web.q.conversation_finish_request(session_id=sid, parked=False) is None
    record_helper_exit(rig, sid)
    rig.tick(2, service, sweep=False)
    assert rig.web.job(job)["state"] == "running"
    assert not any(e["type"] == "conversation_auto_closed" for e in rig.web.events(sid))
    if blocker == "input":
        assert rig.web.q.session_message(idempotency_key="more-work").status == "queued"


@pytest.mark.parametrize("blocker", ["new_input", "activation", "timer", "cancellation", "next_run"])
def test_an_in_run_retry_does_not_shield_finish_against_later_work(tmp_path: Path, blocker: str) -> None:
    rig = Rig(tmp_path)
    job = commands.create_agent(
        rig.web, task="Audit one adapter.", started_by=commands.CONTROL_MCP_OWNER, bounded=True,
    )["job_id"]
    rig.tick(0, rig.make(job))
    [sid] = rig.web.active_conversation_sessions(job)

    def record(kind, at=None, **body):
        rig.web.append_runner_event(sid, {
            "type": kind, "activation_id": sid, "sequence": rig.web.console_session(sid)["runner_cursor"] + 1,
            "recorded_at": (at or datetime.now(UTC)).isoformat(), **body,
        })

    record("agent_start", at=datetime.now(UTC) - timedelta(seconds=1))
    rig.ask(sid, "finish", summary="Done with the adapter.")
    record("agent_end")
    record("compaction_end", willRetry=True)
    record("agent_start")
    assert rig.web.q.conversation_finish_request(session_id=sid, parked=False)
    if blocker == "new_input":
        record("owner_message", role="user", message="Keep going.")
    elif blocker == "activation":
        record("activation_prompt", role="user", message="Keep going.")
    elif blocker == "timer":
        record("firestorm_notice", role="notice", command_id="agent-wake:scheduled-id", message="Check again.")
    elif blocker == "cancellation":
        record("agent_settled", aborted=True)
    else:
        record("agent_settled")
        assert rig.web.q.conversation_finish_request(session_id=sid, parked=False)
        record("agent_start")
    assert rig.web.q.conversation_finish_request(session_id=sid, parked=False) is None


def test_apex_close_requires_an_idle_child_unless_forced(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise the work.", mode="summit")["job_id"]
    service = rig.make(apex)
    rig.tick(0, service=service)
    [head] = rig.web.active_conversation_sessions(apex)
    other = commands.create_agent(rig.web, task="Independent work.")["job_id"]
    rig.ask(head, "start_conversation", mode="implementer", task="Do the work.")
    rig.tick(1, service=service)
    [child] = [c["id"] for c in rig.web.conversations() if c["id"] not in {apex, other}]
    rig.tick(2, service=rig.make(child))
    [sid] = rig.web.active_conversation_sessions(child)
    [apex_launch, child_launch] = rig.runners.launched
    assert apex_launch["unsandboxed"] is True
    assert child_launch["role"] == "implementer" and not child_launch.get("unsandboxed")

    rig.ask(head, "close_conversation", job=child)
    rig.ask(head, "close_conversation", job=apex, force=True)
    rig.ask(head, "close_conversation", job=other, force=True)
    rig.settle(head)
    rig.tick(3, service=service)
    assert all(rig.web.conversation(ident)["state"] == "running" for ident in (apex, other, child))
    assert "conversation is busy" in rig.told(head)
    assert "cannot close its own conversation" in rig.told(head)
    assert "can only close a conversation it started" in rig.told(head)

    rig.ask(head, "send_storm_message", job=child, message="This mail does not prevent a forced close.")
    rig.tick(4, service=service)
    [pending] = rig.dispatch.watches.mailbox.pending()
    assert pending["to_actor"] == child and pending["state"] == "queued"
    rig.ask(head, "close_conversation", job=child, session_id=sid, force=True)
    rig.tick(5, service=service)
    assert rig.web.conversation(child)["state"] == "done"


def test_apex_cannot_close_an_idle_child_until_accepted_mail_settles(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise the work.", mode="summit")["job_id"]
    service = rig.make(apex)
    rig.tick(0, service=service)
    [head] = rig.web.active_conversation_sessions(apex)
    rig.ask(head, "start_conversation", mode="implementer", task="Do the work.")
    rig.tick(1, service=service)
    [child] = [c["id"] for c in rig.web.conversations() if c["id"] != apex]
    rig.tick(2, service=rig.make(child))
    [sid] = rig.web.active_conversation_sessions(child)
    rig.settle(sid)
    rig.settle(head)

    rig.ask(head, "send_storm_message", job=child, message="One more thing.")
    rig.tick(3, service=service)
    mailbox = rig.dispatch.watches.mailbox
    [pending] = mailbox.pending()
    assert pending["to_actor"] == child and pending["state"] == "queued"
    rig.ask(head, "close_conversation", job=child)
    rig.tick(4, service=service)
    assert rig.web.conversation(child)["state"] == "running"
    assert "pending actor mailbox messages" in rig.told(head)

    class Runner:
        async def send_message(self, id, message, *, expires_at=None):
            assert id == pending["id"] and "One more thing." in message
            return {"status": "accepted"}

    host = MailboxHost(mailbox, rig.web, rig.runners.root, messenger=lambda sid: Runner())
    asyncio.run(host.run_once(now=(NOW + timedelta(seconds=5)).timestamp()))
    assert mailbox.get(pending["id"])["state"] == "delivered"
    rig.ask(head, "close_conversation", job=child)
    rig.tick(6, service=service)
    assert rig.web.conversation(child)["state"] == "running"

    sequence = rig.web.console_session(sid)["runner_cursor"]
    for offset, (kind, extra) in enumerate(
        [
            ("owner_message", {"command_id": pending["id"]}),
            ("command_result", {"command_id": pending["id"], "status": "accepted"}),
            ("agent_settled", {}),
        ],
        start=1,
    ):
        rig.web.append_runner_event(
            sid,
            {
                "activation_id": sid,
                "sequence": sequence + offset,
                "type": kind,
                "recorded_at": (NOW + timedelta(seconds=6)).isoformat(),
                **extra,
            },
        )
    asyncio.run(host.run_once(now=(NOW + timedelta(seconds=7)).timestamp()))
    assert mailbox.get(pending["id"])["state"] == "settled"
    rig.ask(head, "close_conversation", job=child)
    rig.tick(8, service=service)
    assert rig.web.conversation(child)["state"] == "done"


@pytest.mark.parametrize("timeout", [5, 0], ids=["fork-completes", "visible-busy"])
def test_apex_send_during_fork_publication(tmp_path: Path, monkeypatch, timeout: int) -> None:
    rig = Rig(tmp_path)
    apex = commands.create_agent(rig.web, task="Supervise the work.", mode="summit")["job_id"]
    service = rig.make(apex)
    rig.tick(0, service=service)
    [head] = rig.web.active_conversation_sessions(apex)
    rig.ask(head, "start_conversation", mode="implementer", task="Do the work.")
    rig.tick(1, service=service)
    [child] = [c["id"] for c in rig.web.conversations() if c["id"] != apex]
    rig.tick(2, service=rig.make(child))
    [sid] = rig.web.active_conversation_sessions(child)
    rig.settle(sid)
    rig.settle(head)
    options = rig.web.conversation_configuration(child)["options"]

    mailbox = rig.dispatch.watches.mailbox
    configure = mailbox.configure
    settle = commands.settle
    endpoints_ready, dispatch_held, send_at_begin, send_finished = Event(), Event(), Event(), Event()

    def publish_fork() -> None:
        fork_dispatch = DispatchStore(rig.dispatch_path, migrate=False)
        fork_console = Store(tmp_path / "web.sqlite3")
        with closing(fork_dispatch.db), closing(fork_console.db):
            assert endpoints_ready.wait(15)
            # The console fork worker publishes in this order on independent connections.
            with fork_dispatch.watches.q.transaction(mode="IMMEDIATE") as tx:
                tx.insert_dispatch_branch(
                    watch_id="fork-race",
                    branch="arrdem/fork-race",
                    base="trunk",
                    sha="a" * 40,
                    created_at=NOW.isoformat(),
                )
                dispatch_held.set()
                assert send_at_begin.wait(15)
                if not timeout:
                    assert send_finished.wait(15)
                transcript = tmp_path / "fork_race.jsonl"
                end_offset = transcript.write_bytes(b'{"type":"session","id":"race"}\n')
                fork_console.register_fork(
                    "fork-race",
                    "Concurrent fork",
                    options=options,
                    defaults=coordinator_actor_defaults(),
                    provenance={
                        "parent_job_id": child,
                        "forked_from_seq": 0,
                        "branch": "arrdem/fork-race",
                        "branch_source": "local",
                        "commit_sha": "a" * 40,
                    },
                    activation_id="fork-race-bootstrap",
                    transcript_path=transcript,
                    native_session_id="race",
                    end_offset=end_offset,
                )

    def trace(statement: str) -> None:
        if statement.startswith("BEGIN"):
            send_at_begin.set()

    def configure_then_stage_fork(actor, declaration):
        configure(actor, declaration)
        if actor == child:
            endpoints_ready.set()
            assert dispatch_held.wait(15)
            mailbox.db.set_trace_callback(trace)

    def settle_then_release_fork(store, command_id):
        settle(store, command_id)
        send_finished.set()

    rig.ask(head, "send_storm_message", job=child, message_id="fork-race-mail", message="Keep this mail.")
    # The zero-timeout case holds the writer through the send to exercise genuine SQLITE_BUSY.
    with closing(sqlite3.connect(rig.dispatch_path, isolation_level=None, timeout=timeout)) as sender_db:
        sender_db.row_factory = sqlite3.Row
        with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=1) as pool:
            patch.setattr(mailbox, "db", sender_db)
            patch.setattr(mailbox, "configure", configure_then_stage_fork)
            if not timeout:
                patch.setattr(commands, "settle", settle_then_release_fork)
            fork = pool.submit(publish_fork)
            try:
                rig.tick(3, service=service)
            finally:
                send_finished.set()
            fork.result(timeout=15)
    assert rig.web.fork_metadata("fork-race")["parent_job_id"] == child
    if not timeout:
        assert mailbox.get("fork-race-mail") is None
        assert "database busy; mailbox send not confirmed. Retry with message_id fork-race-mail" in rig.told(head)
        rig.ask(head, "send_storm_message", job=child, message_id="fork-race-mail", message="Keep this mail.")
        rig.tick(4, service=service)
    assert mailbox.get("fork-race-mail")["state"] == "queued"
    assert '"id": "fork-race-mail"' in rig.told(head)

    rig.ask(head, "close_conversation", job=child)
    rig.tick(5, service=service)
    assert rig.web.conversation(child)["state"] == "running"
    assert "pending actor mailbox messages" in rig.told(head)


def test_loose_apex_discovers_and_acts_on_storm_ids_across_projects(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    other = {
        "name": "infra/platform",
        "forge": "https://other.invalid",
        "clone": "ssh://other.invalid/infra/platform.git",
        "trusted_ref": "trunk",
    }
    target = "infra_rollout"
    rig.web.register_storm_config(
        target,
        "Infra rollout",
        "goal:infra/platform",
        options=commands._supervisor_options(
            job_id=target, title="Infra rollout", goal="Prepare the rollout.", project=other
        ),
        defaults=coordinator_actor_defaults(),
    )
    review = seed_review_job(rig.web)
    rig.web.register_activation(
        activation_id="reviewer", job_id=review, role="critic", task_ref="pr:17", tasking="Review PR 17"
    )
    apex = commands.create_agent(rig.web, task="Find all storms.", mode="summit")
    service = rig.make(apex["job_id"])
    rig.tick(0, service=service)
    [launch] = rig.runners.launched
    head = launch["activation_id"]

    runtime = app_module.Runtime.__new__(app_module.Runtime)
    runtime.store = rig.web
    runtime.driver_path = rig.dispatch_path
    runtime.runner_root = tmp_path / "bridge"
    token_path = runtime.runner_root / head / "activation.token"
    token_path.parent.mkdir(parents=True)
    token_path.write_text("test-apex-token")
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    client = TestClient(app_module.app, headers={"Authorization": "Bearer test-apex-token"})

    def look(what, **arguments):
        response = client.post("/api/agent/look", json={"activation_id": head, "what": what, "arguments": arguments})
        assert response.status_code == 200, response.text
        return response.json()["result"]

    def act(action, **arguments):
        response = client.post(
            "/api/agent/supervise",
            json={"activation_id": head, "idempotency_key": f"apex:{action}", "action": action, **arguments},
        )
        assert response.status_code == 200, response.text

    jobs = {row["id"]: row for row in look("overview")["jobs"]}
    assert set(jobs) == {"sv-netauth", target, review}
    assert {row["project"] for row in jobs.values()} == {"infra/platform", "contact-light/source"}
    assert (jobs[target]["project"], jobs[target]["project_forge"]) == (other["name"], other["forge"])
    assert look("storm", job_id=target)["goal"] == "Prepare the rollout."
    assert look("storm", job_id=review)["project"] == "contact-light/source"

    act("steer_goal", job=target, goal="Roll out after the canary.", reason="Canary first.")
    act("pause_storm", job=review, reason="Check the pending backlog.")
    act("send_storm_message", job=review, kind="request", message="Check the middleware change.")
    rig.tick(10, service=service)
    assert look("storm", job_id=target)["goal"] == "Roll out after the canary."
    assert look("storm", job_id=review)["state"] == "paused"
    [message] = rig.dispatch.watches.mailbox.messages()
    assert message["to_actor"] == review and message["state"] == "queued"
    assert message["kind"] == "request"
    assert json.loads(message["payload_json"])["message"].endswith("Check the middleware change.")
    assert not rig.web.pending_session_messages("reviewer")
    [pressure] = look("storm", job_id=review)["mailbox"]["actors"]
    assert pressure["actor"] == review and pressure["queue_depth"] == 1
    response = client.get(f"/api/jobs/{review}/mailbox")
    assert response.status_code == 200
    assert response.json()["actors"][0]["queue_depth"] == 1
    assert client.get("/api/jobs/missing/mailbox").status_code == 404
    mailbox = rig.dispatch.watches.mailbox
    assert json.loads(message["payload_json"])["session_id"] is None
    # Fill the recipient's default 16 slots, then park an unqualified actor send.
    for n in range(15):
        mailbox.send(apex["job_id"], review, {"message": "occupied"}, id=f"occupied-{n}", now=NOW.timestamp() + 11)
    rig.ask(head, "send_storm_message", job=review, message="Deliver after rotation.")
    rig.tick(20, service=service)
    [parked] = [row for row in mailbox.messages() if row["state"] == "backpressured"]
    assert json.loads(parked["payload_json"])["session_id"] is None
    rig.web.set_session_status("reviewer", "archived")
    rig.web.register_activation(
        activation_id="replacement-reviewer", job_id=review, role="critic", task_ref="pr:18", tasking="Review"
    )
    rig.web.q.set_job_state(job_id=review, state="running")
    rig.web.db.commit()
    for row in mailbox.messages():
        if row["state"] == "queued":
            mailbox.delivered(row["id"], "prior-occupant", now=NOW.timestamp() + 21)
            mailbox.acknowledge(row["id"], now=NOW.timestamp() + 21)
            mailbox.settle(row["id"], now=NOW.timestamp() + 22)

    class Runner:
        async def send_message(self, id, text, *, expires_at=None):
            return {"status": "accepted"}

    host = MailboxHost(mailbox, rig.web, rig.runners.root, messenger=lambda sid: Runner())
    asyncio.run(host.run_once(now=NOW.timestamp() + 25))
    assert mailbox.q.delivery(mailbox.db, id=parked["id"])["session_id"] == "replacement-reviewer"
