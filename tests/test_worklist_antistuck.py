"""High-signal tests for external WorklistAdapter, SliceLease, residual search, and anti-stuck gates."""

from __future__ import annotations

import json
import os
from datetime import timedelta
from pathlib import Path

from test_supervise import NOW, TRUNK, WORKING, Rig, _plan, pull

from firestorm.flows.ledgers import Ledger
from firestorm.lookout import read_cross_storm_claims
from firestorm.watch.ledger_tracking import definition_digest
from firestorm.watch.watchdog import Watchdog
from firestorm.watch.worklist import ChitWorklist, TattleWorklist


def _track_rows(rig: Rig, name: str, rows: list[str], *, ref: str = WORKING) -> None:
    work, store = rig.service.work, rig.service.store
    job = work.config.id
    defn = Ledger.from_json({"name": name, "path": f"tools/{name}.sinbin", "format": "text", "reader": "sinbin"})
    with store.db:
        store.q.track_ledger(
            watch_id=job, ref=ref, name=name, definition=json.dumps(defn.to_json()), reason="goal", at=NOW.isoformat()
        )
        store.q.insert_ledger_sample(
            watch_id=job,
            ref=ref,
            name=name,
            sha=TRUNK,
            definition_digest=definition_digest(defn),
            sampled_at=NOW.isoformat(),
            present=1,
            count=len(rows),
            digest=str(len(rows)),
            rows=json.dumps(rows),
        )
        store.q.mark_ledger_backfilled(watch_id=job, ref=ref, name=name)


def test_tattle_cache_invalidates_on_rows_json_and_chit_adapts(tmp_path: Path) -> None:
    plan, rows = tmp_path / "plan.jsonl", tmp_path / "plan.rows.json"
    plan.write_text('{"v":1,"event":"queued","item":"a","done":"d"}\n')
    rows.write_text('{"rows":[]}\n')
    calls = 0

    class FakeTracker:
        def state(self) -> dict:
            nonlocal calls
            calls += 1
            return {"cursor": calls, "items": [{"id": "a", "status": "ready", "rows": [f"led:r{calls}"], "score": 10}]}

    wl = TattleWorklist(plan, tracker_factory=lambda _p: FakeTracker())
    assert wl.items()[0].units == ("led:r1",) and calls == 1
    assert wl.items()[0].units == ("led:r1",) and calls == 1
    rows.write_text('{"rows":[{"label":"led:r2","status":"OPEN"}]}\n')
    st = rows.stat()
    os.utime(rows, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000))
    assert wl.items()[0].units == ("led:r2",) and calls == 2

    class FakeChit:
        def run(self, _root: Path, *args: str) -> str:
            if "--held" in args:
                return json.dumps([{"id": "T-2", "title": "Held", "hold": {"by": "dir", "reason": "wait"}}])
            if "--blocked" in args:
                return json.dumps([{"id": "T-3", "title": "Blocked", "charter": "c1"}])
            return json.dumps([{"id": "T-1", "title": "Ready", "unblocks": 3, "milestone": "m1"}])

        def head(self, _root: Path) -> str:
            return "abc123"

    chit = ChitWorklist(FakeChit(), tmp_path)
    adapted = {item.id: item for item in chit.items()}
    assert (adapted["T-1"].status, adapted["T-1"].score) == ("ready", 3.0)
    assert (adapted["T-2"].status, adapted["T-2"].awaits) == ("blocked", "owner")
    assert (adapted["T-3"].status, adapted["T-3"].awaits) == ("blocked", "charter")
    assert chit.revision() == "abc123"


def test_slice_lease_dedup_partial_review_search_and_authenticated_holds(tmp_path: Path) -> None:
    thirty = [f"godot-state:src/f{i:02d}.rs" for i in range(1, 31)]
    _plan(
        tmp_path,
        {"event": "queued", "item": "big-slice", "done": "Retire 30 rows.", "rows": thirty},
        {"event": "queued", "item": "prose-hold", "done": "Not really held."},
        {"event": "blocked", "item": "prose-hold", "awaits": "owner", "blocker": "Agent wrote awaits owner."},
    )
    rig = Rig(tmp_path)
    head = rig.start()
    work, job = rig.service.work, rig.service.work.config.id
    rig.forgejo.branches[WORKING] = TRUNK
    work.records.add_branch(job, WORKING, "trunk", TRUNK, NOW)
    _track_rows(rig, "godot-state", [f"src/f{i:02d}.rs" for i in range(1, 31)])

    rig.ask(head, "spawn_task", title="Slice 1", brief="Take f01", base=WORKING, item="big-slice", rows=[thirty[0]])
    rig.tick(10)
    assert "assigned to task 1" in "\n".join(work._plan_frontier())
    rig.ask(head, "spawn_task", title="Dup slice", brief="Dup f01", base=WORKING, item="big-slice", rows=[thirty[0]])
    rig.tick(20)
    assert any("refused: slice overlaps open task 1" in e.text for e in work.records.events(job))

    assert not work.is_authenticated_hold("prose-hold")
    raw = work._plan_items()
    raw[0]["status"], raw[0]["closes"] = "review", [thirty[0]]
    by_id = {
        ld.item.id: ld
        for ld in work.searches._leads(
            [pull(1742, base_ref=WORKING)], work.records.tasks(job), NOW + timedelta(hours=5)
        )
    }
    assert "big-slice" in by_id and len(by_id["big-slice"].uncovered) == 29 and "prose-hold" in by_id

    rig.web.db.execute("INSERT INTO job (id, title, tracker, state) VALUES ('sv-peer', 'Peer', 'goal:r', 'running')")
    with rig.dispatch.db:
        work.records.add_branch("sv-peer", WORKING, "trunk", TRUNK, NOW)
        work.records.add_task(
            "sv-peer", title="Peer slice", brief="x", base=WORKING, now=NOW, item="big-slice", rows=[thirty[0]]
        )
    claims = read_cross_storm_claims(rig.dispatch_path, rig.web)
    assert any(c["kind"] == "branch" and c["branch"] == WORKING for c in claims["collisions"])
    assert any(c["kind"] == "row" and c["row_label"] == thirty[0] for c in claims["collisions"])


def test_event_9923330_premature_victory_and_scoped_consultation_gate(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    work, job = rig.service.work, rig.service.work.config.id
    rig.forgejo.branches[WORKING] = TRUNK
    work.records.add_branch(job, WORKING, "trunk", TRUNK, NOW)
    for name, n in (("godot-state", 19), ("godot-dependencies", 27), ("godot-time", 49), ("godot-stepping", 114)):
        _track_rows(rig, name, [f"src/{name}_{i}.rs" for i in range(n)])
    assert work.unaccounted_rows_count() == 209

    with rig.web.db:
        rig.web.q.open_consultation(
            id="c-prose",
            job_id=job,
            session_id=head,
            title="PR packet text",
            question="Can I read packet.md?",
            state="awaiting_owner",
            revision=1,
            decision_needed="Read access",
            understanding="For PR prose",
            options="[]",
            unresolved_reason="File access",
            evidence_refs="[]",
            blocked_scope="pr-prose",
            independent_work="[]",
            affected_assignments="[]",
        )
    rig.settle(head)
    rig.tick(30)
    assert "Nothing of yours is in flight" in rig.told(head) and "godot-stepping: 114" in rig.told(head)

    rig.ask(head, "finish", summary="All component PRs landed.")
    rig.ask(head, "grade_turn", grade="verified_wait", summary="Waiting on PR prose question.")
    rig.tick(40)
    events = "\n".join(e.text for e in work.records.events(job))
    assert (
        "cannot finish with 209 open unexempted debt row(s)" in events
        and "WARNING: 209 unaccounted debt row(s) remain" in events
    )
    assert any(
        a["name"] == "premature_victory_stall" for a in Watchdog(work).gather(NOW + timedelta(seconds=50)).alarms
    )

    rig.ask(
        head,
        "exempt_ledger_rows",
        ref=WORKING,
        name="godot-state",
        rows=["godot-state"],
        consultation_id="c-prose",
        reason="graphics",
    )
    rig.tick(50)
    assert any("requires an owner-answered consultation" in e.text for e in work.records.events(job))
    rig.web.answer_consultation_durable(
        job_id=job, consultation_id="c-prose", expected_revision=1, key="apex-exemption",
        message="Exempt the rows.", answered_by="apex:conv-approver",
    )
    rig.ask(
        head, "exempt_ledger_rows", ref=WORKING, name="godot-state", rows=["godot-state"],
        consultation_id="c-prose", reason="Apex approved",
    )
    rig.tick(51)
    assert not rig.service.store.q.ledger_row_exemptions(watch_id=job).fetchall()
    with rig.web.db:
        rig.web.db.execute(
            "INSERT INTO consultation(id, job_id, session_id, title, question, state) "
            "VALUES ('c-exempt', ?, ?, 'Residual rows', 'May I exempt the remaining ledger rows?', 'awaiting_owner')",
            (job, head),
        )
    rig.web.answer_consultation_durable(
        job_id=job, consultation_id="c-exempt", expected_revision=1, key="director-exemption",
        message="Approved exemptions.",
    )
    with rig.web.db:
        rig.web.db.execute("UPDATE consultation SET state = 'applied' WHERE id IN ('c-prose', 'c-exempt')")
    for name in ("godot-state", "godot-dependencies", "godot-time", "godot-stepping"):
        rig.ask(
            head,
            "exempt_ledger_rows",
            ref=WORKING,
            name=name,
            rows=[name],
            consultation_id="c-exempt",
            reason="approved",
        )
    rig.ask(head, "finish", summary="All remaining rows owner-exempted.")
    rig.tick(60)
    assert rig.web.job(job)["state"] == "done"
