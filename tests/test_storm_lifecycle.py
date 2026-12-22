"""A storm can be paused, played, stopped and archived, whatever kind of storm it is, and what it runs follows:
paused, it retains live sessions and their leases; stopped, every agent it runs is stopped and its pull
requests' holds released; archived, nothing runs, its checkouts go and its ledgers stay."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from test_supervise import NOW, WORKING, Rig, _opened

from firestorm import storms


def test_a_storm_pauses_plays_stops_and_archives_and_its_agents_follow(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    _opened(rig, head)
    rig.forgejo.add_label(1401, "wip")
    menders = lambda: [launch for launch in rig.runners.launched if launch["role"] == "mender"]  # noqa: E731
    # Paused: a new task waits, and nothing that runs is touched.
    storms.pause(rig.web, "sv-netauth")
    rig.ask(head, "spawn_task", title="Second", brief="b", base=WORKING)
    before = len(menders())
    rig.tick(100)
    rig.tick(110)
    assert len(menders()) == before and rig.web.job("sv-netauth")["state"] == "paused"
    assert rig.dispatch.watches.q.dispatch_task(watch_id="sv-netauth", task=1).state == "open"
    # Played: it starts again.
    storms.resume(rig.web, "sv-netauth")
    rig.tick(120)
    assert len(menders()) == before + 1
    # Stopped: every agent it runs is stopped, and no pull request of its stays held.
    storms.stop(rig.web, "sv-netauth")
    rig.tick(130)
    assert rig.service.work.running() == []
    assert "wip" not in rig.forgejo.pulls[1401].labels
    # Archived once nothing runs: its checkouts go, its ledgers stay.
    workspace, ledgers = tmp_path / "watch" / "sv-netauth", tmp_path / "ledgers" / "sv-netauth"
    checkouts = [workspace / "head", workspace / "storm" / "head"]
    for path in [*checkouts, ledgers]:
        path.mkdir(parents=True, exist_ok=True)
    # A session still running (its runner not yet gone) holds the storm out of the archive.
    sessions = [session["id"] for session in rig.web.console_sessions("sv-netauth")]
    for session in sessions:
        rig.web.set_session_status(session, "archived")
    rig.web.set_session_status(sessions[0], "running")
    with pytest.raises(ValueError, match="1 agents running"):
        storms.archive(rig.web, "sv-netauth", tmp_path)
    rig.web.set_session_status(sessions[0], "archived")
    assert storms.archive(rig.web, "sv-netauth", tmp_path) == "archived sv-netauth"
    assert not any(path.exists() for path in checkouts)
    assert ledgers.is_dir() and rig.web.job("sv-netauth")["state"] == "archived"
    with pytest.raises(ValueError, match="archived"):
        storms.resume(rig.web, "sv-netauth")


def test_pause_and_play_retain_a_running_workers_identity_and_lease(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.ask(head, "spawn_task", title="First task", brief="Continue changing the adapter.", base=WORKING)
    rig.tick(60)
    [worker] = [agent for agent in rig.runners.launched if agent["role"] == "mender"]
    activation = worker["activation_id"]
    held = rig.dispatch.watches.q.held_resources(activation_id=activation).fetchall()
    worker["cwd"].mkdir(parents=True, exist_ok=True)
    scratch = worker["cwd"] / "in-progress.txt"
    scratch.write_text("Continue from here.")

    storms.pause(rig.web, "sv-netauth")
    rig.tick(70)
    rig.tick(80)
    assert rig.runners.suspended == {head, activation} and not rig.runners.stopped
    assert rig.web.console_session(activation)["status"] == "running"
    assert {rig.service.admission_phase(case) for case in rig.service.admission_cases()} == {"paused"}
    assert rig.dispatch.watches.q.held_resources(activation_id=activation).fetchall() == held
    assert scratch.read_text() == "Continue from here."

    rig.service = rig.make("sv-netauth")
    storms.resume(rig.web, "sv-netauth")
    rig.tick(90)
    assert not rig.runners.suspended
    assert {agent["activation_id"] for agent in rig.runners.launched} == {head, activation}
    assert scratch.read_text() == "Continue from here."
    assert rig.dispatch.watches.q.held_resources(activation_id=activation).fetchall() == held


def test_a_question_never_wakes_a_paused_storm(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    rig.start()
    storms.pause(rig.web, "sv-netauth")
    rig.web.q.job_needs_owner(job_id="sv-netauth")
    assert rig.web.job("sv-netauth")["state"] == "paused"


def test_stopping_a_streaming_apex_head_ends_its_turn_and_allows_archive(tmp_path: Path) -> None:
    rig = Rig(tmp_path, apex=True)
    head = rig.start()
    rig.runners.refuse_until_settled = True
    assert rig.runners.summaries[head]["is_streaming"]

    storms.stop(rig.web, "sv-netauth")
    rig.tick(10)
    assert rig.runners.interrupted == [head]
    assert rig.runners.stopped == [head]
    assert rig.web.console_session(head)["status"] == "archived"
    assert storms.archive(rig.web, "sv-netauth", tmp_path) == "archived sv-netauth"


def _heads(rig: Rig) -> int:
    return sum(1 for launch in rig.runners.launched if launch["role"] == "supervisor")


def test_a_finished_storm_is_done_and_new_work_resurrects_it(tmp_path: Path) -> None:
    """A finished storm was dead for good: any finished head kept every later one from starting. Now it is
    done, runs nothing, and comes back when work arrives after it finished, or when it is played."""

    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "finish", summary="All done.")
    rig.tick(10)
    assert rig.web.job("sv-netauth")["state"] == "done"
    rig.tick(100)
    assert _heads(rig) == 1  # nothing new: it stays down
    plan = tmp_path / "ledgers" / "sv-netauth" / "plan.jsonl"
    plan.parent.mkdir(parents=True, exist_ok=True)
    plan.write_text(
        json.dumps(
            {
                "v": 1,
                "ts": (NOW.replace(microsecond=0) + __import__("datetime").timedelta(seconds=200))
                .isoformat()
                .replace("+00:00", "Z"),
                "by": "director",
                "event": "queued",
                "item": "more",
                "depends": [],
                "done": "More work.",
            }
        )
        + "\n"
    )
    rig.tick(300)
    assert _heads(rig) == 2 and rig.web.job("sv-netauth")["state"] == "running"


def test_a_done_storm_played_comes_back_and_one_finished_before_storms_could_be_done_settles(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "finish", summary="All done.")
    rig.tick(10)
    # Finished before a storm could be done: running in name only, and from before heads recorded the goal
    # they ran on (no digest is no restated goal). It settles as done, and does not restart.
    rig.web.db.execute("UPDATE job SET state='running', updated_at='2026-11-01 00:00:00' WHERE id='sv-netauth'")
    rig.web.db.commit()
    with rig.dispatch.watches.db:
        rig.dispatch.watches.db.execute("UPDATE dispatch_head SET goal_digest=NULL WHERE watch_id='sv-netauth'")
    rig.tick(100)
    assert _heads(rig) == 1 and rig.web.job("sv-netauth")["state"] == "done"
    # Played: it comes back.
    storms.resume(rig.web, "sv-netauth")
    rig.tick(200)
    assert _heads(rig) == 2
