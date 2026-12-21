"""One admission queue for every source: nearest to trunk first, within the instance's capacity."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from firestorm import app as app_module
from firestorm.driver.scheduler import DispatchStore
from firestorm.instance import CLASSES, InstancePolicy, load_policy, packaged_policy
from firestorm.watch.cases import read_queue, record_queue
from firestorm.watch.scheduler import Request, Scheduler
from firestorm.watch.spare_search import Case as SearchCase

NOW = datetime(2026, 11, 24, 12, tzinfo=UTC)

POLICY = """
capacity(slots = 3, compute = 4)
cost("critic", compute = 1)
cost("mender", compute = 2)
priority(["unblock", "review", "follow_up", "new"])
"""


class Job:
    """What the scheduler reads of one job's service: its role, slots, and what runs."""

    def __init__(self, job_id: str, role: str, slots: int = 3) -> None:
        self.job_id = job_id
        self.config = SimpleNamespace(role=role, enabled=True, slots=slots)
        self.bound = object()
        self.conversation = None
        self.cases: list[SimpleNamespace] = []
        self.work = SimpleNamespace(running=lambda: self.cases)

    def free_slots(self) -> list[int]:
        return sorted(set(range(self.config.slots)) - {case.slot for case in self.cases})

    def admission_cases(self) -> list[SimpleNamespace]:
        return self.cases

    def admission_phase(self, case: SimpleNamespace) -> str:
        return getattr(case, "phase", "starting")

    def resource_usage(self) -> dict:
        return {
            "slots": self.config.slots,
            "slots_used": self.config.slots - len(self.free_slots()),
            "allocation": None,
        }

    def request_class(self, case: SimpleNamespace) -> str:
        return case.request_class

    def role_of(self, case: SimpleNamespace) -> str:
        return getattr(case, "role", self.config.role)


class Queue:
    """A scheduler over some jobs, recording what each request was told and what started."""

    def __init__(self, policy: str = POLICY, **jobs: Job) -> None:
        self.policy = [1, policy]
        self.jobs = jobs
        self.started: list[str] = []
        self.notes: dict[str, list[str]] = {}
        self.recorded: list[tuple[dict, list]] = []
        self.scheduler = Scheduler(
            policy_source=lambda: tuple(self.policy),
            record=lambda state, waiting: self.recorded.append((state, waiting)),
        )

    def request(self, job_id: str, key: str, request_class: str, *, fail: bool = False) -> Request:
        job = self.jobs[job_id]

        async def start(slot: int, _now: datetime) -> dict:
            if fail:
                raise RuntimeError("forge is down")
            job.cases.append(SimpleNamespace(slot=slot, request_class=request_class))
            self.started.append(f"{job_id}/{key}")
            return {"activation_id": f"{job_id}-{key}", "reason": f"started in slot {slot}"}

        return Request(
            job_id=job_id,
            key=key,
            request_class=request_class,
            role=job.config.role,
            reason=f"{key} is ready",
            start=start,
            note=lambda said: self.notes.setdefault(f"{job_id}/{key}", []).append(said),
        )

    def grant(self, after: float = 0) -> list[dict]:
        return asyncio.run(self.scheduler.grant(self.jobs, NOW + timedelta(seconds=after)))


def test_unbound_watch_leases_reserve_compute_without_freezing_other_admissions() -> None:
    job = Job("ready", "critic")
    queue = Queue(ready=job)
    queue.scheduler.offer("ready", [queue.request("ready", str(i), "review") for i in range(3)], NOW)

    # A stalled cold watch owns one lease, but has not published its role yet.
    # Reserve two compute (the maximum configured cost), leaving room for two critics.
    granted = asyncio.run(queue.scheduler.grant(queue.jobs, NOW, recovering_slots=1))
    assert [row["key"] for row in granted] == ["0", "1"]
    assert ("ready", "2") in queue.scheduler.waiting


def test_tick_charges_recovery_and_pending_workers_but_bypasses_heads(monkeypatch):
    seen = []

    def admit(_policy, request, usage):
        seen.append((request, usage))
        return "hook held this request"

    monkeypatch.setattr(InstancePolicy, "admit", admit)
    queue = Queue(
        policy=POLICY.replace("compute = 4", "compute = 7") + '\ncost("historical", compute = 4)\n',
        chat=Job("chat", "supervisor", slots=0),
        running=Job("running", "historical"),
        ready=Job("ready", "critic"),
        pending=Job("pending", "mender"),
    )
    queue.jobs["chat"].conversation = True
    queue.jobs["running"].cases.extend(
        [
            SimpleNamespace(slot=-1, request_class="unblock", phase="responding"),
            SimpleNamespace(slot=0, request_class="new", phase="paused"),
            SimpleNamespace(slot=1, request_class="follow_up", phase="tool", role="retired_class"),
        ]
    )
    head = queue.request("chat", "head", "unblock")
    head.worker = False
    waiting = queue.request("ready", "later", "review")
    waiting.priority = -1
    queue.scheduler.offer("chat", [head], NOW)
    queue.scheduler.offer("ready", [waiting], NOW)
    pending = queue.request("pending", "in-flight", "new")
    outcomes = asyncio.run(
        queue.scheduler.grant(queue.jobs, NOW + timedelta(seconds=5), recovering_slots=1, starting=[pending])
    )
    assert [(row["job"], row["key"], row["reason"]) for row in outcomes] == [("chat", "head", "started in slot 0")]
    state, rows = queue.recorded[-1]
    assert rows[0]["held"] == "the instance has 0 of 7 compute free; this needs 1"
    assert (state["slots_used"], state["compute_used"], state["activity"]) == (
        3,
        7,
        {"active": 4, "idle": 0, "paused": 1, "unknown": 1},
    )
    assert not seen  # The compute ceiling runs before admit(); heads bypass both.

    queue.jobs["chat"].cases.clear()  # The detached head ends before the next tick.
    queue.policy = [2, queue.policy[1].replace("compute = 7", "compute = 8")]
    asyncio.run(queue.scheduler.grant(queue.jobs, NOW + timedelta(seconds=6), recovering_slots=1, starting=[pending]))
    assert seen == [
        (
            {
                "job": "ready",
                "key": "later",
                "class": "review",
                "role": "critic",
                "compute": 1,
                "priority": -1,
                "waited_seconds": 6,
            },
            {
                "slots": 3,
                "compute": 8,
                "slots_used": 3,
                "compute_used": 7,
                "running": {"unblock": 1, "review": 1, "follow_up": 2, "new": 2},
            },
        )
    ]
    assert queue.recorded[-1][1][0]["held"] == "hook held this request"


@pytest.mark.parametrize("yield_result", [False, None, True], ids=["refused", "pending", "confirmed"])
def test_search_charge_is_released_only_after_confirmed_yield(yield_result):
    queue = Queue(
        policy=POLICY
        + """
cost("search", compute = 3)
def admit(request, usage):
    if usage["running"].get("new", 0):
        return "waiting for the search to yield"
    return None
""",
        storm=Job("storm", "mender", slots=1),
    )
    storm = queue.jobs["storm"]
    search = SimpleNamespace(
        **vars(SearchCase("sr-1", NOW.isoformat(), 0)), role="search", request_class="new", phase="thinking"
    )
    storm.cases.append(search)
    yields = []

    async def yield_search(case, now):
        yields.append((case, now))
        if yield_result:
            storm.cases.remove(case)
        return yield_result

    storm.yield_search = yield_search
    queue.scheduler.offer("storm", [queue.request("storm", "pr:7", "review")], NOW)
    outcomes = queue.grant()
    assert yields == [(search, NOW)]
    if not yield_result:
        assert outcomes == []
        state, waiting = queue.recorded[-1]
        assert (state["slots_used"], state["compute_used"], state["activity"]["active"]) == (1, 3, 1)
        assert waiting[0]["held"] == "no free slot"
        if yield_result is False:
            return
        # The watch thread publishes a fresh snapshot only when the yield is confirmed.
        storm.cases.remove(search)
        outcomes = queue.grant(1)
    assert [(row["key"], row["reason"]) for row in outcomes] == [("pr:7", "started in slot 0")]
    state, waiting = queue.recorded[-1]
    assert (state["slots_used"], state["compute_used"], state["activity"]["active"], waiting) == (1, 2, 1, [])


def test_in_flight_panel_finishes_first_without_jumping_requested_reviews():
    queue = Queue(ready=Job("ready", "critic"))
    new = queue.request("ready", "new", "review")
    panel = queue.request("ready", "panel", "review")
    panel.continuing = True
    explicit = queue.request("ready", "explicit", "review")
    explicit.requested = True
    queue.scheduler.offer("ready", [new], NOW)
    queue.scheduler.offer("ready", [new, panel, explicit], NOW + timedelta(seconds=1))
    assert [row["key"] for row in queue.grant(after=2)] == ["explicit", "panel", "new"]


# --- the policy ---------------------------------------------------------------------------


def test_the_packaged_policy_loads_and_names_every_class():
    policy = load_policy(packaged_policy())
    assert (policy.slots, policy.compute, policy.costs, policy.order) == (None, 8, {"critic": 1, "mender": 2}, CLASSES)
    assert load_policy("capacity()").compute is None
    assert (policy.cost("mender"), policy.cost("critic"), policy.cost("anything else")) == (2, 1, 1)
    assert policy.admit({"class": "new"}, {"slots_used": 0}) is None


@pytest.mark.parametrize(
    "source,complaint",
    [
        ("cost('critic', compute = 1)", "declares capacity"),
        ("capacity(slots = 0, compute = 4)", "slots must be an integer from 1 to 256"),
        ("capacity(slots = 2, compute = 4)\ncapacity(slots = 3, compute = 4)", "capacity may only be declared once"),
        ("capacity(slots = 2, compute = 4)\npriority(['review', 'new'])", "priority orders exactly the classes"),
        (
            "capacity(slots = 2, compute = 4)\ncost('mender', compute = 2)\ncost('mender', compute = 3)",
            "the cost of mender is declared twice",
        ),
        ("capacity(slots = 2, compute = 4\n", "Parse error"),
    ],
)
def test_a_policy_that_cannot_run_is_refused_with_the_reason(source: str, complaint: str):
    with pytest.raises(ValueError, match=complaint):
        load_policy(source)


# --- admission ----------------------------------------------------------------------------


def test_nearest_to_trunk_starts_first_across_jobs_and_oldest_first_within_a_class():
    queue = Queue(
        policy=POLICY.replace('cost("critic", compute = 1)', 'cost("critic", compute = 2)'),
        review=Job("review", "critic"),
        mend=Job("mend", "mender"),
    )
    queue.scheduler.offer("mend", [queue.request("mend", "span:14", "new")], NOW)
    queue.scheduler.offer(
        "review",
        [queue.request("review", "pr:7", "review"), queue.request("review", "pr:8", "review")],
        NOW + timedelta(seconds=1),
    )
    queue.grant(2)
    assert queue.started == ["review/pr:7", "review/pr:8"]
    # A reviewer waiting on an answer is offered later and still goes next.
    queue.jobs["review"].cases.clear()
    queue.scheduler.offer(
        "mend",
        [queue.request("mend", "span:14", "new"), queue.request("mend", "span:41", "unblock")],
        NOW + timedelta(seconds=3),
    )
    queue.grant(4)
    assert queue.started[2:] == ["mend/span:41", "mend/span:14"]


def test_priority_precedes_age_within_the_same_admission_class():
    queue = Queue(
        policy=POLICY.replace("compute = 4", "compute = 3"), review=Job("review", "critic"), mend=Job("mend", "mender")
    )
    older = queue.request("mend", "span:14", "new")
    queue.scheduler.offer("mend", [older], NOW)
    urgent = queue.request("mend", "span:41", "new")
    urgent.priority = -10
    queue.scheduler.offer("mend", [older, urgent], NOW + timedelta(seconds=1))
    queue.scheduler.offer("review", [queue.request("review", "pr:7", "review")], NOW + timedelta(seconds=2))
    queue.grant(3)
    assert queue.started == ["review/pr:7", "mend/span:41"]


def test_the_instance_can_cap_worker_compute_but_each_job_has_its_own_slots():
    queue = Queue(review=Job("review", "critic", slots=3), mend=Job("mend", "mender", slots=3))
    queue.scheduler.offer("mend", [queue.request("mend", f"span:{n}", "new") for n in (1, 2, 3)], NOW)
    queue.grant()
    # Two menders hold all 4 compute: the third waits for compute, not a slot.
    assert queue.started == ["mend/span:1", "mend/span:2"]
    assert queue.notes["mend/span:3"] == [
        "span:3 is ready; waiting: the instance has 0 of 4 compute free; this needs 2"
    ]
    queue.scheduler.offer("review", [queue.request("review", "pr:7", "review")], NOW)
    queue.policy = [2, POLICY.replace("compute = 4", "compute = 5")]
    queue.grant(1)
    assert queue.started[-1] == "review/pr:7"
    # The legacy slots setting is not a global wall: the fourth worker starts.
    queue.policy = [3, POLICY.replace("capacity(slots = 3, compute = 4)", "capacity(slots = 3)")]
    queue.grant(2)
    assert queue.started[-1] == "mend/span:3"
    assert queue.recorded[-1][0]["slots_used"] == 4
    # A job's own slots bound it even with no instance compute ceiling.
    solo = Queue(policy="capacity()", review=Job("review", "critic", slots=1))
    solo.scheduler.offer(
        "review", [solo.request("review", "pr:7", "review"), solo.request("review", "pr:8", "review")], NOW
    )
    solo.grant()
    assert solo.started == ["review/pr:7"]
    assert solo.notes["review/pr:8"] == ["pr:8 is ready; waiting for a free slot"]


@pytest.mark.parametrize("phase", ["idle", "paused"])
def test_quiescent_workers_release_compute_without_releasing_their_checkout(phase):
    queue = Queue(
        policy="capacity(compute = 1)",
        mend=Job("mend", "mender", slots=1),
        review=Job("review", "critic", slots=1),
    )
    mend = queue.jobs["mend"]
    worker = SimpleNamespace(slot=0, request_class="new", phase="thinking")
    mend.cases.append(worker)
    queue.scheduler.offer("mend", [queue.request("mend", "span:14", "new")], NOW)
    queue.scheduler.offer("review", [queue.request("review", "pr:7", "review")], NOW)
    assert queue.grant() == []
    worker.phase = phase
    [started] = queue.grant(1)
    assert started["job"] == "review"
    state, waiting = queue.recorded[-1]
    assert (state["slots_used"], state["compute_used"]) == (1, 1)
    assert state["activity"][phase] == 1 and state["activity"]["active"] == 1
    assert state["resources"]["mend"]["slots_used"] == 1
    assert [row["held"] for row in waiting] == ["no free slot"]


def test_the_policy_can_hold_a_class_against_the_load():
    hold_new = (
        POLICY
        + """
def admit(request, usage):
    if request["class"] == "new" and usage["running"].get("unblock", 0) > 0:
        return "new work waits while a reviewer is being answered"
    return None
"""
    )
    queue = Queue(policy=hold_new, mend=Job("mend", "mender"))
    queue.scheduler.offer(
        "mend", [queue.request("mend", "span:41", "unblock"), queue.request("mend", "span:14", "new")], NOW
    )
    queue.grant()
    assert queue.started == ["mend/span:41"]
    assert queue.notes["mend/span:14"] == [
        "span:14 is ready; waiting: new work waits while a reviewer is being answered"
    ]
    # A hook that fails holds rather than admitting blind.
    broken = Queue(
        policy=POLICY + "\ndef admit(request, usage):\n    return usage['nope']\n", mend=Job("mend", "mender")
    )
    broken.scheduler.offer("mend", [broken.request("mend", "span:14", "new")], NOW)
    broken.grant()
    assert broken.started == [] and "the policy's admit() failed" in broken.notes["mend/span:14"][0]


def test_a_sweep_replaces_its_jobs_requests_and_keeps_how_long_each_has_waited():
    queue = Queue(
        policy=POLICY.replace("compute = 4", "compute = 2"), review=Job("review", "critic"), mend=Job("mend", "mender")
    )
    queue.jobs["review"].cases.append(SimpleNamespace(slot=0, request_class="review"))
    queue.scheduler.offer(
        "mend", [queue.request("mend", "span:14", "new"), queue.request("mend", "span:41", "new")], NOW
    )
    queue.scheduler.offer("mend", [queue.request("mend", "span:41", "new")], NOW + timedelta(minutes=15))
    assert [(key, request.first_offered) for key, request in queue.scheduler.waiting.items()] == [
        (("mend", "span:41"), NOW)
    ]
    # The same reason is told once, not on every tick.
    queue.grant()
    queue.grant(5)
    assert queue.notes["mend/span:41"] == [
        "span:41 is ready; waiting: the instance has 1 of 2 compute free; this needs 2"
    ]
    queue.scheduler.withdraw("mend")
    assert queue.scheduler.waiting == {}


def test_background_deferral_survives_a_fresh_offer_until_its_retry_time():
    queue = Queue(storm=Job("storm", "search"))
    attempts = []

    async def defer(_slot, now):
        attempts.append(now)
        return {"defer": True, "reason": "waiting for spare capacity"}

    def offer(after):
        queue.scheduler.offer(
            "storm",
            [
                Request(
                    "storm",
                    "spare-search",
                    "new",
                    "search",
                    "look for work",
                    defer,
                    background=True,
                    defer_for=timedelta(seconds=5),
                )
            ],
            NOW + timedelta(seconds=after),
        )

    offer(0)
    assert queue.grant() == []
    offer(1)
    assert queue.grant(1) == []
    assert attempts == [NOW]
    assert queue.grant(5) == []
    assert attempts == [NOW, NOW + timedelta(seconds=5)]


def test_a_start_that_fails_leaves_the_rest_of_the_queue_to_run():
    queue = Queue(review=Job("review", "critic"))
    queue.scheduler.offer(
        "review", [queue.request("review", "pr:7", "review", fail=True), queue.request("review", "pr:8", "review")], NOW
    )
    [failed, started] = queue.grant()
    assert (failed["key"], failed["activation_id"], failed["reason"]) == (
        "pr:7",
        None,
        "could not start: forge is down",
    )
    assert started["activation_id"] == "review-pr:8"


def test_a_policy_revision_that_cannot_run_is_reported_and_the_last_good_one_keeps_running(tmp_path: Path):
    queue = Queue(policy=POLICY.replace("compute = 4", "compute = 3"), review=Job("review", "critic", slots=5))
    queue.grant()
    queue.policy = [2, "capacity(slots = 0, compute = 1)"]
    queue.scheduler.offer("review", [queue.request("review", f"pr:{n}", "review") for n in range(5)], NOW)
    queue.grant(1)
    assert len(queue.started) == 3  # still the revision-1 capacity
    state, waiting = queue.recorded[-1]
    assert (state["policy_revision"], state["slots_used"], state["slots"]) == (1, 3, 3)
    assert state["fault"].startswith("instance policy revision 2 cannot run: capacity slots")
    assert [row["key"] for row in waiting] == ["pr:3", "pr:4"]
    # The console reads what the dispatcher recorded.
    dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
    record_queue(dispatch.watches, state, waiting)
    shown = read_queue(tmp_path / "dispatch.sqlite3")
    assert (shown["slots_used"], shown["fault"], [row["item"] for row in shown["waiting"]]) == (
        3,
        state["fault"],
        ["pr:3", "pr:4"],
    )
    assert shown["waiting"][0]["request_class"] == "review"
    assert read_queue(tmp_path / "absent.sqlite3") is None


def test_the_console_keeps_the_policy_as_revisions_and_shows_the_queue(tmp_path: Path, monkeypatch) -> None:

    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path / "instance"))
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "web.sqlite3"))
    monkeypatch.setenv("FIRESTORM_SCHEMA_MANAGED", "0")
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)

    def save(source: str, expected: int) -> tuple[int, dict]:
        async def body() -> dict:
            return {"expected_revision": expected, "source": source, "note": "fewer agents"}

        response = asyncio.run(app_module.save_instance_bundle(SimpleNamespace(json=body)))
        return response.status_code, json.loads(response.body)

    try:
        # The packaged policy is revision 1 the first time anything asks.
        status = json.loads(asyncio.run(app_module.instance_json(SimpleNamespace())).body)
        assert (status["revision"], status["policy"]["slots"], status["queue"]) == (1, None, None)
        assert status["policy"]["scope"] == "active_workers"
        code, refused = save("capacity(slots = 0, compute = 1)", 1)
        assert code == 409 and "slots must be an integer from 1 to 256" in refused["error"]
        assert save(POLICY, 1) == (200, {"ok": True, "revision": 2})
        assert save(POLICY, 1)[1]["error"] == "instance policy changed; reload before saving"
        # The dispatcher's last picture of the queue, as the page shows it.
        dispatch = DispatchStore(runtime.driver_path)
        record_queue(
            dispatch.watches,
            {
                "policy_revision": 2,
                "fault": None,
                "slots": 3,
                "compute": 4,
                "slots_used": 3,
                "compute_used": 4,
                "activity": {"active": 5, "idle": 6, "paused": 1, "unknown": 0},
                "resources": {
                    "sv-demo": {
                        "slots": 2,
                        "slots_used": 1,
                        "allocation": {"tokens": 3, "limits": {"implementer": 2}, "used": {"implementer": 1}},
                    },
                },
                "at": NOW.isoformat(),
            },
            [
                {
                    "job": "cl-mend",
                    "key": "span:14",
                    "class": "new",
                    "role": "mender",
                    "compute": 2,
                    "reason": "ready for repair",
                    "held": "the instance has 0 of 4 compute free; this needs 2",
                    "waiting_since": NOW.isoformat(),
                }
            ],
        )
        dispatch.db.close()
        page = asyncio.run(app_module.instance_view(SimpleNamespace(query_params={}))).body.decode()
        assert "Instance policy · revision 2" in page and "3 active workers, 4 of 4 compute in use" in page
        assert 'id="instance-editor" class="tfi-box" data-revision="2"' in page
        policy_input = page.split('<textarea id="instance-source"')[1].split("</textarea>", 1)[0]
        assert "capacity(" in policy_input
        assert "5 active, 6 idle, 1 paused" in page
        assert '<a href="/jobs/sv-demo">sv-demo</a>' in page and "implementer 1 / 2" in page
        assert '<td>new</td><td><a href="/watches/cl-mend">cl-mend</a></td><td>span:14</td>' in page
        assert "Revision 2" in page and "fewer agents" in page
        status = json.loads(asyncio.run(app_module.instance_json(SimpleNamespace())).body)
        assert (status["policy"]["slots"], status["queue"]["waiting"][0]["item"]) == (3, "span:14")
        assert status["queue"]["activity"]["idle"] == 6
        assert status["queue"]["resources"]["sv-demo"]["allocation"]["used"] == {"implementer": 1}
    finally:
        runtime.store.db.close()
