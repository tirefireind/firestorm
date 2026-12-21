"""Virtual-clock tests for timers, from a Stormfile through durable Starlark completion."""

from __future__ import annotations

import json
from contextlib import closing
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
from saved_fixture import build_saved_fixture

from firestorm.bundles.manifest import BundleError, build_stormfile, install
from firestorm.driver.scheduler import DispatchStore
from firestorm.watch.sources import EventRecord, EventSource
from firestorm.watch.timer import TimerSource
from firestorm.watch.timer_service import TimerService

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
SCOPE = "https://forge.test/example/timers:beat"
RULE = """
repo = storm.repo(name = "fixture", forge = "https://forge.test", repo = "example/timers", clone = "ssh://forge.test/timers")
heartbeat = storm.rule(
    name = "heartbeat", implementation = storm.function(":clock.star", "record_tick"), attrs = {"repo": attr.repo()},
)
target = heartbeat(name = "beat", repo = repo)
source_timer = source.timer("beat", duration.minutes(1), {"kind": "prompt", "value": "hello",
    "nested": {"kind": "starlark_struct", "fields": {"x": 1}}}, policy = "catch_up", max_catch_up = 3)
storm.apply([storm.flowset(name = "fixture-timers", flows = [target], triggers = [
    storm.trigger(target = target, source = source_timer),
])])
"""
FLOW = """
def record_tick(ctx):
    event = ctx.event
    ctx.actions.done({
        "kind": event["kind"], "key": event["key"], "source": event["source"],
        "value": event["payload"]["value"] + " from " + ctx.attr.repo["repo"],
        "nested": event["payload"]["nested"]["fields"]["x"],
    })
"""

GRAPH_REF = 'storm.graph_ref(":clock.star", "tick")'
GRAPH_RULE = RULE.replace('storm.function(":clock.star", "record_tick")', GRAPH_REF)
GRAPH = """
def record_tick(event, attrs):
    return {
        "kind": event["kind"], "key": event["key"], "source": event["source"],
        "value": event["payload"]["value"] + " from " + attrs["repo"]["repo"],
        "nested": event["payload"]["nested"]["fields"]["x"],
    }

tick = storm.rule(
    name = "tick",
    arguments = [storm.provider("dict"), storm.provider("dict")],
    graph = {"run": storm.node(record_tick, returns = storm.provider("dict"))},
)
"""


def install_fixture(tmp_path: Path, *, rule: str = GRAPH_RULE, implementation: str = GRAPH, saved: bool = False) -> str:
    stormfile = tmp_path / "Stormfile"
    stormfile.write_text(rule)
    (tmp_path / "clock.star").write_text(implementation)
    bundle = (build_saved_fixture if saved else build_stormfile)(stormfile)
    install(bundle, tmp_path / "instance", environ={})
    return bundle.manifest_id


def seconds(offset: float) -> datetime:
    return EPOCH + timedelta(seconds=offset)


def test_timer_poll_uses_exact_boundaries_and_never_rewinds() -> None:
    timer = TimerSource("beat", 10, ["payload"])
    poller: EventSource = timer
    cursor = timer.plan(None, seconds(5)).cursor
    assert cursor == "0"
    assert poller.poll(cursor, seconds(9.999999)) == []
    ny = timezone(timedelta(hours=-5))
    [tick] = poller.poll(cursor, seconds(10).astimezone(ny))
    assert (tick.source, tick.key, tick.observed_at, tick.payload) == ("beat", "10", seconds(10), ["payload"])
    assert timer.plan("10", seconds(5)).cursor == "10"
    assert poller.poll("10", seconds(10)) == []
    with pytest.raises(ValueError, match="timezone-aware"):
        poller.poll(cursor, seconds(20).replace(tzinfo=None))


@pytest.mark.parametrize(("policy", "expected"), [("skip", []), ("coalesce", ["80"]), ("catch_up", ["70", "80"])])
def test_timer_miss_policies_advance_over_the_entire_backlog(policy: str, expected: list[str]) -> None:
    timer = TimerSource("beat", 10, None, policy, max_catch_up=2)
    batch = timer.plan("0", seconds(85))
    assert batch.cursor == "80"
    assert [event.key for event in batch.records] == expected
    assert timer.poll(batch.cursor, seconds(89)) == []
    assert [event.key for event in timer.poll(batch.cursor, seconds(90))] == ["90"]


def test_large_gap_is_bounded_and_discarded_ticks_do_not_leak_into_later_polls() -> None:
    timer = TimerSource("beat", 1, None, "catch_up", max_catch_up=100)
    batch = timer.plan("0", seconds(10**9))
    assert len(batch.records) == 100
    assert batch.records[0].key == "999999901"
    assert batch.records[-1].key == "1000000000"
    assert timer.poll(batch.cursor, seconds(10**9)) == []


@pytest.mark.parametrize(
    ("old", "new", "diagnostic"),
    [
        ('"beat", duration', '"a/b", duration', "timer source name"),
        ("duration.minutes(1)", "duration.minutes(0)", "positive duration"),
        ('policy = "catch_up"', 'policy = "later"', "timer source policy"),
        ("max_catch_up = 3", "max_catch_up = 101", "max_catch_up"),
        ('"kind": "prompt"', '3: "prompt"', "payload must be JSON"),
    ],
)
def test_invalid_starlark_timer_declarations_fail_at_build_time(
    tmp_path: Path, old: str, new: str, diagnostic: str
) -> None:
    with pytest.raises(BundleError, match=diagnostic):
        install_fixture(tmp_path, rule=GRAPH_RULE.replace(old, new))


def test_timer_cannot_be_given_a_second_schedule(tmp_path: Path) -> None:
    rule = GRAPH_RULE.replace("source = source_timer)", "source = source_timer, on = storm.timer(duration.minutes(3)))")
    with pytest.raises(BundleError, match="supplies its own schedule"):
        install_fixture(tmp_path, rule=rule)


@pytest.mark.parametrize(("rule", "implementation"), [(GRAPH_RULE, GRAPH), (RULE, FLOW)], ids=["graph", "coroutine"])
def test_applied_timer_runs_pinned_starlark_and_deduplicates_across_restart(
    tmp_path: Path, rule: str, implementation: str
) -> None:
    manifest_id = install_fixture(tmp_path, rule=rule, implementation=implementation, saved=rule == RULE)
    # Poll only the installed bundle, not the working copy.
    (tmp_path / "clock.star").write_text('fail("untrusted checkout")\n')
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(20)) == []
        assert service.run_once(seconds(60)) == [{"timer": SCOPE, "source": "beat", "ticks": ["60"]}]
    with closing(DispatchStore(db, migrate=False).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(60)) == []
        assert service.run_once(seconds(30)) == []
        assert service.run_once(seconds(365)) == [{"timer": SCOPE, "source": "beat", "ticks": ["240", "300", "360"]}]
        assert service.run_once(seconds(366)) == []
        rows = list(service.q.timer_receipts(scope=SCOPE, source_name="beat", after_tick=None, limit=10))
        assert [row.tick for row in rows] == [60, 240, 300, 360]
        for row in rows:
            record = EventRecord(
                "beat", str(row.tick), datetime.fromisoformat(row.observed_at), json.loads(row.payload_json)
            )
            assert service.bindings[SCOPE].replay(record) == json.loads(row.result_json)
            assert row.manifest_id == manifest_id
            assert json.loads(row.payload_json)["kind"] == "prompt"
            assert json.loads(row.result_json) == {
                "kind": "timer",
                "key": str(row.tick),
                "source": "beat",
                "value": "hello from example/timers",
                "nested": 1,
            }
        assert [
            row.tick for row in service.q.timer_receipts(scope=SCOPE, source_name="beat", after_tick=240, limit=1)
        ] == [300]


def test_timer_follows_its_own_pointer_when_a_sibling_still_pins_the_old_bundle(tmp_path: Path) -> None:
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    # The sibling sorts first and keeps the original bundle installed after replacement.
    combined = RULE.replace("storm.apply([", 'storm.apply([storm.flowset(name = "a-sibling", flows = []), ')
    old = install_fixture(tmp_path, rule=combined, implementation=FLOW, saved=True)
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(0)) == []
        assert service.run_once(seconds(60))[0]["ticks"] == ["60"]

        # Move the timer from a coroutine to a graph without losing the old receipt or cursor.
        new = install_fixture(tmp_path, rule=GRAPH_RULE.replace('"hello"', '"replacement"'), implementation=GRAPH)
        service.refresh()
        assert service.run_once(seconds(120))[0]["ticks"] == ["120"]

        install_fixture(tmp_path, rule='storm.apply([storm.flowset(name = "fixture-timers", flows = [])])')
        service.refresh()
        assert service.run_once(seconds(180)) == []
        assert service.q.timer_checkpoint(scope=SCOPE, source_name="beat").through_tick == 120
        rows = list(service.q.timer_receipts(scope=SCOPE, source_name="beat", after_tick=None, limit=10))
        assert [(row.tick, row.manifest_id) for row in rows] == [(60, old), (120, new)]
        assert json.loads(rows[1].result_json)["value"] == "replacement from example/timers"


def test_skipped_backlog_is_checkpointed_even_without_a_receipt(tmp_path: Path) -> None:
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    install_fixture(tmp_path, rule=GRAPH_RULE.replace('policy = "catch_up"', 'policy = "skip"'), implementation=GRAPH)
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(0)) == []
        assert service.run_once(seconds(120)) == []
    with closing(DispatchStore(db, migrate=False).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(180))[0]["ticks"] == ["180"]


def test_timer_completions_and_cursor_are_atomic_and_capabilities_are_denied(tmp_path: Path) -> None:
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    flow = FLOW.replace(
        "    ctx.actions.done({",
        '    if event["key"] == "120":\n        ctx.item.post({})\n        return\n    ctx.actions.done({',
    )
    install_fixture(tmp_path, rule=RULE, implementation=flow, saved=True)
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(0)) == []
        [failed] = service.run_once(seconds(120))
        assert "without actor or publication effects" in failed["error"]
        assert list(service.q.timer_receipts(scope=SCOPE, source_name="beat", after_tick=None, limit=10)) == []
        assert service.q.timer_checkpoint(scope=SCOPE, source_name="beat").through_tick == 0
        install_fixture(tmp_path)
        service.refresh()
        assert service.run_once(seconds(120)) == [{"timer": SCOPE, "source": "beat", "ticks": ["60", "120"]}]


@pytest.mark.parametrize("effect", ["spawn_actor", "ingress_trigger_watch"])
def test_timer_graph_rejects_handoffs_even_from_an_unused_entry(tmp_path: Path, effect: str) -> None:
    graph = GRAPH.replace(
        '    graph = {"run": storm.node(record_tick, returns = storm.provider("dict"))},',
        f"""    entries = ["run", "other"],
    graph = {{
        "run": storm.node(record_tick, returns = storm.provider("dict")),
        "other": storm.node(record_tick, returns = storm.provider("dict"), handoffs = {{"request": "effect"}}),
        "effect": storm.effect("{effect}"),
    }},""",
    )
    with pytest.raises(BundleError, match=f"timer graph must be completion-only; declared effects: {effect}"):
        install_fixture(tmp_path, rule=GRAPH_RULE, implementation=graph)


def test_timer_graph_requires_event_and_attrs(tmp_path: Path) -> None:
    graph = GRAPH.replace('arguments = [storm.provider("dict"), storm.provider("dict")]', "arguments = []")
    with pytest.raises(BundleError, match="timer graph takes the timer event and bound attributes"):
        install_fixture(tmp_path, rule=GRAPH_RULE, implementation=graph)


def test_invalid_graph_completion_rolls_back_the_entire_batch(tmp_path: Path) -> None:
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    graph = GRAPH.replace("    return {", '    if event["key"] == "120":\n        return "not a dict"\n    return {')
    install_fixture(tmp_path, rule=GRAPH_RULE, implementation=graph)
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(0)) == []
        [failed] = service.run_once(seconds(120))
        assert "provider, got string" in failed["error"]
        assert list(service.q.timer_receipts(scope=SCOPE, source_name="beat", after_tick=None, limit=10)) == []
        assert service.q.timer_checkpoint(scope=SCOPE, source_name="beat").through_tick == 0
        install_fixture(tmp_path, rule=GRAPH_RULE, implementation=GRAPH)
        service.refresh()
        assert service.run_once(seconds(120)) == [{"timer": SCOPE, "source": "beat", "ticks": ["60", "120"]}]


def test_cadence_change_at_a_rolled_back_clock_does_not_reissue_old_ticks(tmp_path: Path) -> None:
    instance, db = tmp_path / "instance", tmp_path / "dispatch.sqlite3"
    install_fixture(tmp_path, rule=GRAPH_RULE, implementation=GRAPH)
    with closing(DispatchStore(db).db) as conn:
        service = TimerService(conn, instance)
        service.refresh()
        assert service.run_once(seconds(0)) == []
        assert service.run_once(seconds(120))[0]["ticks"] == ["60", "120"]
        install_fixture(
            tmp_path, rule=GRAPH_RULE.replace("duration.minutes(1)", "duration.minutes(0.5)"), implementation=GRAPH
        )
        service.refresh()
        assert service.run_once(seconds(15)) == []
        assert service.run_once(seconds(120)) == []
        assert service.run_once(seconds(150))[0]["ticks"] == ["150"]
        (instance / "bundles" / "active" / "fixture-timers.json").unlink()
        service.refresh()
        assert service.run_once(seconds(180)) == []
