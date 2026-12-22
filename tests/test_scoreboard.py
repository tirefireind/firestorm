"""The scoreboard counts landed pull requests from what the review watch records."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import UTC, datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest
from job_fixtures import review_graph, review_source, seed_storm
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm import scoreboard
from firestorm.watch.cases import WatchStore

NOW = datetime.now(UTC)
WATCH = "source-review"
APPROVED = {
    1072: "fix(firestorm): Preserve pinned review heads",
    1129: "feat(firestorm): Show recent session activity",
    1125: "feat(firestorm): Add project status summaries",
    1079: "fix(firestorm): Keep stacked changes in scope",
}


def stamp(**ago: float) -> str:
    return (NOW - timedelta(**ago)).isoformat()


def landed(pr: int, *, title: str | None, landed_h: float, opened_h: float | None, rounds=1, changes=0, estimated=0):
    return SimpleNamespace(
        pr=pr,
        title=title,
        merged_at=stamp(hours=landed_h),
        observed_at=stamp(hours=landed_h),
        opened_at=stamp(hours=opened_h) if opened_h is not None and not estimated else None,
        first_seen_at=stamp(hours=opened_h) if opened_h is not None else None,
        reviews=[
            publication(
                pr, n, stamp(hours=(opened_h or landed_h) - 0.25), "request_changes" if n < changes else "approve"
            )
            for n in range(rounds)
        ],
    )


def opened(pr: int, turn: str, *, title: str, waited_h: float, rounds=1, verdict="approve", reason=""):
    return SimpleNamespace(
        pr=pr,
        title=title,
        turn=turn,
        reason=reason,
        since=stamp(hours=waited_h),
        first_seen_at=stamp(hours=waited_h + 1),
        reviews=[publication(pr, n, stamp(hours=waited_h + 0.5), verdict) for n in range(rounds)],
    )


def publication(pr, n, at, verdict):
    return SimpleNamespace(pr=pr, review_id=None, id=f"{pr}/{n}", verdict=verdict, published_at=at, first_seen_at=None)


def board(*, landed_rows=(), open_rows=(), start_days=30, window="7d", sessions=(), spend=()):
    return scoreboard.build(
        now=NOW,
        window=window,
        watches=[
            {
                "id": WATCH,
                "repo": "o/r",
                "repo_url": "https://forge/o/r",
                "start": stamp(days=start_days),
                "row": SimpleNamespace(last_error=None, last_sweep_at=stamp(minutes=2)),
                "landed": list(landed_rows),
                "open": list(open_rows),
                "reviews": [review for row in (*landed_rows, *open_rows) for review in row.reviews],
            }
        ],
        sessions=list(sessions),
        live_sessions=[SimpleNamespace(session_class="critic", running=3)],
        spend=list(spend),
    )


def tile(found: dict, label: str) -> scoreboard.Tile:
    return next(t for t in [*found["live"], *found["windowed"]] if t.label == label)


def test_landed_counts_the_window_and_compares_it_with_the_one_before() -> None:
    found = board(
        landed_rows=[
            landed(3, title="feat(firestorm): c", landed_h=2, opened_h=3),
            landed(2, title="fix(squint): b", landed_h=30, opened_h=32),
            landed(1, title="fix(firestorm): a", landed_h=24 * 9, opened_h=24 * 9 + 1),
        ]
    )

    assert tile(found, "Landed").value == "2"
    assert tile(found, "Landed").delta == "▲ 1 on the window before"
    assert tile(found, "Landed").trend == "better"
    assert len(tile(found, "Landed").spark) == 7
    assert [row["pr"] for row in found["landed"]] == [3, 2]


def test_a_slower_open_to_landed_is_worse_and_the_p90_is_a_note() -> None:
    found = board(
        landed_rows=[
            landed(3, title="feat(x): c", landed_h=2, opened_h=6),
            landed(1, title="feat(x): a", landed_h=24 * 8, opened_h=24 * 8 + 1),
        ]
    )

    lead = tile(found, "Open → landed, p50")
    assert lead.value == "4.0h"
    assert (lead.delta, lead.trend) == ("▲ 3.0h on the window before", "worse")
    assert lead.note == "p90 4.0h"


def test_a_pull_request_open_before_the_watch_started_has_no_opening_time() -> None:
    found = board(
        start_days=1,
        landed_rows=[landed(4, title="feat(x): d", landed_h=1, opened_h=24, estimated=1)],
    )

    assert tile(found, "Open → landed, p50").value == "—"
    assert found["landed"][0]["facts"] == ["x", "1 round"]


def test_no_comparison_when_the_watch_was_not_recording_the_window_before() -> None:
    found = board(start_days=3, landed_rows=[landed(3, title="feat(x): c", landed_h=2, opened_h=3)])

    assert tile(found, "Landed").delta == ""
    assert tile(found, "Landed").trend == ""


def test_open_pull_requests_group_by_turn_with_director_first() -> None:
    found = board(
        open_rows=[
            opened(7, "reviewer", title="feat(x): seven", waited_h=1),
            opened(8, "director", title="fix(y): eight", waited_h=2, reason="approved at head"),
            opened(9, "author", title="WIP: nine", waited_h=5, rounds=0, verdict=None),
            opened(10, "director", title="feat(x): ten", waited_h=6),
        ]
    )

    assert [(g["turn"], [r["pr"] for r in g["rows"]]) for g in found["open_groups"]] == [
        ("you", [10, 8]),
        ("author", [9]),
        ("review", [7]),
    ]
    assert found["open_groups"][0]["label"] == "Director turn"
    mine = found["open_groups"][0]["rows"][1]
    assert mine["headline"] == "Eight"
    assert mine["facts"][:3] == ["y", "round 1", "approved"]
    assert found["open_groups"][1]["rows"][0]["facts"][:1] == ["no recorded reviews"]


def test_projects_come_from_title_scopes() -> None:
    found = board(
        landed_rows=[
            landed(1, title="feat(firestorm): a", landed_h=1, opened_h=2, rounds=2),
            landed(2, title="fix(firestorm,squint): b", landed_h=3, opened_h=4),
            landed(3, title=None, landed_h=5, opened_h=6),
        ],
        open_rows=[opened(4, "author", title="feat(squint): c", waited_h=1)],
    )

    assert [(p["name"], p["landed"], p["open"]) for p in found["projects"]] == [("firestorm", 2, 0), ("squint", 0, 1)]
    assert found["untitled"] == 1


def test_sessions_and_spend_split_by_window_and_more_sessions_is_not_judged() -> None:
    hour = lambda h: (NOW - timedelta(hours=h)).strftime("%Y-%m-%dT%H")  # noqa: E731
    found = board(
        start_days=30,
        window="24h",
        sessions=[
            SimpleNamespace(hour=hour(2), session_class="critic", started=4),
            SimpleNamespace(hour=hour(3), session_class="implementer", started=1),
            SimpleNamespace(hour=hour(30), session_class="critic", started=2),
        ],
        spend=[SimpleNamespace(hour=hour(2), cost_usd=3.5, calls=10), SimpleNamespace(hour=hour(30), cost_usd=1.0)],
    )

    started = tile(found, "Sessions started")
    assert (started.value, started.trend, started.note) == ("5", "flat", "4 critic · 1 implementer")
    assert len(started.spark) == 24
    assert (tile(found, "Spend").value, tile(found, "Spend").trend) == ("$3.50", "worse")
    assert tile(found, "Sessions running").value == "3"


def test_a_watch_error_and_a_stale_sweep_raise_banners() -> None:
    found = scoreboard.build(
        now=NOW,
        window="7d",
        watches=[
            {
                "id": WATCH,
                "repo": "o/r",
                "repo_url": "https://forge/o/r",
                "start": None,
                "row": SimpleNamespace(last_error="forge 502", last_sweep_at=stamp(hours=2)),
                "landed": [],
                "open": [],
                "reviews": [],
            }
        ],
        sessions=[],
        live_sessions=[],
        spend=[],
    )

    assert [b["tone"] for b in found["banners"]] == ["bad", ""]
    assert "forge 502" in found["banners"][0]["text"]
    assert "last swept 2.0h ago" in found["banners"][1]["text"]


def test_headline_and_scope() -> None:
    assert scoreboard.headline("feat(firestorm)!: add a board") == "Add a board"
    assert scoreboard.scope("feat(firestorm)!: add a board") == "firestorm"
    assert scoreboard.scope("Bump deps") is None
    assert scoreboard.headline("Bump deps") == "Bump deps"


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    instance = tmp_path / "instance"
    instance.mkdir()
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(instance))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    seed_storm(
        runtime.store,
        WATCH,
        "Source review",
        "forgejo:acme/source",
        review_graph(review_source(repo="acme/source"), name=WATCH),
    )
    db = sqlite3.connect(runtime.driver_path)
    watch = WatchStore(db)
    seen = stamp(days=2)
    db.executemany(
        "INSERT INTO watch_head (watch_id, pr, head_sha, first_seen_at) VALUES (?, ?, ?, ?)",
        [
            (WATCH, 1, "a1", stamp(days=20)),
            (WATCH, 5, "e5", seen),
            (WATCH, 5, "e6", stamp(hours=31)),
            *((WATCH, pr, f"head-{pr}", stamp(hours=4)) for pr in APPROVED),
        ],
    )
    db.executemany(
        "INSERT INTO watch_case (activation_id, watch_id, pr, head_sha, base_ref, base_sha, attempt, slot, state,"
        " verdict, started_at, finished_at) VALUES (?, ?, ?, ?, 'trunk', 'b', 1, 0, 'posted', ?, ?, ?)",
        [
            ("c1", WATCH, 5, "e5", "request_changes", stamp(days=2), stamp(hours=47)),
            ("c2", WATCH, 5, "e6", "approve", stamp(hours=30), stamp(hours=29)),
        ],
    )
    watch.replace_observations(
        WATCH,
        [
            {"pr": pr, "title": title, "head_sha": f"head-{pr}", "turn": "director", "reason": "approved at head"}
            for pr, title in APPROVED.items()
        ],
        NOW - timedelta(hours=3),
    )
    forge_pr = SimpleNamespace(
        number=5,
        head_sha="e5",
        base_ref="trunk",
        title="feat(firestorm): count landings",
        created_at=(NOW - timedelta(days=2, hours=1)).replace(tzinfo=None),
        closed_at=None,
    )
    watch.record_review_merge(WATCH, forge_pr, NOW - timedelta(hours=28))
    db.close()
    yield runtime, TestClient(app_module.app)
    runtime.store.db.close()


def test_a_merge_records_what_the_forge_said_about_it(console) -> None:
    runtime, _ = console
    found = scoreboard.read_scoreboard(
        runtime.driver_path, runtime.store, now=NOW, reviews=[(WATCH, "o/r", "https://forge/o/r")]
    )

    [row] = found["landed"]
    assert (row["pr"], row["headline"]) == (5, "Count landings")
    # Opened 49h ago by the forge's clock (the watch first saw it at 48h) and merged when observed, 28h ago.
    assert row["facts"] == ["firestorm", "open 21.0h", "2 rounds"]
    assert tile(found, "Landed on the first review").value == "0%"


def test_no_observed_review_is_not_a_first_pass_landing() -> None:
    found = board(landed_rows=[landed(1, title="Unreviewed", landed_h=2, opened_h=3, rounds=0)])
    assert tile(found, "Landed").value == "1"
    assert tile(found, "Landed on the first review").value == "—"


def test_watches_share_landings_and_keep_the_reviewing_watchs_history(console) -> None:
    runtime, _ = console
    repo_url = "https://forge/o/r"
    with sqlite3.connect(runtime.driver_path) as db:
        watch = WatchStore(db)
        merged = SimpleNamespace(
            number=5,
            head_sha="e6",
            base_ref="trunk",
            title="feat(firestorm): count landings",
            created_at=None,
            closed_at=None,
        )
        watch.record_review_merge("other", merged, NOW - timedelta(hours=27), method="squash")
        merged.closed_at = NOW - timedelta(hours=28)
        watch.record_review_merge("other", merged, NOW - timedelta(hours=26))
        [updated] = watch.q.review_merges(watch_id="other", limit=5).fetchall()
        assert updated.method == "squash"
        assert scoreboard._time(updated.merged_at) == merged.closed_at

        # Neither the same PR number on another forge nor another repository is the same PR.
        watch.record_review_merge("mirror", merged, NOW - timedelta(hours=26))
        watch.record_review_merge("neighbor", merged, NOW - timedelta(hours=26))
    found = scoreboard.read_scoreboard(
        runtime.driver_path,
        runtime.store,
        now=NOW,
        reviews=[
            ("other", "o/r", repo_url),
            (WATCH, "o/r", repo_url),
            ("mirror", "o/r", "https://mirror/o/r"),
            ("neighbor", "o/other", "https://forge/o/other"),
        ],
    )
    assert tile(found, "Landed").value == "3"
    assert found["projects"][0]["landed"] == 3
    (row,) = [row for row in found["landed"] if row["url"] == f"{repo_url}/pulls/5"]
    assert row["facts"] == ["firestorm", "open 21.0h", "2 rounds"]
    assert tile(found, "To first review, p50").value == "2.0h"
    assert tile(found, "Landed on the first review").value == "0%"


def test_the_page_and_its_json(console) -> None:
    runtime, client = console
    assert runtime.store.console_pending_questions() == []
    assert 'class="pending-questions"' not in client.get("/").text

    data = client.get("/api/scoreboard?window=24h").json()
    assert data["window"] == "24h"
    live = {t["label"]: t for t in data["live"]}
    assert live["Waiting on you"]["value"] == "0"
    assert live["Longest wait on you"]["value"] == "—"
    assert live["Open pull requests"]["value"] == "4"
    assert data["pending_questions"] == []
    [director] = data["open_groups"]
    assert (director["turn"], director["label"]) == ("you", "Director turn")
    assert {row["pr"] for row in director["rows"]} == set(APPROVED)
    assert {row["reason"] for row in director["rows"]} == {"approved at head"}
    assert data["landed"] == []  # merged 28h ago: outside the last 24 hours

    page = client.get("/scoreboard?window=7d")
    assert page.status_code == 200
    assert 'class="tfi-tally"' in page.text
    assert '<a href="?window=7d" aria-current="page">7d</a>' in page.text
    assert "Director turn · 4" in page.text
    assert "Waiting on you · 4" not in page.text
    assert 'class="scoreboard-questions"' not in page.text
    assert "#5 Count landings" in page.text
    assert 'title="Director turn"' in page.text
    assert "approved at head" in page.text
    assert ">Open #1079 on the forge</a>" in page.text
    assert "Merge in Forgejo" not in page.text
    assert client.get("/scoreboard?window=bogus").status_code == 200


def test_model_traffic_counts_normalized_usage_by_provider_and_model(console) -> None:
    runtime, client = console
    store = runtime.store
    session = "model-traffic-runner"
    store.register_activation(
        activation_id=session, job_id=WATCH, role="critic", task_ref="pr:1079", tasking="Review the stack"
    )
    calls = [
        (
            "anthropic",
            "shared-model",
            {"input": 3_010, "cacheRead": 1_200_000, "cacheWrite": 8_000, "output": 12_345, "reasoning": 1_123},
        ),
        ("anthropic", "shared-model", {"input": 90, "cacheRead": 10, "output": 25}),
        ("openai", "shared-model", {"input": 500, "output": 2}),
        ("anthropic", "other-model", {"cacheRead": 100, "output": 5}),
        ("openai", "no-input", {"input": 0, "output": 4}),
        (None, None, {"output": 3}),  # Missing identity and input breakdown.
        ("openai", "no-usage", None),  # No usage row is persisted.
    ]
    for sequence, (provider, model, usage) in enumerate(calls, 1):
        message = {"role": "assistant", "provider": provider, "model": model}
        if usage is not None:
            message["usage"] = usage
        store.append_runner_event(
            session,
            {
                "activation_id": session,
                "sequence": sequence,
                "type": "message_end",
                "recorded_at": stamp(hours=1),
                "message": message,
            },
        )

    rows = client.get("/api/scoreboard?window=24h").json()["model_traffic"]
    assert [(row["provider"], row["model"]) for row in rows] == [
        ("anthropic", "shared-model"),
        ("openai", "shared-model"),
        ("anthropic", "other-model"),
        ("openai", "no-input"),
        (None, None),
    ]
    assert rows[0] == {
        "provider": "anthropic",
        "model": "shared-model",
        "tokens_up": 1_211_110,
        "tokens_down": 12_370,
        "cache_read_tokens": 1_200_010,
        "cache_write_tokens": 8_000,
        "reasoning_tokens": 1_123,
        "cache_hit_rate": pytest.approx(1_200_010 / 1_211_110),
    }
    assert [row["cache_hit_rate"] for row in rows[1:]] == [0.0, 1.0, None, None]
    page = client.get("/scoreboard?window=24h").text
    for label in ("Model token traffic", "1,211,110", "12,370", "1,200,010", "8,000", "1,123", "99.1%"):
        assert label in page
    assert "Unknown provider" in page and "Unknown model" in page
    assert "<dt>Cache hit rate</dt><dd>—</dd>" in page


def test_model_traffic_uses_the_selected_window(console, monkeypatch: pytest.MonkeyPatch) -> None:
    runtime, client = console
    now = NOW.replace(microsecond=0)
    monkeypatch.setattr(app_module, "read_scoreboard", partial(scoreboard.read_scoreboard, now=now))
    start = now - timedelta(days=1)
    store = runtime.store
    store.register_activation(
        activation_id="boundary", job_id=WATCH, role="critic", task_ref="pr:1079", tasking="Review the stack"
    )
    for sequence, recorded_at in enumerate(
        [
            (start - timedelta(milliseconds=1)).isoformat(),
            start.strftime("%Y-%m-%d %H:%M:%S"),  # Older rows use SQLite UTC text.
            start.astimezone(timezone(timedelta(hours=-5))).isoformat(),  # Same instant, different offset.
            (now - timedelta(days=8)).isoformat(),
            now.isoformat(),
            (now + timedelta(milliseconds=1)).isoformat(),
            (now - timedelta(days=31)).isoformat(),
        ],
        1,
    ):
        store.append_runner_event(
            "boundary",
            {
                "activation_id": "boundary",
                "sequence": sequence,
                "type": "message_end",
                "recorded_at": recorded_at,
                "message": {"role": "assistant", "provider": "openai", "model": "test", "usage": {"input": sequence}},
            },
        )

    for window, expected in [("24h", 2 + 3 + 5), ("7d", 1 + 2 + 3 + 5), ("30d", 1 + 2 + 3 + 4 + 5)]:
        [row] = client.get(f"/api/scoreboard?window={window}").json()["model_traffic"]
        assert row["tokens_up"] == expected


def test_model_traffic_without_usage(console) -> None:
    _, client = console
    assert client.get("/api/scoreboard?window=30d").json()["model_traffic"] == []
    assert "No model usage recorded in the last 30 days." in client.get("/scoreboard?window=30d").text


@pytest.fixture
def question_clock(monkeypatch: pytest.MonkeyPatch) -> datetime:
    # Use one instant for the seed and both views so elapsed suite time cannot round 42m to 43m.
    now = NOW.replace(microsecond=0)

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None) -> datetime:
            value = now.astimezone(tz)
            return value if tz is not None else value.replace(tzinfo=None)

    monkeypatch.setattr(app_module, "datetime", FixedDatetime)
    monkeypatch.setattr(app_module, "read_scoreboard", partial(scoreboard.read_scoreboard, now=now))
    return now


def add_read_question(runtime, now: datetime):
    store = runtime.store
    session = "source-review-runner"
    store.register_activation(
        activation_id=session, job_id=WATCH, role="critic", task_ref="pr:1079", tasking="Review the stack"
    )
    title = "Choose the follow-up for #1079"
    question = asyncio.run(
        runtime.question(
            WATCH,
            title,
            "Which follow-up should we take?",
            session_id=session,
            details={
                "decision_needed": "Choose the follow-up.",
                "understanding": "Both follow-ups are viable.",
                "unresolved_reason": "The choice depends on the release plan.",
                "options": [
                    {"id": "now", "label": "Fix now", "consequence": "Expand this change."},
                    {
                        "id": "later",
                        "label": "Fix later",
                        "consequence": "Open a follow-up change.",
                        "recommended": True,
                    },
                ],
            },
        )
    )
    [notice] = store.needs_attention()
    asked_at = (now - timedelta(minutes=42)).strftime("%Y-%m-%d %H:%M:%S")
    with store.db:
        store.db.execute("UPDATE notification SET created_at = ? WHERE consultation_id = ?", (asked_at, question))
    store.mark_notification_read(notice["id"])
    assert store.needs_attention() == []

    return question, title, asked_at, f"/jobs/{WATCH}?session={session}&question={question}"


@pytest.mark.parametrize("terminal_state", ["applied", "superseded"])
def test_scoreboard_and_landing_keep_a_read_question_until_it_is_closed(
    console, question_clock: datetime, terminal_state: str
) -> None:
    runtime, client = console
    question, title, asked_at, url = add_read_question(runtime, question_clock)
    data = client.get("/api/scoreboard").json()
    live = {t["label"]: t["value"] for t in data["live"]}
    assert live["Waiting on you"] == "1"  # The same PR is still on the director's turn.
    assert live["Longest wait on you"] == "42m"  # Not the older PR turn or time since reading.
    assert live["Open pull requests"] == "4"
    [pending] = data["pending_questions"]
    assert set(pending) == {"consultation_id", "title", "job_title", "url", "asked_at", "waited"}
    assert pending["consultation_id"] == question
    assert (pending["title"], pending["asked_at"], pending["waited"], pending["url"]) == (title, asked_at, "42m", url)
    for path in ("/", "/scoreboard"):
        page = client.get(path)
        assert page.status_code == 200
        assert title in page.text
        assert "asked 42m ago" in page.text
        assert f'href="{url.replace("&", "&amp;")}"' in page.text

    if terminal_state == "applied":
        response = client.post(
            f"/api/consultations/{question}/reply",
            json={"expected_revision": 1, "option_id": "later", "idempotency_key": "answer-follow-up"},
        )
        assert response.status_code == 200, response.text
    else:
        # Dispatch can supersede a question without an owner response.
        with runtime.store.db:
            runtime.store.q.move_consultation(id=question, state=terminal_state)
    assert runtime.store.consultation_by_id(question)["state"] == terminal_state
    assert runtime.store.console_pending_questions() == []
    data = client.get("/api/scoreboard").json()
    live = {t["label"]: t["value"] for t in data["live"]}
    assert (live["Waiting on you"], live["Longest wait on you"]) == ("0", "—")
    assert data["pending_questions"] == []
    assert title not in client.get("/").text
    scoreboard_page = client.get("/scoreboard").text
    assert title not in scoreboard_page
    assert "Director turn · 4" in scoreboard_page
