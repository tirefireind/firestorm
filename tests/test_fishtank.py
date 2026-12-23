"""The public pages show how much and how long, and never what: everything under /public/ is served to strangers."""

from __future__ import annotations

import json
import os
import re
import shutil
import sqlite3
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from job_fixtures import mend_graph, review_graph, review_source, seed_storm, source_call
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm import fishtank
from firestorm.bundles.manifest import build_stormfile, install
from firestorm.watch.cases import MendCases, WatchStore

NOW = datetime.now(UTC)
REVIEW, AUTHOR = "source-review", "tidy-up"
STATIC = Path(app_module.__file__).parent / "static/world/fishtank"
#: Planted in every title, reason, label, branch, command, session id and repository name below.
CANARY = "hush"
MENDING = {
    "midden": "https://midden",
    "midden_credential": "env:MIDDEN",
    "forge": "https://forge",
    "repo": f"{CANARY}/source",
    "clone": f"ssh://forge/{CANARY}/source.git",
    "login": CANARY,
    "credential": "env:AUTHOR",
    "role": "mender",
    "repair": {"branch_prefix": f"{CANARY}/flake-"},
}


def stamp(**ago: float) -> str:
    return (NOW - timedelta(**ago)).isoformat()


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    instance = tmp_path / "instance"
    instance.mkdir()
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(instance))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    monkeypatch.setattr(app_module, "_floor", fishtank.Floor())
    app_module._public_boards.clear()
    app_module._public_floors.clear()
    store = runtime.store
    tracker = f"forgejo:{CANARY}/source"
    seed_storm(
        store, REVIEW, f"{CANARY} review", tracker, review_graph(review_source(repo=f"{CANARY}/source"), name=REVIEW)
    )
    source = source_call("flakes", "midden_flake_spans", "Flake spans", MENDING)
    seed_storm(store, AUTHOR, f"{CANARY} work", tracker, mend_graph(source, name=AUTHOR))
    for session, job, role, ref in (
        (f"{CANARY}-crt-1", REVIEW, "critic", "pr:7"),
        (f"{CANARY}-mnd-1", AUTHOR, "mender", "span:3"),
    ):
        store.register_activation(
            activation_id=session, job_id=job, role=role, task_ref=ref, tasking=f"{CANARY} please"
        )
    store.append_runner_event(
        f"{CANARY}-mnd-1",
        {
            "activation_id": f"{CANARY}-mnd-1",
            "sequence": 1,
            "type": "tool_execution_start",
            "recorded_at": stamp(seconds=9),
            "toolCallId": "t1",
            "toolName": "bash",
            "args": {"command": f"bazel test //{CANARY}/..."},
        },
    )
    with sqlite3.connect(runtime.driver_path) as db:
        watch = WatchStore(db)
        db.executemany(
            "INSERT INTO watch_head (watch_id, pr, head_sha, first_seen_at) VALUES (?, ?, ?, ?)",
            [(REVIEW, pr, f"e{pr}", stamp(hours=ago)) for pr, ago in ((5, 3), (6, 3), (7, 2), (8, 2))],
        )
        db.executemany(
            "INSERT INTO watch_case (activation_id, watch_id, pr, head_sha, base_ref, base_sha, attempt, slot, state,"
            " verdict, started_at, finished_at) VALUES (?, ?, ?, ?, 'trunk', 'b', 1, 0, ?, ?, ?, ?)",
            [
                (f"{CANARY}-crt-0", REVIEW, 5, "e5", "posted", "approve", stamp(minutes=150), stamp(minutes=140)),
                (f"{CANARY}-crt-1", REVIEW, 7, "e7", "running", None, stamp(minutes=4), None),
                (f"{CANARY}-crt-2", REVIEW, 6, "e6", "posted", "request_changes", stamp(minutes=95), stamp(minutes=80)),
            ],
        )
        db.executemany(
            "INSERT INTO mend_case (activation_id, watch_id, span, label, branch, trunk_sha, attempt, slot, state, pr,"
            " started_at, finished_at, kind) VALUES (?, ?, ?, ?, ?, 'tip', 1, 0, ?, ?, ?, ?, 'repair')",
            [
                (
                    f"{CANARY}-mnd-0",
                    AUTHOR,
                    2,
                    f"{CANARY} a",
                    f"{CANARY}/a",
                    "opened",
                    7,
                    stamp(hours=3),
                    stamp(hours=2),
                ),
                (f"{CANARY}-mnd-1", AUTHOR, 3, f"{CANARY} b", f"{CANARY}/b", "running", None, stamp(minutes=9), None),
            ],
        )
        # Six is listed, then not: it was closed without being merged.
        gone = {"pr": 6, "title": CANARY, "head_sha": "e6", "turn": "author", "reason": CANARY}
        watch.replace_observations(REVIEW, [gone], NOW - timedelta(minutes=75))
        watch.replace_observations(
            REVIEW,
            [
                {"pr": 7, "title": f"feat: {CANARY}", "head_sha": "e7", "turn": "reviewer", "reason": CANARY},
                {"pr": 8, "title": f"fix({CANARY}): {CANARY}", "head_sha": "e8", "turn": "director", "reason": CANARY},
            ],
            NOW - timedelta(minutes=30),
        )
        MendCases(watch).replace_observations(
            AUTHOR,
            [
                {"span": 2, "label": f"{CANARY} a", "open_sha": "s", "turn": "director", "reason": CANARY},
                {"span": 3, "label": f"{CANARY} b", "open_sha": "s", "turn": "a new turn", "reason": CANARY},
            ],
            NOW - timedelta(minutes=20),
        )
        merged = SimpleNamespace(
            number=5, head_sha="e5", base_ref="trunk", title=f"feat({CANARY}): {CANARY}",
            created_at=(NOW - timedelta(hours=3)).replace(tzinfo=None), closed_at=None,
        )  # fmt: skip
        watch.record_review_merge(REVIEW, merged, NOW - timedelta(hours=2))
    yield runtime, TestClient(app_module.app)
    store.db.close()


def test_the_floor_says_who_is_at_work_and_whose_turn_it_is(console) -> None:
    _, client = console
    floor = client.get("/public/fishtank.json").json()

    storms = {storm["id"]: storm for storm in floor["storms"]}
    assert {name: storm["kind"] for name, storm in storms.items()} == {REVIEW: "review", AUTHOR: "author"}
    assert storms[AUTHOR]["charts"] == {"tasks": fishtank.default_chart("tasks")}
    assert set(storms[REVIEW]["charts"]) == {"review", "landing"}
    assert [forge["storm"] for forge in floor["forges"]] == [REVIEW]
    assert {(pr["pr"], pr["turn"], pr["landed"] is None) for pr in floor["prs"]} == {
        (5, None, False),
        (6, None, True),
        (7, "reviewer", True),
        (8, "director", True),
    }
    assert {pr["pr"]: pr["left"] for pr in floor["prs"] if pr["left"]} == {
        6: int((NOW - timedelta(minutes=30)).timestamp())
    }
    runs = {(run["storm"], run["pr"], run.get("task")): run for run in floor["runs"]}
    assert runs[REVIEW, 5, None]["outcome"] == "approve"
    assert runs[AUTHOR, 7, 2]["outcome"] == "opened"
    working = runs[AUTHOR, None, 3]
    assert (working["label"], working["kind"], working["end"]) == ("mender", "work", None)
    assert working["doing"]["phase"] == "tool" and working["doing"]["tool"] == "test"
    assert {(task["task"], task["turn"]) for task in floor["tasks"]} == {(2, "director"), (3, "work")}


#: Every key a stranger may read, by where it is. A new one has to be put here on purpose.
SHAPES = {
    "": {"at", "since", "storms", "forges", "runs", "prs", "tasks", "overseers", "figures"},
    "storms": {"id", "kind", "paused", "forge", "slots", "charts", "queued", "figures", "head"},
    "storms.charts": {"tasks", "review", "landing"},
    "storms.queued": {"ready", "waiting", "blocked", "rows_open", "rows_total"},
    "storms.head": {"label", "doing"},
    "forges": {"id", "storm", "figures", "hours"},
    "runs": {"storm", "label", "start", "end", "kind", "pr", "task", "forge", "outcome", "doing"},
    "prs": {"forge", "pr", "opened", "landed", "left", "turn", "since"},
    "tasks": {"storm", "task", "pr", "turn", "since"},
    "overseers": {"label", "doing"},
    **{f"{at}figures": {"label", "value", "delta", "trend"} for at in ("", "storms.", "forges.")},
    **{f"storms.charts.{form}": {"entry", "nodes", "edges"} for form in ("tasks", "review", "landing")},
    **{f"storms.charts.{form}.nodes": {"id", "kind"} for form in ("tasks", "review", "landing")},
    **{f"{at}.doing": {"phase", "tool", "since"} for at in ("runs", "storms.head", "overseers")},
}


def keys(value, at: str = ""):
    if isinstance(value, dict):
        yield at, set(value)
        for key, held in value.items():
            yield from keys(held, f"{at}.{key}".lstrip("."))
    elif isinstance(value, list):
        for held in value:
            yield from keys(held, at)


def test_the_floor_carries_only_the_listed_fields(console) -> None:
    _, client = console
    for at, found in keys(client.get("/public/fishtank.json").json()):
        assert found <= SHAPES[at], at or "the feed itself"


@pytest.mark.parametrize("path", ["/public/scoreboard?window=24h", "/public/fishtank", "/public/fishtank.json"])
def test_nothing_private_reaches_a_public_page(console, path: str) -> None:
    runtime, client = console
    forge = [url for _id, _repo, url in app_module.review_watches(runtime.store, runtime.driver_path)]
    signed_in = client.get("/api/scoreboard?window=24h").text
    assert forge and CANARY in signed_in  # it is there to be leaked

    response = client.get(path)
    assert response.status_code == 200
    assert CANARY not in response.text.lower()
    assert not any(url in response.text for url in forge)
    assert "$" not in response.text and "Spend" not in response.text
    assert "Waiting on you" not in response.text


def test_the_public_scoreboard_keeps_its_numbers(console) -> None:
    _, client = console
    page = client.get("/public/scoreboard?window=24h").text
    for shown in ("Open pull requests", "Landed", "In review", "#5", "#7", "#8", "Director turn · 1", REVIEW):
        assert shown in page
    assert client.get("/public/scoreboard?window=bogus").status_code == 200


@pytest.mark.parametrize("path", ["/public/scoreboard", "/public/fishtank"])
def test_a_public_page_needs_nothing_from_outside_public(console, path: str) -> None:
    _, client = console
    response = client.get(path)
    links = [link for link in re.findall(r'(?:href|src)="([^"]+)"', response.text) if not link.startswith("?")]
    assert links and all(link.startswith("/public/") for link in links)
    for link in links:
        assert client.get(link).status_code == 200, link
    assert "script-src 'self'" in response.headers["Content-Security-Policy"]
    assert not re.search(r"<script(?![^>]*\bsrc=)", response.text)  # an inline script would be refused


def test_the_page_asks_only_for_what_is_under_public(console) -> None:
    """The page's own scripts, loaded and run from the served page. Every address they ask for is answered here."""
    _, client = console
    page = client.get("/public/fishtank").text
    scripts = re.findall(r'<script[^>]*\bsrc="([^"]+)"', page)
    harness = str(Path(__file__).with_name("test_fishtank_page.mjs"))
    asked = []
    with subprocess.Popen(
        [os.environ["FIRESTORM_TEST_NODE"], harness, *scripts], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as browser:
        assert browser.stdin and browser.stdout
        for line in browser.stdout:
            url = httpx.URL(json.loads(line))
            asked.append(str(url).removeprefix("http://console"))
            answer = client.get(url.raw_path.decode()) if url.host == "console" else None
            reply = {"status": answer.status_code, "body": answer.text} if answer else {"status": 404, "body": ""}
            browser.stdin.write(json.dumps(reply) + "\n")
            browser.stdin.flush()
    assert [path for path in asked if not path.startswith("/public/")] == []
    assert browser.returncode == 0
    assert {f"/public/app/fishtank/{path.name}" for path in STATIC.glob("*.js")} <= set(asked)
    assert asked.count("/public/fishtank.json") > 1


def test_one_reading_serves_everyone_who_asks_at_once(console, monkeypatch: pytest.MonkeyPatch) -> None:
    _, client = console
    readings = []
    read = app_module._floor.read
    monkeypatch.setattr(app_module._floor, "read", lambda *a, **kw: readings.append(1) or read(*a, **kw))
    answers = {client.get("/public/fishtank.json").text for _ in range(5)}
    assert (len(answers), len(readings)) == (1, 1)


@pytest.mark.parametrize(
    ("tool", "command", "kind"),
    [
        ("read", None, "read"),
        ("grep", None, "search"),
        ("write", None, "edit"),
        ("bash", "bazel test //projects/firestorm/...", "test"),
        ("bash", "bazelisk build //...", "build"),
        ("bash", "rg -n secret src", "search"),
        ("bash", "git diff HEAD~1", "read"),
        ("bash", "sed -i s/a/b/ x", "edit"),
        ("bash", "curl -H 'Authorization: hush'", "shell"),
        ("codemode", "await tools.read({path: 'x'})", "read"),
        ("firestorm_submit_review", None, "send"),
        ("a_tool_added_later", "hush", "shell"),
        (None, None, "shell"),
    ],
)
def test_a_tool_call_is_told_only_as_a_kind_of_work(tool, command, kind) -> None:
    assert fishtank.work_kind(tool, command) == kind


#: The stock review chart with a step of somebody's own in front.
GATED = """
load("@firestorm//defs:review_turn.star", "scope", stock = "review_turn")

def hush_gate(pr, policy, intake):
    return scope

turn = storm.rule(
    name = "turn", arguments = stock.arguments, decision = True,
    entry = "hush_gate", entries = ["hush_gate", "observe_review", "admit_offer"],
    graph = dict(stock.nodes, hush_gate = storm.node(hush_gate, storm.provider("dict"), next = ["scope"])),
)
"""


def test_a_storm_is_drawn_from_the_workflow_applied_to_it(console, tmp_path: Path) -> None:
    """A review storm's own chart is its review chart, and what an author storm links to is not its own."""
    runtime, client = console
    project = tmp_path / "stormfile"
    shutil.copytree(Path(__file__).parent / "fixtures/stormfile/contact_light", project, copy_function=shutil.copyfile)
    (project / "gated.star").write_text(GATED)
    declared = (project / "Stormfile").read_text()
    named = '    name = "cl-review",\n'
    assert named in declared
    ref = '    decisions = {"turn": storm.graph_ref(":gated.star", "turn")},\n'
    job = runtime.store.job(REVIEW)
    for theirs, ours in (
        (named, named + ref),
        ("cl-review", REVIEW),
        ('"https://git.tirefireind.us"', f'"{job["project_forge"]}"'),
        ('"contact-light/source"', f'"{job["project"]}"'),
    ):
        declared = declared.replace(theirs, ours)
    (project / "Stormfile").write_text(declared)
    secrets = {f"FIRESTORM_{name}_TOKEN": "x" for name in ("AUTHOR", "REVIEWER", "MIDDEN")}
    instance = runtime.driver_path.parent
    install(build_stormfile(project / "Stormfile"), instance, environ=secrets, read_1password=None)

    storms = {storm["id"]: storm["charts"] for storm in client.get("/public/fishtank.json").json()["storms"]}
    review = storms[REVIEW]["review"]
    assert (review["entry"], review["edges"][0]) == ("step-1", ["step-1", "scope"])
    assert {node["id"] for node in review["nodes"]} >= {"wait_hold", "wait_quiet", "posted", "review", "follow_up"}
    assert fishtank.declared_charts(instance, REVIEW, {}).keys() == {"review"}
    # This one links to the review storm above, whose chart must not be taken for its own.
    assert fishtank.declared_charts(instance, "cl-mend", {})["tasks"] == fishtank.default_chart("tasks")


def test_a_repository_keeps_its_number_when_its_storms_change_places(console) -> None:
    runtime, _ = console
    store = runtime.store
    other = review_source(repo=f"{CANARY}/other")
    seed_storm(store, "other-review", CANARY, f"forgejo:{CANARY}/other", review_graph(other, name="other-review"))
    floor = fishtank.Floor()

    def numbers() -> dict[str, int]:
        floor._kept.clear()
        read, _live = floor.read(store, runtime.driver_path, invocation=lambda _store, _job: {})
        assert [forge["id"] for forge in read["forges"]] == sorted(forge["id"] for forge in read["forges"])
        return {forge["storm"]: forge["id"] for forge in read["forges"]}

    def order() -> list[str]:
        return [job["id"] for job in store.jobs() if job["id"].endswith("-review")]

    before, first = numbers(), order()
    with store.db:
        store.db.execute("UPDATE job SET updated_at = '2999-01-01' WHERE id = ?", (first[-1],))
    assert order() != first
    assert numbers() == before and len(set(before.values())) == 2


def test_a_step_with_an_unknown_name_is_not_published() -> None:
    edges = [("scope", "open"), ("open", CANARY), (CANARY, "review"), ("review", "follow_up"), ("open", "fixer")]
    chart = fishtank._chart("tasks", "scope", edges)
    assert chart is not None
    assert CANARY not in json.dumps(chart) and "fixer" not in json.dumps(chart)
    assert {node["id"] for node in chart["nodes"]} == {"scope", "open", "step-3", "work", "review", "follow_up"}


def test_a_chart_the_floor_cannot_lay_out_is_refused() -> None:
    assert fishtank._chart("tasks", "scope", [("scope", "review")]) is None


def test_the_floor_plays_back_with_every_robot_at_its_package(console, tmp_path: Path) -> None:
    """The feed as served, laid out and run by the page's own modules."""
    _, client = console
    feed = tmp_path / "feed.json"
    feed.write_text(client.get("/public/fishtank.json").text)
    subprocess.run(
        [os.environ["FIRESTORM_TEST_NODE"], str(Path(__file__).with_suffix(".mjs")), str(STATIC), str(feed)], check=True
    )
