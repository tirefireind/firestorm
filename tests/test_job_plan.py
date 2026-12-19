"""A supervisor's job page draws its task graph from the job's tattle plan, in the ledger home,
and shows each item's holder beside the live session of the agent holding it."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from job_fixtures import add_job
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime

LINES = [
    {
        "v": 1,
        "ts": "2026-11-29T00:00:00Z",
        "by": "head:sv-x",
        "event": "queued",
        "item": "base",
        "lane": "core",
        "done": "the base works",
    },
    {
        "v": 1,
        "ts": "2026-11-29T00:00:01Z",
        "by": "head:sv-x",
        "event": "queued",
        "item": "feat",
        "lane": "core",
        "done": "the feature works",
        "depends": ["base"],
    },
    {"v": 1, "ts": "2026-11-29T00:00:02Z", "by": "sv-x:task-3", "event": "claimed", "item": "base"},
    {"v": 1, "ts": "2026-11-29T00:00:03Z", "by": "head:sv-x", "event": "queued", "item": "done-thing", "done": "d"},
    {
        "v": 1,
        "ts": "2026-11-29T00:00:04Z",
        "by": "head:sv-x",
        "event": "integrated",
        "item": "done-thing",
        "sha": "abc",
    },
]


@pytest.fixture
def console(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    add_job(runtime.store, "sv-x", "Goal X", "goal:o/r")
    runtime.store.register_activation(
        activation_id="mn-3-1", job_id="sv-x", role="mender", task_ref="span:3@abc", tasking="Base"
    )
    runtime.store.append_runner_event(
        "mn-3-1",
        {
            "activation_id": "mn-3-1",
            "sequence": 1,
            "type": "agent_named",
            "name": "sv-x:task-3",
            "source": "firestorm",
            "agent_id": "sv-x:task-3",
        },
    )
    yield app_module, runtime, tmp_path
    runtime.store.db.close()


def _job(app):
    return asyncio.run(
        app.job_view(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/jobs/sv-x",
                    "query_string": b"",
                    "headers": [],
                    "path_params": {"job_id": "sv-x"},
                }
            )
        )
    )


def _queue(page) -> dict:
    body = page.body.decode()
    return json.loads(
        body.split('<script id="initial-task-queue" type="application/json">', 1)[1].split("</script>", 1)[0]
    )


def test_a_supervisor_job_with_no_plan_has_no_task_graph(console) -> None:
    app, _runtime, _root = console
    assert _queue(_job(app)) is None


def test_a_supervisor_jobs_task_graph_is_its_tattle_plan(console) -> None:
    app, _runtime, root = console
    home = root / "ledgers" / "sv-x"
    home.mkdir(parents=True)
    (home / "plan.jsonl").write_text("".join(json.dumps(line) + "\n" for line in LINES))
    queue = _queue(_job(app))
    assert "error" not in queue, queue.get("error")
    assert [(row["id"], row["status"]) for row in queue["items"]] == [("base", "claimed"), ("feat", "waiting")]
    [base, feat] = queue["items"]
    # The item's holder is an agent; its live session is the one that agent is running in.
    assert (base["holder"], base["session_id"]) == ("sv-x:task-3", "mn-3-1")
    assert feat["dependencies"] == [{"id": "base", "status": "claimed"}]
    assert queue["total"] == 2 and queue["ledger"] == "plan"
