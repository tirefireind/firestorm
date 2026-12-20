"""Regression for dependency cycle membership in the overview graph."""

from firestorm.overview import task_queue


def test_downstream_task_is_not_a_cycle_member() -> None:
    snapshot = {
        "cursor": 2,
        "items": [
            {"id": "cycle", "status": "blocked", "firstSeq": 1, "depends": ["cycle"]},
            {"id": "downstream", "status": "blocked", "firstSeq": 2, "depends": ["cycle"]},
        ],
    }
    result = task_queue(snapshot, allowlist=None, sessions=[])
    flags = {item["id"]: item["cycle"] for item in result["items"]}
    assert flags == {"cycle": True, "downstream": False}


def test_historical_worker_links_task_by_ref_without_a_holder() -> None:
    snapshot = {
        "cursor": 2,
        "items": [
            {"id": "old-task", "status": "claimed"},
            {"id": "other-task", "status": "ready"},
        ],
    }
    sessions = [
        {"id": "old-worker", "session_class": "worker", "status": "running", "task_ref": "old-task"},
        {"id": "other-agent", "session_class": "legacy-helper", "status": "running", "task_ref": "other-task"},
    ]
    result = task_queue(snapshot, sessions=sessions)
    assert {item["id"]: item["session_id"] for item in result["items"]} == {
        "old-task": "old-worker",
        "other-task": None,
    }
