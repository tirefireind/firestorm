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
