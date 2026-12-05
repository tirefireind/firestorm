from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from firestorm.trackers.tattle import TattleError, TattleTracker


def test_tattle_adapter_uses_validated_cli_for_legacy_snapshot_and_cursor(tmp_path: Path) -> None:
    ledger = tmp_path / "pr1089-copy.jsonl"
    lines = [
        {
            "ts": "2026-11-08T08:00:00Z",
            "by": "director",
            "event": "queued",
            "id": "consumer-a",
            "depends-on": [],
            "done-criteria": "pass consumer",
        },
        {"v": 1, "ts": "2026-11-08T08:01:00Z", "by": "worker", "event": "claimed", "item": "consumer-a"},
        {
            "v": 1,
            "ts": "2026-11-08T08:02:00Z",
            "by": "worker",
            "event": "blocked",
            "item": "consumer-a",
            "blocker": "needs owner",
            "awaits": "owner",
        },
    ]
    ledger.write_text("\n".join(json.dumps(line) for line in lines) + "\n")
    tracker = TattleTracker(
        ledger=ledger,
        node=Path(os.environ["TATTLE_NODE"]),
        cli=Path(os.environ["TATTLE_CLI"]),
        schema=Path(os.environ["TATTLE_SCHEMA"]),
    )
    snapshot = tracker.snapshot()
    assert snapshot["schema"] == 1 and snapshot["kind"] == "snapshot" and snapshot["cursor"] == 3
    assert snapshot["items"][0]["status"] == "blocked"
    assert snapshot["events"][0]["item"] == "consumer-a"  # legacy `id` was normalized by Tattle
    assert tracker.get_item("consumer-a")["block"]["awaits"] == "owner"
    assert tracker.get_item("missing") is None
    changes = tracker.changes(1)
    assert changes["kind"] == "events" and [event["seq"] for event in changes["events"]] == [2, 3]
    assert tracker.capabilities["apply_operation"] is False
    with pytest.raises(TattleError, match="writer bridge"):
        tracker.apply_operation("command-1", 3, {"event": "integrated"})
    with pytest.raises(ValueError, match="cursor"):
        tracker.changes(-1)


def test_tattle_writer_reconciles_command_id_and_expected_cursor(tmp_path: Path) -> None:
    ledger = tmp_path / "campaign.jsonl"
    tracker = TattleTracker(
        ledger=ledger,
        node=Path(os.environ["TATTLE_NODE"]),
        cli=Path(os.environ["TATTLE_CLI"]),
        schema=Path(os.environ["TATTLE_SCHEMA"]),
        writer=Path(os.environ["TATTLE_WRITER"]),
    )
    operation = {"event": "queued", "item": "item-a", "done": "Pass the consumer check", "depends": []}
    assert tracker.capabilities["apply_operation"] is True
    first = tracker.apply_operation("firestorm-command-1", 0, operation)
    assert first["status"] == "applied" and first["sequence"] == first["cursor"] == 1
    retry = tracker.apply_operation("firestorm-command-1", 0, dict(reversed(list(operation.items()))))
    assert retry["status"] == "duplicate" and retry["sequence"] == 1
    assert len(ledger.read_text().splitlines()) == 1
    with pytest.raises(TattleError, match="different intent"):
        tracker.apply_operation("firestorm-command-1", 0, {**operation, "done": "Different goal"})
    with pytest.raises(TattleError, match="revision conflict"):
        tracker.apply_operation("firestorm-command-2", 0, {"event": "queued", "item": "item-b", "done": "Other work"})
    assert len(ledger.read_text().splitlines()) == 1
    assert tracker.changes(0)["events"][0]["command_id"] == "firestorm-command-1"


def test_tattle_writer_serializes_competing_revisions_and_checks_acceptance_rows(tmp_path: Path) -> None:
    ledger = tmp_path / "campaign.jsonl"
    (tmp_path / "campaign.rows.json").write_text(json.dumps({"rows": [{"label": "//pkg:consumer", "status": "OPEN"}]}))
    tracker = TattleTracker(
        ledger=ledger,
        node=Path(os.environ["TATTLE_NODE"]),
        cli=Path(os.environ["TATTLE_CLI"]),
        schema=Path(os.environ["TATTLE_SCHEMA"]),
        writer=Path(os.environ["TATTLE_WRITER"]),
    )
    with pytest.raises(TattleError, match="not an acceptance row"):
        tracker.apply_operation(
            "invalid-row", 0, {"event": "queued", "item": "bad", "done": "Pass", "rows": ["//pkg:unknown"]}
        )
    assert not ledger.exists()

    def queue(item: str) -> str:
        try:
            return tracker.apply_operation(
                f"queue-{item}", 0, {"event": "queued", "item": item, "done": "Pass", "rows": ["//pkg:consumer"]}
            )["status"]
        except TattleError as exc:
            assert "revision conflict" in str(exc)
            return "conflict"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(queue, ["a", "b"]))
    assert sorted(results) == ["applied", "conflict"]
    assert len(ledger.read_text().splitlines()) == 1
    assert tracker.snapshot()["acceptance"]["total"] == 1
