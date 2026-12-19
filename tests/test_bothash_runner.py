import asyncio
import json
from pathlib import Path

from job_fixtures import add_job

from firestorm.runtime.runner_host import RunnerHost
from firestorm.store import Store


def test_journal_publishes_only_finalized_assistant_replies(tmp_path: Path) -> None:
    async def exercise() -> None:
        host = RunnerHost(
            activation_id="bothash",
            cwd=tmp_path,
            session_dir=tmp_path / "pi-session",
            journal_path=tmp_path / "events.jsonl",
            control_socket=tmp_path / "control.sock",
            events_socket=tmp_path / "events.sock",
        )
        raw = {"role": "assistant", "content": [{"type": "text", "text": "I passed7 tests."}]}
        fixed = {"role": "assistant", "content": [{"type": "text", "text": "I passed 7 tests."}]}
        await host._on_pi_event({"type": "message_start", "message": raw})
        await host._on_pi_event(
            {
                "type": "message_update",
                "message": raw,
                "assistantMessageEvent": {"type": "text_delta", "delta": "passed7", "partial": raw},
            }
        )
        await host._on_pi_event({"type": "message_end", "message": fixed})
        await host._on_pi_event({"type": "agent_settled", "aborted": False})
        history = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
        assert [event["type"] for event in history] == [
            "message_start",
            "message_update",
            "message_end",
            "agent_settled",
        ]
        assert history[0]["message"] == {"role": "assistant"}
        assert "message" not in history[1]
        assert history[1]["assistantMessageEvent"] == {"type": "text_delta"}
        assert history[2]["message"] == fixed

    asyncio.run(exercise())


def test_detector_event_survives_runner_event_ingestion_without_response_text(tmp_path: Path) -> None:
    store = Store(tmp_path / "web.sqlite3")
    add_job(store, "job", "Job", "tattle:job")
    store.register_activation(
        activation_id="bothash", job_id="job", role="mender", task_ref="task", tasking="Audit repair"
    )
    host = RunnerHost(
        activation_id="bothash",
        cwd=tmp_path,
        session_dir=tmp_path / "pi-session",
        journal_path=tmp_path / "events.jsonl",
        control_socket=tmp_path / "control.sock",
        events_socket=tmp_path / "events.sock",
    )
    message = {
        "role": "assistant",
        "provider": "openai",
        "model": "test-model",
        "content": [{"type": "text", "text": "I passed 7 tests."}],
        "firestormBothash": {
            "action": "repaired",
            "repaired_fields": 1,
            "rejected_fields": 0,
            "inserted_spaces": 1,
            "reasons": [],
            "locations": ["assistant_text"],
            "raw": "must never be journaled",
        },
    }
    asyncio.run(host._on_pi_event({"type": "message_end", "message": message}))
    journal = list(host.journal.iter_after(0))
    for event in journal:
        assert store.append_runner_event("bothash", event)
        assert not store.append_runner_event("bothash", event)
    final, detector = store.console_events_page("bothash")["items"]
    assert "firestormBothash" not in final["message"]
    assert detector["type"] == "bothash_detected" and detector["seq"] > final["seq"]
    assert detector["message_sequence"] == journal[0]["sequence"]
    assert {key: detector[key] for key in ("action", "provider", "model", "inserted_spaces", "locations")} == {
        "action": "repaired",
        "provider": "openai",
        "model": "test-model",
        "inserted_spaces": 1,
        "locations": ["assistant_text"],
    }
    assert "raw" not in detector and "message" not in detector
