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
        assert host.journal.sequence == 1
        first_output_at = host.driver_summary()["last_event_at"]
        assert first_output_at is not None
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"operation":"tail","after":1,"activity":true}\n')
        reader.feed_eof()

        class TailWriter:
            closing = False

            def __init__(self):
                self.frames = []

            def write(self, data):
                self.frames.append(json.loads(data))

            async def drain(self):
                if len(self.frames) == 1:
                    await host._on_pi_event(
                        {
                            "type": "tool_execution_update",
                            "toolName": "bash",
                            "partialResult": {"content": ["tool-chunk"]},
                        }
                    )
                    assert host.journal.sequence == 1
                    assert host.driver_summary()["last_tool_activity_at"] is not None
                elif len(self.frames) == 2:
                    await host._on_pi_event({"type": "message_end", "message": fixed})
                else:
                    self.close()

            def is_closing(self):
                return self.closing

            def close(self):
                self.closing = True

            async def wait_closed(self):
                pass

        writer = TailWriter()
        await asyncio.wait_for(host._events_client(reader, writer), timeout=2)
        response, tool, final = writer.frames
        assert response == {
            "type": "runner_activity",
            "after_sequence": 1,
            "activity": {"phase": "responding", "label": "Responding"},
        }
        assert tool == {
            "type": "runner_activity",
            "after_sequence": 1,
            "activity": {"phase": "tool", "label": "Running bash"},
        }
        assert (final["sequence"], final["type"], final["message"]) == (2, "message_end", fixed)
        await host._on_pi_event({"type": "turn_end", "message": fixed, "toolResults": ["turn-copy"], "outcome": "ok"})
        await host._on_pi_event({"type": "agent_end", "messages": [fixed], "willRetry": True})
        await host._on_pi_event(
            {
                "type": "message_start",
                "message": {"role": "toolResult", "toolCallId": "call-1", "content": ["start-copy"]},
            }
        )
        await host._on_pi_event({"type": "agent_settled", "aborted": False})
        history = [json.loads(line) for line in (tmp_path / "events.jsonl").read_text().splitlines()]
        assert [event["type"] for event in history] == [
            "message_start",
            "message_end",
            "turn_end",
            "agent_end",
            "message_start",
            "agent_settled",
        ]
        assert [event["sequence"] for event in history] == list(range(1, 7))
        assert history[0]["message"] == {"role": "assistant"}
        assert history[1]["message"] == fixed
        assert history[1]["first_output_at"] == first_output_at
        assert history[2]["outcome"] == "ok" and "message" not in history[2] and "toolResults" not in history[2]
        assert history[3]["willRetry"] is True and "messages" not in history[3]
        assert history[4]["message"] == {"role": "toolResult", "toolCallId": "call-1"}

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
