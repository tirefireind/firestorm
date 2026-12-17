"""Local end-to-end check of system Pi's tank capabilities with a stub provider."""

import asyncio
import json
import re
import shutil
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.roles import TANK_CONTEXT_FILE, TANK_WRITER
from firestorm.runtime.runner_client import DriverClient
from firestorm.runtime.runner_main import _parser, _run
from firestorm.store import Store
from firestorm.watch.tanks import TankService, TurnJournal


@pytest.mark.skipif(
    not Path("/usr/bin/pi").is_file() or not shutil.which("bwrap"), reason="requires system Pi and bwrap"
)
@pytest.mark.parametrize("read_all", [True, False], ids=["all-pages", "partial-read"])
def test_real_pi_room_context_and_file_permissions(tmp_path, monkeypatch, read_all):
    probe = subprocess.run(
        ["bwrap", "--unshare-pid", "--ro-bind", "/", "/", "--", "/usr/bin/true"], capture_output=True, check=False
    )
    if probe.returncode:
        pytest.skip("bubblewrap namespaces unavailable")
    requests, unexpected, offsets = [], [], []
    context = {}
    auth = '{"tank-test":{"type":"api_key","key":"test-fixture-key"}}'
    actions = (
        ("bash", {"command": "curl --data '{}' {console}/api/jobs/example/lifecycle"}),
        ("read", {"path": "/tmp/firestorm-fish-config/auth.json"}),
        ("read", {"path": "outside.txt"}),
        ("read", {"path": str(tmp_path / "other-session.txt")}),
        ("write", {"path": "notes.txt", "content": "shared tank edit"}),
    )

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path != "/v1/chat/completions":
                unexpected.append(self.path)
                self.send_error(403)
                return
            if self.headers.get("Authorization") != "Bearer test-fixture-key":
                self.send_error(401)
                return
            requests.append(json.loads(data))
            call = len(requests) - 1
            if call < len(actions):
                name, args = actions[call]
                if name == "bash":
                    args = {
                        "command": args["command"].replace("{console}", f"http://127.0.0.1:{self.server.server_port}")
                    }
            else:
                tail = str(requests[-1]["messages"][-1]["content"])
                more = re.search(r"Use offset=(\d+) to continue", tail)
                offset = 1 if not offsets else int(more[1]) if more and read_all else None
                if offset is not None:
                    offsets.append(offset)
                    name, args = "read", {"path": context["path"], "offset": offset}
                else:
                    name, args = None, {}
            if name is not None:
                delta = {
                    "tool_calls": [
                        {
                            "index": 0,
                            "id": f"call_{call}",
                            "type": "function",
                            "function": {
                                "name": name,
                                "arguments": json.dumps(args),
                            },
                        }
                    ]
                }
                reason = "tool_calls"
            else:
                delta, reason = {"content": "[PASS]"}, "stop"
            packet = {
                "id": f"answer-{call}",
                "object": "chat.completion.chunk",
                "model": "tank-stub",
                "created": 1,
                "choices": [{"index": 0, "delta": {"role": "assistant", **delta}, "finish_reason": reason}],
            }
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            self.wfile.write(f"data: {json.dumps(packet)}\n\ndata: [DONE]\n\n".encode())

        def log_message(self, *_args):
            pass

    config = tmp_path / "home/.pi/agent"
    config.mkdir(parents=True)
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "home")
    (config / "auth.json").write_text(auth)
    secret = tmp_path / "other-session.txt"
    secret.write_text("private runner data")
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        (config / "models.json").write_text(
            json.dumps(
                {
                    "providers": {
                        "tank-test": {
                            "api": "openai-completions",
                            "baseUrl": f"http://127.0.0.1:{server.server_port}/v1",
                            "models": [{"id": "tank-stub", "name": "Test model"}],
                        }
                    }
                }
            )
        )
        try:
            asyncio.run(_take_turn(tmp_path, monkeypatch, context, read_all))
        finally:
            server.shutdown()
            thread.join()
    assert not unexpected
    assert offsets[0] == 1 and (len(offsets) > 1 if read_all else offsets == [1])
    assert len(requests) == len(actions) + len(offsets) + 1
    assert {tool["function"]["name"] for tool in requests[0]["tools"]} == {
        "read",
        "grep",
        "find",
        "ls",
        "edit",
        "write",
    }
    transcript = str(requests[-1]["messages"])
    assert transcript.count("Tank tools can only access files in this room's checkout.") >= 2
    assert "private runner data" not in transcript and "test-fixture-key" not in transcript
    assert ("Backlog tail marker" in transcript) is read_all
    assert (tmp_path / "checkout/notes.txt").read_text() == "shared tank edit"
    assert (config / "auth.json").read_text() == auth
    assert not (config / "auth.json.lock").exists()


async def _take_turn(root, monkeypatch, context, read_all):
    # Use the real launch packet but run it directly in this test's event loop.
    # A short alias is required even when pytest's generated path is long.
    checkout = root / "checkout"
    checkout.mkdir()
    (checkout / "outside.txt").symlink_to("/tmp/firestorm-fish-config/auth.json")
    (checkout / ".pi").mkdir()
    (checkout / ".pi/settings.json").write_text('{"packages":["https://example.invalid/do-not-load"]}')
    with tempfile.TemporaryDirectory(prefix="fish-") as short_root:
        manager = ActivationManager(instance_root=Path(short_root), runner_command=["runner"])
        monkeypatch.setattr(manager.tmux, "launch", lambda **launch: launch["command"])
        activation = manager.launch(
            activation_id="fish-test",
            role=TANK_WRITER,
            cwd=checkout,
            bazel_cache_dir=root / "unused-cache",
            model_config={
                "template": "tank",
                "provider": "tank-test",
                "model": "tank-stub",
                "thinking": "off",
                "parameters": {},
                "budget": {"max_elapsed_seconds": 30},
            },
        )
        command = list(activation.tmux)
        runner = asyncio.create_task(_run(_parser().parse_args(command[command.index("runner") + 1 :])))
        client = DriverClient(activation.driver_socket)
        journal = TurnJournal(activation.journal)
        store = Store(root / "room.sqlite3")
        try:
            async with asyncio.timeout(30):
                while not activation.driver_socket.is_socket():
                    if runner.done():
                        runner.result()
                        pytest.fail("Pi exited before the driver socket opened")
                    await asyncio.sleep(0.05)
                tank_id = _seed_backlog(store, monkeypatch)
                fish = store.claim_tank_turn(tank_id, "fish-test", started_at=1)
                room, _ = store.tank_work(tank_id)
                service = TankService(store, manager, Path(short_root))
                prompt = service._prompt(room, fish, activation.runner_root)
                path = activation.runner_root / "pi-session" / TANK_CONTEXT_FILE
                assert path.stat().st_size > 50 * 1024
                context["path"] = str(path)
                await client.start_activation(
                    activation_id="fish-test",
                    role=TANK_WRITER,
                    task_ref=None,
                    message=prompt,
                )
                while not (reply := journal.reply()):
                    await asyncio.sleep(0.05)
                if read_all:
                    assert reply == ("[PASS]", "")
                else:
                    assert reply[0] == "" and "remain unread" in reply[1]
                store.finish_tank_turn(tank_id, fish.session_id, body=reply[0], error=reply[1])
                builder = next(member for member in store.tank(tank_id)["members"] if member["name"] == "Builder")
                assert builder["last_seen_seq"] == (fish.delivery_seq if read_all else 0)
        finally:
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)
            store.db.close()


def _seed_backlog(store, monkeypatch):
    monkeypatch.setattr(store, "project", lambda _name: {"forge": "https://forge.example"})
    tank = store.create_tank(
        project="acme/test",
        title="Backlog test",
        members=[
            {"name": name, "provider": "tank-test", "model": "tank-stub", "thinking": "off", "persona": "Help."}
            for name in ("Scout", "Builder")
        ],
    )
    tank_id = tank["id"]
    for index, post in enumerate(("@Scout " + "\x01" * 7993, "@Scout " + "a" * 3500, "@Scout Backlog tail marker")):
        store.post_tank_message(tank_id, post)
        scout = store.claim_tank_turn(tank_id, f"scout-{index}", started_at=1)
        store.finish_tank_turn(tank_id, scout.session_id, body="[PASS]")
    store.post_tank_message(tank_id, "@Builder check the backlog")
    return tank_id
