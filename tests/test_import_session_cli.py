"""Exercise the CLI's upload contract without opening a socket."""

import io
import json
import runpy
import sys
from pathlib import Path

import pytest

CLI = Path(__file__).parents[1] / "bin" / "web_main.py"


@pytest.mark.parametrize("bazel_run", [False, True])
def test_import_session_uploads_a_local_copy_with_apex(tmp_path, monkeypatch, capsys, bazel_run):
    source = tmp_path / "local.jsonl"
    original = b'{"type":"session","id":"local-1"}\r\n{"type":"message"}\r\n'
    source.write_bytes(original)
    cli = CLI.resolve()
    if bazel_run:
        runfiles = tmp_path / "runfiles"
        runfiles.mkdir()
        monkeypatch.chdir(runfiles)
        monkeypatch.setenv("BUILD_WORKING_DIRECTORY", str(tmp_path))
    else:
        monkeypatch.delenv("BUILD_WORKING_DIRECTORY", raising=False)
    monkeypatch.setenv("FIRESTORM_URL", "http://test.invalid/firestorm/")
    monkeypatch.setattr(sys, "argv", [
        "firestorm", "import-session", source.name if bazel_run else str(source), "--project", "arrdem/source", "--title", "Follow up", "--apex",
    ])
    uploads = []

    def upload(request, *, timeout):
        uploads.append((request.full_url, request.get_method(), json.loads(request.data)))
        return io.BytesIO(b'{"conversation_id":"conv-import-1","url":"/conversations/conv-import-1"}')

    monkeypatch.setattr("urllib.request.urlopen", upload)
    runpy.run_path(str(cli), run_name="__main__")
    assert uploads == [("http://test.invalid/firestorm/api/conversations/import", "POST", {
        "project": "arrdem/source", "session_jsonl": original.decode(), "title": "Follow up", "mode": "implementer",
        "apex": True,
    })]
    assert source.read_bytes() == original
    assert capsys.readouterr().out.splitlines() == [
        "Conversation: conv-import-1", "Console: http://test.invalid/firestorm/conversations/conv-import-1",
    ]


@pytest.mark.parametrize("surface, command", [("dispatch", "prune-traces"), ("transcript", "purge-db")])
def test_console_cli_registers_maintenance_commands(monkeypatch, capsys, surface, command):
    monkeypatch.setattr(sys, "argv", ["firestorm", surface, command, "--help"])
    with pytest.raises(SystemExit) as exit_info:
        runpy.run_path(str(CLI), run_name="__main__")
    assert exit_info.value.code == 0
    assert f"{surface} {command}" in capsys.readouterr().out
