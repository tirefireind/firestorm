#!/usr/bin/env python3
"""Tiny JSONL RPC stand-in used by runner lifecycle tests."""

import json
import os
import sys


def emit(record):
    sys.stdout.write(json.dumps(record, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def main():
    streaming = False
    abort_uncertain = False
    pending_compact = None
    start_on_eof = False
    tokens = next((int(a.split("=", 1)[1]) for a in sys.argv[1:] if a.startswith("--fake-context-tokens=")), 0)
    # A session's name lives in its session file, so a resumed one already has it.
    name = (
        next((a.split("=", 1)[1] for a in sys.argv[1:] if a.startswith("--fake-name=")), None)
        or os.environ.get("FIRESTORM_FAKE_PI_NAME")
        or None
    )
    emit(
        {
            "type": "activation_bridge_configured",
            "configured": all(
                os.environ.get(key)
                for key in ("FIRESTORM_ACTIVATION_ID", "FIRESTORM_ACTIVATION_TOKEN", "FIRESTORM_BRIDGE_URL")
            ),
            "model_parameters": json.loads(os.environ.get("FIRESTORM_MODEL_PARAMETERS", "{}")),
            "has_op_service_account": bool(os.environ.get("OP_SERVICE_ACCOUNT_TOKEN")),
            "agent": [os.environ.get("FIRESTORM_AGENT_ID"), os.environ.get("CHIT_AGENT")],
            "forge": {
                "token": os.environ.get("FORGEJO_TOKEN", ""),
                "host": os.environ.get("FORGEJO_HOST", ""),
                "repo": os.environ.get("FORGEJO_REPO", ""),
            },
        }
    )
    session_file = sys.argv[sys.argv.index("--session") + 1] if "--session" in sys.argv else "/fake/session.jsonl"
    for line in sys.stdin.buffer:
        request = json.loads(line)
        command = request.get("type")
        if command == "get_state":
            data = {"isStreaming": streaming, "sessionId": "fake-session", "sessionFile": session_file}
            if name:
                data["sessionName"] = name
            emit({"id": request["id"], "type": "response", "command": command, "success": True, "data": data})
        elif command in {"prompt", "steer"}:
            if request.get("message") in {"unanswered prompt", "late prompt"}:
                start_on_eof = request["message"] == "late prompt"
                continue
            disposition = (
                "handled"
                if command == "prompt" and os.environ.get("FIRESTORM_FAKE_PI_HANDLED") == "1"
                else "started"
                if command == "prompt"
                else "queued"
            )
            emit(
                {
                    "id": request["id"],
                    "type": "response",
                    "command": command,
                    "success": True,
                    "data": {"disposition": disposition},
                }
            )
            if disposition == "handled":
                continue
            if request.get("message") == "malformed output":
                sys.stdout.write("this is not JSON\n[]\n")
                sys.stdout.flush()
            if request.get("message") == "oversized output":
                emit({"type": "message_end", "message": {"role": "assistant", "content": "x" * 2048}})
            if request.get("message") == "large stderr":
                sys.stderr.write("diagnostic:" + "x" * 131072 + "\n")
                sys.stderr.flush()
            if request.get("message", "").startswith("call yourself "):
                name = request["message"][len("call yourself ") :]
                emit({"type": "session_info_changed", "name": name})  # The agent names itself.
            emit({"type": "agent_start"})
            streaming = True
            abort_uncertain = request.get("message") == "hold until uncertain"
            if request.get("images"):
                emit(
                    {
                        "type": "images_received",
                        "count": len(request["images"]),
                        "mime_types": [image["mimeType"] for image in request["images"]],
                    }
                )
            user_content = [{"type": "text", "text": request.get("message", "")}]
            user_content.extend(request.get("images", []))
            emit({"type": "message_end", "message": {"role": "user", "content": user_content}})
            if request.get("message") not in {"hold until interrupted", "hold until uncertain"}:
                emit(
                    {
                        "type": "message_end",
                        "message": {
                            "role": "assistant",
                            "content": "x" * 262144 if request.get("message") == "large output" else "fake response",
                        },
                    }
                )
                emit({"type": "agent_settled", "aborted": False})
                streaming = False
        elif command == "get_session_stats":
            emit({
                "id": request["id"], "type": "response", "command": command, "success": True,
                "data": {"contextUsage": {"tokens": tokens}},
            })
        elif command == "compact":
            emit({"type": "compaction_start", "reason": "manual"})
            if "--fake-compact-hangs" in sys.argv:
                pending_compact = request["id"]
                continue
            result = {"tokensBefore": tokens, "estimatedTokensAfter": tokens // 2, "summary": "Summarized turn"}
            emit({"type": "compaction_end", "reason": "manual", "result": result})
            emit({"id": request["id"], "type": "response", "command": command, "success": True, "data": result})
        elif command == "set_session_name":
            name = request["name"]
            emit({"id": request["id"], "type": "response", "command": command, "success": True})
            emit({"type": "session_info_changed", "name": name})
        elif command in {"clear_queue", "abort"}:
            if command == "abort" and pending_compact and "--fake-compact-abort-hangs" in sys.argv:
                continue
            emit(
                {
                    "id": request["id"],
                    "type": "response",
                    "command": command,
                    "success": True,
                    "data": {"steering": [], "followUp": []} if command == "clear_queue" else {},
                }
            )
            if command == "abort" and pending_compact and "--fake-compact-abort-ack-only" not in sys.argv:
                emit({"type": "compaction_end", "reason": "manual", "aborted": True})
                emit({
                    "id": pending_compact, "type": "response", "command": "compact",
                    "success": False, "error": "Compaction cancelled",
                })
                pending_compact = None
            if command == "abort" and streaming and not abort_uncertain:
                emit({"type": "agent_settled", "aborted": True})
                streaming = False
        else:
            emit(
                {
                    "id": request.get("id"),
                    "type": "response",
                    "command": command,
                    "success": False,
                    "error": "unsupported",
                }
            )
    if start_on_eof:
        emit({"type": "agent_start"})
        emit({"type": "agent_settled", "aborted": True})


if __name__ == "__main__":
    main()
