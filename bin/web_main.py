"""Launch the Firestorm web console outside the application package directory."""

import argparse
import json
import os
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from firestorm.ops.transcript_cli import add_commands
from firestorm.plugins.agent import DEFAULT_CONVERSATION_MODE, conversation_modes


def _import_session(args: argparse.Namespace) -> None:
    base = args.url.rstrip("/")
    # Bazel runs the binary from its runfiles tree, not the caller's cwd.
    source = Path(os.environ.get("BUILD_WORKING_DIRECTORY", ".")) / args.session
    payload = {
        "project": args.project,
        "session_jsonl": source.read_bytes().decode("utf-8"),
        "title": args.title,
        "mode": args.mode,
        "apex": args.apex,
    }
    request = Request(
        f"{base}/api/conversations/import",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=60) as response:
            imported = json.load(response)
    except HTTPError as exc:
        try:
            detail = json.load(exc).get("error", exc.reason)
        except (ValueError, AttributeError):
            detail = exc.reason
        raise ValueError(f"Firestorm rejected the import (HTTP {exc.code}): {detail}") from exc
    print(f"Conversation: {imported['conversation_id']}")
    print(f"Console: {base}{imported['url']}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="surface")
    importer = commands.add_parser("import-session", help="import a local Pi JSONL snapshot into Firestorm")
    importer.add_argument("session", type=Path, help="path to the local Pi .jsonl file (read only)")
    importer.add_argument("--project", required=True, help="mounted Firestorm project, e.g. arrdem/source")
    importer.add_argument("--url", default=os.environ.get("FIRESTORM_URL", "http://127.0.0.1:8766"))
    importer.add_argument("--title")
    importer.add_argument("--mode", choices=conversation_modes("import"), default=DEFAULT_CONVERSATION_MODE)
    importer.add_argument("--apex", action="store_true", help="enable director-level Firestorm tools")
    transcript = commands.add_parser("transcript", help="export and reclaim legacy transcript storage")
    add_commands(transcript)
    args = parser.parse_args()
    if args.surface == "import-session":
        try:
            _import_session(args)
        except (URLError, OSError, ValueError, KeyError) as exc:
            importer.exit(1, f"firestorm import-session: {exc}\n")
    elif args.surface == "transcript":
        args.transcript_handler(args, transcript)
    else:
        from firestorm.app import main as serve  # noqa: PLC0415 -- the CLI does not need the server

        serve()


if __name__ == "__main__":
    main()
