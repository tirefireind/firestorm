"""Installed Firestorm console and transcript operator CLI."""

import argparse

from firestorm.ops.transcript_cli import add_commands


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="surface")
    transcript = commands.add_parser("transcript", help="export and reclaim legacy transcript storage")
    add_commands(transcript)
    args = parser.parse_args()
    if args.surface == "transcript":
        args.transcript_handler(args, transcript)
    else:
        from firestorm.app import main as serve  # noqa: PLC0415 -- maintenance must not load the web console.

        serve()
