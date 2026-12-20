"""Installed Firestorm console and offline maintenance CLI."""

import argparse
from functools import partial

from firestorm.ops import dispatch_cli, transcript_cli


def add_maintenance_commands(commands) -> None:
    """Expose the same maintenance commands through the installed and Bazel CLIs."""
    for name, help_text, module in (
        ("transcript", "export and reclaim legacy transcript storage", transcript_cli),
        ("dispatch", "maintain the dispatch database", dispatch_cli),
    ):
        parser = commands.add_parser(name, help=help_text)
        parser.set_defaults(maintenance_handler=partial(module.execute, parser=parser))
        module.add_commands(parser)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_maintenance_commands(parser.add_subparsers(dest="surface"))
    args = parser.parse_args()
    if hasattr(args, "maintenance_handler"):
        args.maintenance_handler(args)
    else:
        from firestorm.app import main as serve  # noqa: PLC0415 -- maintenance must not load the web console.

        serve()
