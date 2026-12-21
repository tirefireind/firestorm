"""firestorm-bundle: build, check, replay and apply a Stormfile or Stormfile directory.

  firestorm-bundle check <Stormfile>
  firestorm-bundle replay <Stormfile-or-bundle-dir> --instance <dir> [--since 24h] [--project owner/repo]
  firestorm-bundle replay-repair <effect-key> --instance <dir>
  firestorm-bundle build <Stormfile> [-o <dir>] [--pin <bundle>[.model]=<provider>/<model>]...
  firestorm-bundle apply <Stormfile-or-bundle-dir> --instance <dir> [--env-file <file>] [--skip-1password]

`check` exits 1 with every problem listed, for CI. `build` prints the manifest id and, with -o,
writes the bundle. `apply` installs a built bundle, or builds the source first, into an
instance's store once every secret it names resolves on this host.
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from pathlib import Path
from typing import Any

from firestorm.bundles.continuation_replay import replay_review_continuation
from firestorm.bundles.manifest import (
    BundleError,
    build_stormfile,
    check,
    install,
    op_read,
    read,
    read_env_file,
    validate_current,
    write,
)
from firestorm.bundles.repair_replay import replay_repair_delivery
from firestorm.bundles.replay import replay_bundle, replay_repair_arbitration, replay_stormfile
from firestorm.projects import describe
from firestorm.watch.commands import _project_repo_spec


def _directory_repo(source: Path) -> dict[str, Any] | None:
    """Bind storm.current_repo() for Stormfile directories in a checkout with a forge origin."""
    if not source.is_dir():
        return None
    try:
        project = describe(str(source.resolve()))
    except ValueError:
        return None  # A standalone/global directory doesn't need a repository binding.
    return _project_repo_spec(project)


def _pins(values: list[str]) -> dict[str, str]:
    pins = {}
    for value in values:
        name, separator, ref = value.partition("=")
        if not separator or not name or not ref:
            raise BundleError([f"--pin {value}: write <bundle>[.model]=<provider>/<model>"])
        pins[name] = ref
    return pins


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="firestorm-bundle", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    checking = commands.add_parser("check", help="validate Stormfile sources; exit 1 on any problem")
    checking.add_argument("stormfile", type=Path, help="a Stormfile or a directory of Stormfiles")
    building = commands.add_parser("build", help="build Stormfile sources into a content-addressed bundle")
    building.add_argument("stormfile", type=Path, help="a Stormfile or a directory of Stormfiles")
    building.add_argument("-o", "--out", type=Path, help="write the bundle into this directory")
    building.add_argument("--pin", action="append", default=[], help="build an actor bundle with another model")
    applying = commands.add_parser("apply", help="install a bundle into an instance")
    applying.add_argument("source", type=Path, help="a Stormfile, a Stormfile directory, or a built bundle directory")
    applying.add_argument("--instance", type=Path, required=True, help="the instance's root directory")
    applying.add_argument("--env-file", type=Path, help="the instance's environment file, as its units read it")
    applying.add_argument("--skip-1password", action="store_true", help="do not check 1Password references")
    replaying = commands.add_parser("replay", help="$0 read-only policy comparison against recorded observations")
    replaying.add_argument("stormfile", type=Path, help="a Stormfile, Stormfile directory, or built bundle directory")
    replaying.add_argument("--instance", type=Path, required=True, help="the instance's root directory")
    replaying.add_argument("--since", default="24h", help="lookback window (24h, 7d) or aware ISO timestamp")
    replaying.add_argument("--project", help="registered project name to bind storm.current_repo()")
    replaying.add_argument("--web-state", type=Path, help="project registry DB (default: <instance>/state.sqlite3)")
    continuation = commands.add_parser(
        "replay-review-continuation", help="replay review publication and landing intent"
    )
    continuation.add_argument("watch_id")
    continuation.add_argument(
        "entity_key", help="pr:<number> for sweeps, publication:<activation or flow run ID> for verdicts"
    )
    continuation.add_argument("--instance", type=Path, required=True)
    continuation.add_argument(
        "--candidate", type=Path, help="built candidate bundle directory (default: recorded pins)"
    )
    continuation.add_argument("--target", help="candidate target name (default: watch ID)")
    repair = commands.add_parser("replay-repair", help="replay the recorded arbitrator for a repair effect")
    repair.add_argument("effect_key", help="the repair message key or escalation consultation ID")
    repair.add_argument("--instance", type=Path, required=True, help="the instance's root directory")
    repair.add_argument("--web-state", type=Path, help="console DB (default: <instance>/state.sqlite3)")
    delivery = commands.add_parser("replay-repair-delivery", help="shadow replay repair pickup and delivery decisions")
    delivery.add_argument("message_key", help="the exact repair outbox message key")
    delivery.add_argument("--instance", type=Path, required=True)
    delivery.add_argument("--web-state", type=Path)
    delivery.add_argument("--revision", help="candidate bundle revision (default: recorded pin)")
    delivery.add_argument("--function", type=json.loads, help="candidate function reference as JSON")
    args = parser.parse_args(argv)
    try:
        if args.command == "replay-review-continuation":
            report = replay_review_continuation(
                args.instance,
                args.watch_id,
                args.entity_key,
                candidate=read(args.candidate) if args.candidate else None,
                target_name=args.target,
            )
            print(json.dumps(report, sort_keys=True))
            return 0
        if args.command == "replay-repair-delivery":
            report = replay_repair_delivery(
                args.instance,
                args.message_key,
                web_state=args.web_state,
                revision=args.revision,
                reference=args.function,
            )
            print(json.dumps(report, sort_keys=True))
            return 0
        if args.command == "replay-repair":
            result = replay_repair_arbitration(args.instance, args.effect_key, web_state=args.web_state)
            print(json.dumps(result, sort_keys=True))
            return 0 if result["matches"] else 1
        if args.command == "replay":
            if (args.stormfile / "manifest.json").is_file():
                report = replay_bundle(read(args.stormfile), args.instance, since=args.since)
            else:
                report = replay_stormfile(
                    args.stormfile,
                    args.instance,
                    since=args.since,
                    **({"project": args.project, "web_state": args.web_state} if args.project is not None else {}),
                )
            print(json.dumps(report, sort_keys=True))
            return 0
        if args.command == "check":
            problems = check(args.stormfile, current_repo=_directory_repo(args.stormfile))
            for problem in problems:
                print(problem, file=sys.stderr)
            return 1 if problems else 0
        if args.command == "build":
            bundle = build_stormfile(args.stormfile, pins=_pins(args.pin), current_repo=_directory_repo(args.stormfile))
            if args.out:
                write(bundle, args.out)
            print(bundle.manifest_id)
            return 0
        if (args.source / "manifest.json").is_file():
            bundle = read(args.source)
            validate_current(bundle)
        else:
            bundle = build_stormfile(args.source, current_repo=_directory_repo(args.source))
        environ = {**os.environ, **(read_env_file(args.env_file) if args.env_file else {})}
        installed = install(
            bundle, args.instance, environ=environ, read_1password=None if args.skip_1password else op_read
        )
        print(f"{bundle.manifest_id} installed at {installed}")
        return 0
    except (BundleError, OSError, ValueError, sqlite3.Error) as exc:
        print(exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
