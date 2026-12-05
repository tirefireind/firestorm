"""firestorm-bundle: build, check and apply a Stormfile.

  firestorm-bundle check <Stormfile>
  firestorm-bundle build <Stormfile> [-o <dir>] [--pin <bundle>[.model]=<provider>/<model>]...
  firestorm-bundle apply <Stormfile-or-bundle-dir> --instance <dir> [--env-file <file>] [--skip-1password]

`check` exits 1 with every problem listed, for CI. `build` prints the manifest id and, with -o,
writes the bundle. `apply` installs a built bundle, or builds the Stormfile first, into an
instance's store once every secret it names resolves on this host.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from firestorm.bundles.manifest import BundleError, build_stormfile, check, install, op_read, read, read_env_file, write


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
    checking = commands.add_parser("check", help="validate a Stormfile; exit 1 on any problem")
    checking.add_argument("stormfile", type=Path)
    building = commands.add_parser("build", help="build a Stormfile into a content-addressed bundle")
    building.add_argument("stormfile", type=Path)
    building.add_argument("-o", "--out", type=Path, help="write the bundle into this directory")
    building.add_argument("--pin", action="append", default=[], help="build an actor bundle with another model")
    applying = commands.add_parser("apply", help="install a bundle into an instance")
    applying.add_argument("source", type=Path, help="a Stormfile, or a directory `build -o` wrote")
    applying.add_argument("--instance", type=Path, required=True, help="the instance's root directory")
    applying.add_argument("--env-file", type=Path, help="the instance's environment file, as its units read it")
    applying.add_argument("--skip-1password", action="store_true", help="do not check 1Password references")
    args = parser.parse_args(argv)
    try:
        if args.command == "check":
            problems = check(args.stormfile)
            for problem in problems:
                print(problem, file=sys.stderr)
            return 1 if problems else 0
        if args.command == "build":
            bundle = build_stormfile(args.stormfile, pins=_pins(args.pin))
            if args.out:
                write(bundle, args.out)
            print(bundle.manifest_id)
            return 0
        bundle = read(args.source) if args.source.is_dir() else build_stormfile(args.source)
        environ = {**os.environ, **(read_env_file(args.env_file) if args.env_file else {})}
        installed = install(
            bundle, args.instance, environ=environ, read_1password=None if args.skip_1password else op_read
        )
        print(f"{bundle.manifest_id} installed at {installed}")
        return 0
    except (BundleError, OSError) as exc:
        print(exc, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
