"""CLI for the process that remains resident in one tmux activation session."""

from __future__ import annotations

import argparse
import asyncio
import sys
from pathlib import Path

from firestorm.bundles.personas import ALL_ROLES
from firestorm.runtime.runner_host import RunnerHost, run_host


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--activation-id", required=True)
    parser.add_argument("--role", choices=list(ALL_ROLES), default="mender")
    parser.add_argument("--task-ref")
    parser.add_argument("--cwd", required=True, type=Path)
    parser.add_argument("--session-dir", required=True, type=Path)
    parser.add_argument("--journal", required=True, type=Path)
    parser.add_argument("--control-socket", required=True, type=Path)
    parser.add_argument("--events-socket", required=True, type=Path)
    parser.add_argument("--driver-socket", type=Path)
    parser.add_argument("--artifact-root", type=Path)
    parser.add_argument("--activation-token-file", required=True, type=Path)
    parser.add_argument("--pi", default="pi", dest="executable")
    parser.add_argument("--pi-arg", action="append", default=[])
    parser.add_argument("--request-parameters-json", default="{}")
    parser.add_argument("--budget-json", default="{}")
    parser.add_argument("--tool-timeouts-json", default="{}")
    parser.add_argument("--resume-runner", action="store_true", help="resume a stopped runner and its saved Pi session")
    parser.add_argument(
        "--bazel-cache-dir", type=Path, help="critic and mender only: Bazel output root shared by a watch"
    )
    parser.add_argument("--cache-root", type=Path, help="instance cache root for shared checkout tools")
    parser.add_argument(
        "--readable-path",
        action="append",
        default=[],
        type=Path,
        help="critic and mender only: extra path mounted read-only",
    )
    parser.add_argument("--agent-id", help="the agent this activation continues, named by Firestorm")
    parser.add_argument(
        "--ledger-home",
        type=Path,
        help="supervisor and mender only: the job's tattle ledger directory, mounted writable",
    )
    parser.add_argument(
        "--ship-when-green",
        action="store_true",
        help="compatibility flag: translates to default worker checks blocking soak flags",
    )
    parser.add_argument("--command-guard", help="launch-bound project command preferences (JSON)")
    parser.add_argument("--worker-checks", help="launch-bound verification rules (JSON)")
    parser.add_argument("--test-policy", choices=["existing_first", "open"])
    parser.add_argument("--test-base", help="pinned Git object to compare the proposed changes to")
    parser.add_argument("--test-target", help="pinned pull request target for excluding upstream changes")
    parser.add_argument(
        "--actions-manifest",
        type=Path,
        help="a supervisor only: the actions its job's Stormfile gives it, read for its tool",
    )
    parser.add_argument(
        "--forge-file", type=Path, help="source roles only: private JSON file with forge credentials and runner secrets"
    )
    return parser


async def _run(args: argparse.Namespace) -> None:
    host = RunnerHost(
        activation_id=args.activation_id,
        cwd=args.cwd,
        session_dir=args.session_dir,
        journal_path=args.journal,
        control_socket=args.control_socket,
        events_socket=args.events_socket,
        driver_socket=args.driver_socket,
        artifact_root=args.artifact_root,
        activation_token_file=args.activation_token_file,
        executable=args.executable,
        extra_args=tuple(args.pi_arg),
        request_parameters_json=args.request_parameters_json,
        budget_json=args.budget_json,
        tool_timeouts_json=args.tool_timeouts_json,
        allow_restart=args.resume_runner,
        role=args.role,
        task_ref=args.task_ref,
        bazel_cache_dir=args.bazel_cache_dir,
        cache_root=args.cache_root,
        readable_paths=tuple(args.readable_path),
        forge_file=args.forge_file,
        ledger_home=args.ledger_home,
        agent_id=args.agent_id,
        ship_when_green=args.ship_when_green,
        checks_json=args.worker_checks,
        guard_json=args.command_guard,
        test_policy=args.test_policy,
        test_base=args.test_base,
        test_target=args.test_target,
        actions_manifest=args.actions_manifest,
    )
    await run_host(host)


def main() -> int:
    args = _parser().parse_args()
    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"firestorm runner failed: {exc}", file=sys.stderr, flush=True)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
