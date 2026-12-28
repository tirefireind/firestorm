"""CLI for the process that remains resident in one tmux activation session."""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

from firestorm.plugins.agent import RUNNER_DEFAULT_SESSION_CLASS, admitted_session_classes
from firestorm.runtime.handoff import PhaseHandoff
from firestorm.runtime.runner_host import IDLE_COMPACTION_SECONDS, MIN_COMPACTION_TOKENS, RunnerHost, run_host


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--activation-id", required=True)
    parser.add_argument("--role", choices=admitted_session_classes("runner"), default=RUNNER_DEFAULT_SESSION_CLASS)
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
    parser.add_argument("--pi-credentials", type=Path, help="absolute path to the host Pi auth.json cache")
    parser.add_argument("--pi-arg", action="append", default=[])
    parser.add_argument("--head-extension", action="append", type=Path, default=[])
    parser.add_argument("--resume-pi-session-id", help="open the exact saved Pi transcript in --session-dir")
    parser.add_argument("--system-prompt-file", type=Path, help="activation-private UTF-8 system prompt addendum")
    parser.add_argument("--phase-handoff-file", type=Path, help="activation-private JSON phase handoff specification")
    parser.add_argument("--request-parameters-json", default="{}")
    parser.add_argument("--budget-json", default="{}")
    parser.add_argument("--tool-timeouts-json", default="{}")
    parser.add_argument(
        "--idle-compaction-seconds",
        type=float,
        default=os.environ.get("FIRESTORM_IDLE_COMPACTION_SECONDS", IDLE_COMPACTION_SECONDS),
        help="seconds before a resumable session compacts while idle; zero disables idle and detach compaction",
    )
    parser.add_argument(
        "--min-compaction-tokens",
        type=int,
        default=os.environ.get("FIRESTORM_MIN_COMPACTION_TOKENS", MIN_COMPACTION_TOKENS),
        help="Firestorm idle and detach compaction require current Pi context above this many tokens",
    )
    parser.add_argument(
        "--compact-at-tokens", type=int, help="Firestorm's Pi extension compacts once context passes this many tokens"
    )
    parser.add_argument("--resume-runner", action="store_true", help="resume a stopped runner and its saved Pi session")
    parser.add_argument("--start-idle", action="store_true", help="continue a conversation without an initial prompt")
    parser.add_argument(
        "--bazel-cache-dir", type=Path, help="critic and mender only: Bazel output root shared by a watch"
    )
    parser.add_argument("--ci-diagnostics", action="store_true", help="expose CI diagnostics to this source role")
    parser.add_argument("--review-report-contract", choices=["fragments", "recheck"], help="pinned v2 review contract")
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
    parser.add_argument("--local-only", action="store_true", help="fork: no forge credentials or shared Git config")
    parser.add_argument("--unsandboxed", action="store_true", help="run the director's head directly on the host")
    parser.add_argument("--canonical-workspace", action="store_true", help="mount the read-only source at /workspace")
    return parser


async def _run(args: argparse.Namespace) -> None:
    extra_args = tuple(args.pi_arg)
    if args.system_prompt_file is not None:
        extra_args += ("--append-system-prompt", args.system_prompt_file.read_bytes().decode("utf-8"))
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
        credentials_path=args.pi_credentials,
        extra_args=extra_args,
        head_extensions=tuple(args.head_extension),
        resume_pi_session_id=args.resume_pi_session_id,
        phase_handoff=PhaseHandoff.from_json(args.phase_handoff_file.read_text()) if args.phase_handoff_file else None,
        request_parameters_json=args.request_parameters_json,
        budget_json=args.budget_json,
        tool_timeouts_json=args.tool_timeouts_json,
        idle_compaction_seconds=args.idle_compaction_seconds,
        min_compaction_tokens=args.min_compaction_tokens,
        compact_at_tokens=args.compact_at_tokens,
        allow_restart=args.resume_runner,
        start_idle=args.start_idle,
        role=args.role,
        task_ref=args.task_ref,
        bazel_cache_dir=args.bazel_cache_dir,
        cache_root=args.cache_root,
        readable_paths=tuple(args.readable_path),
        forge_file=args.forge_file,
        local_only=args.local_only,
        unsandboxed=args.unsandboxed,
        canonical_workspace=args.canonical_workspace,
        ledger_home=args.ledger_home,
        ci_diagnostics=args.ci_diagnostics,
        review_report_contract=args.review_report_contract,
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
