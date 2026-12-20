"""CLI for launching/adopting a persistent Firestorm runner activation."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from firestorm.plugins.agent import RUNNER_DEFAULT_SESSION_CLASS
from firestorm.runtime.activation import ActivationManager


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--instance-root", type=Path, default=Path(os.environ.get("FIRESTORM_INSTANCE_ROOT", ".tmp/firestorm"))
    )
    parser.add_argument("--runner", type=Path, help="direct runner executable (default: launch it with Bazel)")
    parser.add_argument("--artifact-root", type=Path)
    parser.add_argument("--activation-id", required=True)
    parser.add_argument("--cwd", required=True, type=Path)
    parser.add_argument("--role", default=RUNNER_DEFAULT_SESSION_CLASS)
    parser.add_argument("--pi", default="pi")
    args = parser.parse_args()
    try:
        runner_command = (
            [str(args.runner.resolve())] if args.runner else ["bazel", "run", "//projects/firestorm:runner", "--"]
        )
        workspace_root = Path(__file__).resolve().parents[5]
        manager = ActivationManager(
            instance_root=args.instance_root,
            runner_command=runner_command,
            artifact_root=args.artifact_root,
            workspace_root=workspace_root,
        )
        activation = manager.launch(
            activation_id=args.activation_id,
            cwd=args.cwd,
            pi=args.pi,
            role=args.role,
            bazel_cache_dir=args.instance_root / "bazel-cache",
        )
        print(
            f"activation={activation.activation_id} created={activation.tmux.created} session={activation.tmux.session_name}"
        )
        print(
            f"control={activation.control_socket} events={activation.events_socket} driver={activation.driver_socket}"
        )
        if activation.tmux.pane_id:
            print("attach=" + " ".join(activation.tmux.attached_command))
    except Exception as exc:
        print(f"firestorm activation failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
