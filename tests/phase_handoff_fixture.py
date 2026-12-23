"""Shared checkout and launcher for fake and system Pi handoff tests."""

import subprocess

from firestorm.runtime.runner_host import RunnerHost


def git_checkout(root):
    source, checkout = root / "origin", root / "work"
    subprocess.run(["git", "init", "-q", str(source)], check=True)
    (source / "notes").write_text("Look here\n")
    subprocess.run(["git", "-C", str(source), "add", "notes"], check=True)
    subprocess.run(
        [
            "git",
            "-C",
            str(source),
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "commit",
            "-qm",
            "base",
        ],
        check=True,
    )
    subprocess.run(["git", "-C", str(source), "worktree", "add", "-q", "--detach", str(checkout)], check=True)
    return checkout, source / ".git"


def handoff_host(root, checkout, spec, **extra):
    return RunnerHost(
        activation_id="phase",
        cwd=checkout,
        session_dir=root / "pi-session",
        journal_path=root / "lifecycle.jsonl",
        control_socket=root / "c.sock",
        events_socket=root / "e.sock",
        phase_handoff=spec,
        bazel_cache_dir=root / "cache",
        role="mender",
        extra_args=(
            "--no-extensions",
            "--no-skills",
            "--no-mcp",
            "--no-context-files",
            "--provider",
            "test-primary",
            "--model",
            "primary",
            "--thinking",
            "off",
            "--tools",
            "read,edit,write,bash,codemode",
        ),
        **extra,
    )


def events(host):
    return list(host.journal.iter_after(0))


async def initial(host):
    return await host.send_message({"command_id": "initial:phase", "message": "Phase 1 opening"}, source="driver")
