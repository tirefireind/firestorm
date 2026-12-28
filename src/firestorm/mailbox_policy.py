"""Resolve mailbox authority from the same trusted binding used to launch an actor."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from firestorm.bundles.binding import job_binding, standing_target_for_job
from firestorm.plugins.agent import interactive_head_session_class
from firestorm.watch import commands
from firestorm.watch.config import SUPERVISE


def resolve_policy(store: Any, instance: Path, actor: str) -> dict[str, Any]:
    job = store.job(actor)
    if job is None:
        raise ValueError(f"no actor {actor}")
    config = commands.job_settings(store, actor, instance_root=instance)
    role = interactive_head_session_class() if config.interactive else (config.role or "supervisor")
    declaration: dict[str, Any] = {"primary_role": role}
    # Detached conversations intentionally have no project storm/template authority.
    if store.conversation_for_job(actor):
        return declaration
    overrides = store.tunable_overrides(actor)
    repository = (config.forgejo_url.rstrip("/"), config.repo)
    direct = standing_target_for_job(instance, actor, job, overrides=overrides)
    found = job_binding(
        instance,
        actor,
        (*config.roles, "resolver", "watchdog"),
        title=job.get("title"),
        minions=config.minions if config.kind == SUPERVISE and not config.interactive else None,
        interactive=config.interactive,
        repository=repository,
        project_repo={
            "kind": "git_repo",
            "name": config.repo.split("/")[-1],
            "forge": repository[0],
            "repo": config.repo,
            "clone": config.clone_url,
            "trusted_ref": config.trusted_ref,
        },
        template=config.template,
        project_default=False,
        invoke=config.kind == SUPERVISE and not config.interactive,
        resolved=direct[1] if direct else None,
        overrides=overrides,
    )
    if config.template and found is None:
        raise ValueError(f"applied prime template {config.template} is unavailable")
    settings = found["roles"].get(role) if found else None
    if settings is not None:
        declaration.update(settings.mailbox)
    return declaration
