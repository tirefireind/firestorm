"""Run Firestorm's single-authority watch dispatch service."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import os
import sys
from pathlib import Path
from typing import Any

from firestorm.bundles.binding import active_manifest, standing_targets
from firestorm.driver.notifications import NotificationDelivery, validate_notification_url
from firestorm.driver.scheduler import DispatchStore
from firestorm.runtime.activation import ActivationManager
from firestorm.store import Store, dispatched
from firestorm.watch.cases import record_queue
from firestorm.watch.config import TRACKER_BY_KIND
from firestorm.watch.scheduler import Scheduler
from firestorm.watch.service import WatchService


def _config(path: Path) -> tuple[Path, Path, dict[str, Any] | None]:
    data = json.loads(path.read_text())
    # Runner and tmux sockets need the short configured alias, not its long realpath.
    instance_root = Path(data["instance_root"]).expanduser().absolute()
    if "watches" in data:
        raise ValueError("a watch is configured by its workflow's source(...), not in this file")
    if data.get("campaigns"):
        raise ValueError("legacy PR1089 campaigns are no longer supported; configure source-driven watches")
    if not data.get("web_state"):
        raise ValueError("dispatch configuration requires web_state")
    web_state = Path(data["web_state"]).expanduser().resolve()
    notification_webhook = data.get("notification_webhook")
    if notification_webhook is not None:
        if not isinstance(notification_webhook, dict) or set(notification_webhook) != {"url", "console_url"}:
            raise ValueError("notification_webhook needs url and console_url")
        validate_notification_url(notification_webhook["url"])
        validate_notification_url(notification_webhook["console_url"], console=True)
    return instance_root, web_state, notification_webhook


def _source_jobs(web_store: Store) -> list[str]:
    """Every job a source drives, discovered dynamically from web state."""
    return sorted(row["id"] for row in web_store.jobs(include_conversations=True) if dispatched(row["tracker"]))


def _register_applied_jobs(web_store: Store, instance_root: Path) -> None:
    for config, found in standing_targets(instance_root).values():
        web_store.register_bundle_job(
            config.id,
            found.target["attr"].get("title") or config.id,
            f"{TRACKER_BY_KIND[config.kind]}:{config.repo}",
            project=config.repo,
            forge=config.forgejo_url,
        )


async def _run(args: argparse.Namespace) -> int:
    instance_root, web_state, notification_webhook = _config(args.config)
    instance_root.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (instance_root / "dispatch.lock").open("w") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError("another Firestorm dispatcher owns this instance") from exc
        repo_root = (
            Path(os.environ["FIRESTORM_WORKSPACE_ROOT"]).resolve()
            if os.environ.get("FIRESTORM_WORKSPACE_ROOT")
            else Path(__file__).resolve().parents[5]
        )
        runner_bin = os.environ.get("FIRESTORM_RUNNER_BIN")
        manager = ActivationManager(
            instance_root=instance_root,
            runner_command=[runner_bin] if runner_bin else ["bazel", "run", "//projects/firestorm:runner", "--"],
            workspace_root=repo_root,
        )
        migrate = os.environ.get("FIRESTORM_SCHEMA_MANAGED") != "1"
        store = DispatchStore(instance_root / "dispatch.sqlite3", migrate=migrate)
        web_store = Store(web_state, seed_demo=False, migrate=migrate)
        notifier = (
            NotificationDelivery(
                web_store,
                webhook_url=notification_webhook["url"],
                console_url=notification_webhook["console_url"],
                job_ids=(),
            )
            if notification_webhook
            else None
        )
        watch_services: dict[str, WatchService] = {}
        scheduler = Scheduler(
            policy_source=lambda: (lambda row: (row["revision"], row["source"]))(web_store.instance_bundle()),
            record=lambda state, waiting: record_queue(store.watches, state, waiting),
        )
        try:
            print(json.dumps({"ready": "dispatch"}), flush=True)
            applied = None
            while True:
                seen = active_manifest(instance_root)
                if seen != applied:
                    _register_applied_jobs(web_store, instance_root)
                    applied = seen
                for job_id in _source_jobs(web_store):
                    if job_id not in watch_services:
                        watch_services[job_id] = WatchService(
                            job_id,
                            store=store.watches,
                            web_store=web_store,
                            manager=manager,
                            instance_root=instance_root,
                            scheduler=scheduler,
                        )
                for watch_service in watch_services.values():
                    try:
                        result = await watch_service.run_once()
                        if result["collected"] or result["sweep"]:
                            print(json.dumps({"watch": watch_service.job_id, **result}), flush=True)
                    except Exception as exc:
                        print(
                            json.dumps({"watch": watch_service.job_id, "error": str(exc)}), file=sys.stderr, flush=True
                        )
                        if args.once:
                            return 1
                if watch_services:
                    try:
                        started = await scheduler.grant(watch_services)
                        if started:
                            print(json.dumps({"admitted": started}), flush=True)
                    except Exception as exc:
                        print(json.dumps({"scheduler_error": str(exc)}), file=sys.stderr, flush=True)
                        if args.once:
                            return 1
                if notifier:
                    try:
                        deliveries = await notifier.run_once()
                        if deliveries:
                            print(json.dumps({"notifications": deliveries}), flush=True)
                    except Exception as exc:
                        print(json.dumps({"notifications_error": type(exc).__name__}), file=sys.stderr, flush=True)
                        if args.once:
                            return 1
                if args.once:
                    return 0
                await asyncio.sleep(args.interval)
        finally:
            store.db.close()
            web_store.db.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--interval", type=float, default=5)
    args = parser.parse_args()
    if args.interval < 1:
        parser.error("--interval must be at least one second")
    try:
        return asyncio.run(_run(args))
    except (OSError, RuntimeError, ValueError, KeyError, json.JSONDecodeError) as exc:
        print(f"firestorm dispatch failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
