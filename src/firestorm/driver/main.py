"""Run Firestorm's single-authority watch dispatch service."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import json
import logging
import os
import sqlite3
import sys
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from threading import Event
from time import monotonic
from typing import Any

from firestorm.bundles.binding import active_manifest, standing_targets
from firestorm.bundles.reconcile import reconcile_projects, refresh_project_directions
from firestorm.driver.notifications import NotificationDelivery, validate_notification_url
from firestorm.driver.quota import maintain_quota_samples, sample_interval
from firestorm.driver.scheduler import DispatchStore
from firestorm.driver.watches import WatchDispatch, make_worker_service, needs_watch, source_jobs, sweep
from firestorm.mailbox_host import MailboxHost
from firestorm.runtime.activation import ActivationManager
from firestorm.runtime.pi_credentials import auth_path
from firestorm.store import Store
from firestorm.watch.cases import record_queue
from firestorm.watch.config import TRACKER_BY_KIND
from firestorm.watch.lifecycle import collect_worktrees, seconds
from firestorm.watch.review_repair import ReviewRepairDelivery
from firestorm.watch.scheduler import Scheduler
from firestorm.watch.service import WatchService
from firestorm.watch.tanks import TankService
from firestorm.watch.timer_service import TimerService
from firestorm.watch.tuner import Advisor, observe_slots
from firestorm.watch.webhook_service import WebhookService

_LOG = logging.getLogger(__name__)
_DIRECTION_REFRESH_INTERVAL = 60.0
_PROJECT_RECONCILE_INTERVAL = 60.0
_WORKTREE_GC_INTERVAL = 60.0
_WAKE_FILE_POLL_INTERVAL = 0.25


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
    # The artifact directory is relative to the configured database path, even if the file is a symlink.
    web_state = Path(data["web_state"]).expanduser().absolute()
    notification_webhook = data.get("notification_webhook")
    if notification_webhook is not None:
        if not isinstance(notification_webhook, dict) or set(notification_webhook) != {"url", "console_url"}:
            raise ValueError("notification_webhook needs url and console_url")
        validate_notification_url(notification_webhook["url"])
        validate_notification_url(notification_webhook["console_url"], console=True)
    return instance_root, web_state, notification_webhook


def _source_jobs(web_store: Store, dispatch: DispatchStore | None = None) -> list[str]:
    """Discover jobs for a deterministic pass, including startup recovery."""
    triggered = {row.watch_id for row in web_store.wq.watch_jobs_with_pending_triggers().fetchall()}
    known = {row.id for row in dispatch.watches.q.registered_watches().fetchall()} if dispatch else set()
    return sorted(
        job_id for job_id, job in source_jobs(web_store).items() if job_id in known or needs_watch(job, triggered)
    )


def _wake_version(wake_file: Path) -> int:
    try:
        return wake_file.stat().st_mtime_ns
    except OSError:
        return 0


async def _sleep_or_wake(
    wake_file: Path, interval: float, before: int, ready: asyncio.Event,
    credentials_changed: Callable[[], bool] = lambda: False,
) -> None:
    """Honor signals during the preceding tick as well as while sleeping."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + interval
    while not ready.is_set() and _wake_version(wake_file) == before and not credentials_changed():
        remaining = deadline - loop.time()
        if remaining <= 0:
            return
        # Workers wake this wait directly; other processes still signal via the file.
        try:
            async with asyncio.timeout(min(_WAKE_FILE_POLL_INTERVAL, remaining)):
                await ready.wait()
        except TimeoutError:
            pass


def _register_applied_jobs(web_store: Store, instance_root: Path) -> None:
    for config, found in standing_targets(instance_root).values():
        web_store.register_bundle_job(
            config.id,
            found.target["attr"].get("title") or config.id,
            f"{TRACKER_BY_KIND[config.kind]}:{config.repo}",
            project=config.repo,
            forge=config.forgejo_url,
        )


def _maintain_directions(web_state: Path, instance_root: Path, stop: Event, *, once: bool) -> None:
    """One background sweep at a time, with a cooldown measured from completion."""
    while not stop.is_set():
        try:
            # Do not share the dispatch tick's SQLite connection or hold a transaction over Git.
            store = Store(web_state, seed_demo=False, migrate=False)
            with closing(store.db):
                for project in store.projects():
                    if stop.is_set():
                        return
                    try:
                        refresh_project_directions(store, project, instance_root)
                    except Exception:  # noqa: BLE001 - One project's optional advice must not stop the sweep.
                        _LOG.exception("Direction refresh failed for %s", project["name"])
        except Exception:  # noqa: BLE001 - Retry a failed sweep without taking down dispatch.
            _LOG.exception("Could not enumerate projects for direction refresh")
        if once or stop.wait(_DIRECTION_REFRESH_INTERVAL):
            return


def _reconcile(web_store: Store, instance_root: Path) -> None:
    for outcome in reconcile_projects(web_store, instance_root, fetch=True):
        if outcome.get("status") in ("installed", "error"):
            print(json.dumps({"reconcile": outcome}), flush=True)


def _maintain_projects(web_state: Path, instance_root: Path, stop: Event, wake: Callable[[], None]) -> None:
    """Keep network I/O off the dispatch loop, with at most one reconcile in flight."""
    while not stop.is_set():
        try:
            store = Store(web_state, seed_demo=False, migrate=False)
            with closing(store.db):
                _reconcile(store, instance_root)
        except Exception:  # noqa: BLE001 -- retry on the next interval, not at dispatch's expense.
            _LOG.exception("Project reconciliation failed")
        wake()
        stop.wait(_PROJECT_RECONCILE_INTERVAL)


async def _run(args: argparse.Namespace) -> int:
    instance_root, web_state, notification_webhook = _config(args.config)
    quota_interval = sample_interval(json.loads(args.config.read_text()))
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
        worktree_ttl = seconds(os.environ, "FIRESTORM_DONE_WORKTREE_TTL_SECONDS", 24 * 60 * 60)
        migrate = os.environ.get("FIRESTORM_SCHEMA_MANAGED") != "1"
        store = DispatchStore(instance_root / "dispatch.sqlite3", migrate=migrate)
        web_store = Store(web_state, seed_demo=False, migrate=migrate)
        runner_bin = os.environ.get("FIRESTORM_RUNNER_BIN")
        credentials_path = auth_path()
        make_manager = partial(
            ActivationManager,
            instance_root=instance_root,
            runner_command=[runner_bin] if runner_bin else ["bazel", "run", "//projects/firestorm:runner", "--"],
            artifact_root=web_store.artifact_root,
            workspace_root=repo_root,
            credentials_path=credentials_path,
        )
        manager = make_manager()
        timers = TimerService(store.db, instance_root)
        mailbox_host = MailboxHost(store.watches.mailbox, web_store, instance_root)
        repair_delivery = ReviewRepairDelivery(web_store, store.watches, instance_root)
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
        tanks = TankService(web_store, manager, instance_root, pi=os.environ.get("FIRESTORM_PI", "pi"))
        once_services: dict[str, WatchService] = {}
        webhooks = WebhookService(web_store, instance_root)
        scheduler = Scheduler(
            policy_source=lambda: (lambda row: (row["revision"], row["source"]))(web_store.instance_bundle()),
            record=lambda state, waiting: record_queue(store.watches, state, waiting),
        )
        loop = asyncio.get_running_loop()
        ready = asyncio.Event()
        wake = partial(loop.call_soon_threadsafe, ready.set)
        watches = (
            None
            if args.once
            else WatchDispatch(
                web_store,
                store,
                scheduler,
                partial(
                    make_worker_service, instance_root=instance_root, web_state=web_state, make_manager=make_manager
                ),
                wake=wake,
                credentials_path=credentials_path,
            )
        )
        advisor = Advisor(web_store)
        stop_maintenance = Event()
        background = [
            asyncio.create_task(
                asyncio.to_thread(_maintain_directions, web_state, instance_root, stop_maintenance, once=args.once)
            )
        ]
        if not args.once:
            background.append(
                asyncio.create_task(
                    asyncio.to_thread(_maintain_projects, web_state, instance_root, stop_maintenance, wake)
                )
            )
            background.append(
                asyncio.create_task(
                    asyncio.to_thread(
                        maintain_quota_samples,
                        web_state,
                        instance_root,
                        stop_maintenance,
                        interval=quota_interval,
                        pi=os.environ.get("FIRESTORM_PI", "pi"),
                    )
                )
            )
        try:
            print(json.dumps({"ready": "dispatch"}), flush=True)
            applied = None
            last_maintenance: float | None = None
            last_worktree_gc: float | None = None
            wake_file = instance_root / "dispatch.wake"
            while True:
                # This tick consumes the last signal. Anything arriving during it
                # stays set until the next tick, including before we start waiting.
                ready.clear()
                wake_version = _wake_version(wake_file)
                tanks.tick()
                now_mono = monotonic()
                if last_maintenance is None or now_mono - last_maintenance >= 3600.0:
                    store.maintenance()
                    last_maintenance = now_mono
                if args.once:
                    _reconcile(web_store, instance_root)
                seen = active_manifest(instance_root)
                if seen != applied:
                    _register_applied_jobs(web_store, instance_root)
                    timers.refresh()
                    applied = seen
                for outcome in timers.run_once(datetime.now(UTC)):
                    failed = "error" in outcome
                    print(json.dumps(outcome), file=sys.stderr if failed else sys.stdout, flush=True)
                    if failed and args.once:
                        return 1
                if watches is not None:
                    watches.refresh()
                    watch_services = watches.workers
                else:
                    failed = False
                    for job_id in _source_jobs(web_store, store):
                        service = once_services[job_id] = WatchService(
                            job_id,
                            store=store.watches,
                            web_store=web_store,
                            manager=manager,
                            instance_root=instance_root,
                            scheduler=scheduler,
                        )
                        if await sweep(service) is None:
                            failed = True
                    if failed:
                        return 1
                    watch_services = once_services
                try:
                    for outcome in webhooks.run_once():
                        failed = outcome["status"] == "failed"
                        print(json.dumps(outcome), file=sys.stderr if failed else sys.stdout, flush=True)
                        if failed and args.once:
                            return 1
                except sqlite3.Error as exc:
                    print(json.dumps({"ingress_error": type(exc).__name__}), file=sys.stderr, flush=True)
                    if args.once:
                        return 1
                if args.once or last_worktree_gc is None or now_mono - last_worktree_gc >= _WORKTREE_GC_INTERVAL:
                    try:
                        collected = await collect_worktrees(
                            web_store,
                            manager,
                            instance_root,
                            worktree_ttl,
                            exclude=watches.owned_jobs() if watches is not None else (),
                        )
                        if collected:
                            print(json.dumps({"worktree_gc": collected}), flush=True)
                    except Exception as exc:
                        print(json.dumps({"worktree_gc_error": str(exc)}), file=sys.stderr, flush=True)
                        if args.once:
                            return 1
                    finally:
                        last_worktree_gc = monotonic()
                try:
                    started = await watches.grant() if watches is not None else await scheduler.grant(once_services)
                    if started:
                        print(json.dumps({"admitted": started}), flush=True)
                except Exception as exc:
                    print(json.dumps({"scheduler_error": str(exc)}), file=sys.stderr, flush=True)
                    if args.once:
                        return 1
                else:
                    if not scheduler.fault:
                        now = datetime.now(UTC)
                        try:
                            advisor.run(
                                scheduler.policy,
                                scheduler.revision,
                                now,
                                partial(observe_slots, instance_root, web_store, watch_services, scheduler, now),
                            )
                        except Exception as exc:  # noqa: BLE001 -- advisory failures must not interrupt dispatch
                            print(json.dumps({"tuner_error": str(exc)[:300]}), file=sys.stderr, flush=True)
                if watches is not None:
                    watches.kick(datetime.now(UTC))
                try:
                    await repair_delivery.run_once()
                except Exception as exc:  # noqa: BLE001 -- an outbox failure must not stop other dispatch work
                    print(json.dumps({"pr_repair_delivery_error": str(exc)}), file=sys.stderr, flush=True)
                    if args.once:
                        return 1
                try:
                    await mailbox_host.run_once()
                except Exception as exc:
                    print(json.dumps({"mailbox_error": str(exc)}), file=sys.stderr, flush=True)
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
                assert watches is not None
                await _sleep_or_wake(wake_file, args.interval, wake_version, ready, watches.credentials_changed)
        finally:
            if not args.once:
                stop_maintenance.set()
            try:
                try:
                    # Keep the dispatch lock until in-flight reconciliation and watch
                    # work have stopped writing, even when the loop is shutting down.
                    await asyncio.gather(*background, tanks.close())
                finally:
                    if watches is not None:
                        await watches.close()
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
