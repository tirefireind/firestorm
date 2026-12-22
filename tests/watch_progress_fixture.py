"""Produce watch response tapes from the real stores for the Pi smoke test."""

import json
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.forgejo import parse_pull
from firestorm.pr_events import location, revision
from firestorm.store import Store, legacy_session_fields
from firestorm.watch.briefings import BriefingQuery, read_briefing

PROJECT = "arrdem/source"
FORGE = "https://forge.test"
BASE = "arrdem/firestorm-review"
JOB = "source-review"
PR = 1139
OLD_HEAD = "a" * 40
NEW_HEAD = "b" * 40
MERGE_SHA = "c" * 40
NOW = datetime(2026, 12, 16, tzinfo=UTC)


def response_tape(store: Store, dispatch: DispatchStore, path: Path) -> dict:
    scope = {"project": PROJECT, "repo": PROJECT, "forge": FORGE, "base_ref": BASE}
    queries = {
        "normal": scope,
        "pushes": {**scope, "pr": PR, "include_pushes": True},
        "merge": {**scope, "pr": PR, "mode": "outcome_only"},
    }
    pages = {key: {} for key in queries}

    def poll(stage: str, *, arm: bool = False) -> None:
        for name, scope in queries.items():
            history = pages[name]
            if not arm and history and next(reversed(history.values()))["done"]:
                continue
            query = {k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in scope.items()}
            if not arm:
                query["cursor"] = next(reversed(history.values()))["cursor"]
            history[stage] = read_briefing(store, path, BriefingQuery.parse(query))

    def pull(head: str, *, number: int = PR, **extra):
        return parse_pull(
            {
                "number": number,
                "head": {"sha": head, "ref": "change", "repo": {"full_name": PROJECT}},
                "base": {"sha": "d" * 40, "ref": BASE, "repo": {"full_name": PROJECT}},
                **extra,
            }
        )

    def fact(source: str, key: str, **detail) -> None:
        with dispatch.db:
            dispatch.watches.record_pr_feed_fact(
                JOB,
                PR,
                NOW,
                source,
                key,
                {**location(FORGE, PROJECT, PR), **revision(pull(NEW_HEAD)), **detail},
            )

    def merge(sha: str | None, *, number: int = PR) -> None:
        store.topics.pr_merged(
            FORGE,
            PROJECT,
            pull(
                NEW_HEAD,
                number=number,
                state="closed",
                merged=True,
                merge_commit_sha=sha,
            ),
            NOW,
            watch_id=JOB,
        )

    store.register_bundle_job(JOB, JOB, f"forgejo:{PROJECT}", project=PROJECT, forge=FORGE)
    dispatch.watches.ensure(JOB)
    dispatch.watches.observe_pr_heads(JOB, FORGE, PROJECT, [pull(OLD_HEAD), pull(OLD_HEAD, number=PR + 1)], NOW)
    merge(MERGE_SHA, number=PR + 2)
    poll("arm", arm=True)

    fact(
        "review_result",
        "stale",
        outcome="stale",
        verdict="approve",
        action_required=False,
        current_revision={"head_sha": NEW_HEAD},
    )
    fact("review_result", "posted", outcome="posted", verdict="approve", action_required=False)
    fact("review_result", "ci", outcome="awaiting_ci", action_required=False)
    fact("classical_rebase", "attempt", outcome="running", new_head_sha=NEW_HEAD)
    fact("classical_rebase", "no-op", outcome="noop", new_head_sha=OLD_HEAD)
    fact("review_merge", "old-attempt", outcome="merged", merge_commit_sha=MERGE_SHA)
    fact(
        "pr_action_required", "not-a-blocker", outcome="blocked", action_required="true", reason={"code": "stack_guard"}
    )
    poll("routine")

    for _ in range(2):
        dispatch.watches.observe_pr_heads(JOB, FORGE, PROJECT, [pull(NEW_HEAD), pull(NEW_HEAD, number=PR + 1)], NOW)
    poll("push")

    for _ in range(2):
        fact(
            "pr_action_required",
            "stack-guard",
            outcome="blocked",
            action_required=True,
            reason={"code": "stack_guard", "blocking_prs": [PR + 3]},
        )
    fact("review_result", "same-revision", outcome="posted", verdict="request_changes", action_required=False)
    poll("blocker")
    poll("quiet")

    merge(None)
    merge("0" * 40, number=PR + 3)
    poll("unverified")
    merge(MERGE_SHA, number=PR + 1)
    poll("other_merge")
    merge(MERGE_SHA)
    poll("merge")
    poll("rearm", arm=True)
    poll("history")
    return {name: {"filters": queries[name], "pages": history} for name, history in pages.items()}


def completion_frames(store: Store) -> dict:
    sid = "watch-completion"
    store.register_activation(
        activation_id=sid,
        job_id=JOB,
        role="supervisor",
        task_ref=f"goal:{JOB}",
        tasking="Watch fixture",
    )
    def frame() -> dict:
        # The Pi watcher receives WebSocket payloads, not internal console rows.
        return {"sessions": [legacy_session_fields(row) for row in store.console_sessions_with_activity(JOB)]}

    store.append_runner_event(sid, {"activation_id": sid, "sequence": 1, "type": "agent_start"})
    active = frame()
    store.append_runner_event(sid, {"activation_id": sid, "sequence": 2, "type": "agent_settled"})
    store.record_hibernation(sid, reason="HEAD is detached")
    return {"active": active, "blocked_idle": frame()}


def main() -> None:
    with TemporaryDirectory() as directory:
        path = Path(directory) / "dispatcher.sqlite3"
        store = Store(Path(directory) / "web.sqlite3")
        dispatch = DispatchStore(path)
        try:
            print(
                json.dumps({"briefings": response_tape(store, dispatch, path), "completion": completion_frames(store)})
            )
        finally:
            dispatch.db.close()
            store.db.close()


if __name__ == "__main__":
    main()
