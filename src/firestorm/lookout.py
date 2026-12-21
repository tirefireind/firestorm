"""Firestorm over MCP: what the dispatcher has been doing, and a way to tell it to look again.

Named for the post that watches for fires and raises the alarm. An agent working on
a pull request can ask why it has not been reviewed, read what the reviewer said and
did, and ask for a sweep when it has finished; an agent helping the owner can see
which sessions are running and what each is up to.

Mostly read-only. The one write is `trigger_sweep`, which is the same request the
console's "Sweep now" button and a forge webhook make: it asks, and the dispatcher
decides. Nothing here messages an agent, changes a verdict, or touches a branch.

Mounted at /mcp as streamable HTTP, stateless (each call stands alone; nothing to
lose across a console restart). It carries no authorization of its own: behind
firestorm.tirefireind.us every request has already passed arstotzka, and the proxy
names the caller in X-Auth-Username; on the LAN it is as open as the console is.
"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, closing
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from anyio import CapacityLimiter, to_thread
from firestorm._watch_queries import Queries as WatchQueries
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.responses import JSONResponse
from starlette.types import Receive, Scope, Send

from firestorm import storms
from firestorm.connections import read_only
from firestorm.mailbox_view import snapshot as mailbox_snapshot
from firestorm.mailbox_view import snapshots as mailbox_snapshots
from firestorm.plugins.forgejo import Forgejo, ForgejoError
from firestorm.plugins.saved import session_result_kind
from firestorm.session_transcript import legacy_mcp_page, native_mcp_page, native_slices
from firestorm.statechart import StateChart
from firestorm.store import watched
from firestorm.watch import commands, duty_records
from firestorm.watch.cases import read_agent_audit, read_efficacy, read_packet, read_queue, read_watch_status
from firestorm.watch.config import WatchConfig, resolve_credential
from firestorm.watch.hotspots import read_hotspots
from firestorm.watch.telemetry import read_telemetry

INSTRUCTIONS = """\
Firestorm runs agents: it reviews pull requests, and repairs tests that midden holds
a flake span for. It also reads chit's ready frontier. Use these tools to see what it
is doing.

- overview: storms and their projects, conversations, and for each watch its last sweep and how many pull requests,
  flake spans or chit tickets are in each turn; and the admission queue: what every source has
  offered and not yet started, highest class first, and why each waits. Start here.
- storm: inspect a storm by ID, including its project and current state, even before its first sweep.
- watch: one watch in full. A review watch: whose turn each pull request is and why,
  and its recent reviews. A mending watch: whose turn each flake span is and why, and
  its recent repairs. A frontier watch: chit's ready tickets in chit's own order, then
  those an operator holds or an unlocked charter withholds, with why.
- pull_request: a pull request's last observed turn, Firestorm review history and restack,
  plus its current Forgejo description, checks and reviews when the forge is reachable.
- flake_span: everything a mending watch knows about one flake span: its turn, and
  every repair Firestorm attempted, with the pull request each became, and every
  follow-up on that pull request: what it answered and whether it pushed.
- conversations: direct links, project, mode, and status for loose or attached conversations.
- sessions / session / transcript: runner sessions and their messages. A review's or a repair's session id
  is its activation id, as given by `watch`, `pull_request` and `flake_span`.
- consultations / consultation: structured owner questions, options, revisions, and answered decisions.
- efficacy / agent_audit: a storm's scorecard, prime duty/idle load, statechart hotspots, and per-agent resource leases.
- trigger_sweep: ask a watch to look now instead of at its next interval. Use it
  after you remove a `wip` label or push a fix. `retry` names the pull requests, or
  for a mending watch the flake spans, that Firestorm had given up on.

A turn is whose move it is. For a pull request: author, settling, reviewer,
director, or out_of_scope. A verdict counts only at the commit it names; a push puts a
pull request back in the reviewer's turn. For a flake span: mender, review (its repair
pull request waits on CI or a reviewer), author (someone holds the pull request with
a hold label), burnin (the repair merged; the span closes when trunk's burn-in
passes), settling, director, or out_of_scope. A change request, a conflict or red CI
at a repair pull request's head brings the mender back to its branch. Nothing here posts a review,
opens or closes a span, or messages an agent.
"""


def _repair(case: dict[str, Any]) -> dict[str, Any]:
    return {
        "span": case["span"],
        "label": case["label"],
        "kind": case["kind"],
        "branch": case["branch"],
        "trunk_sha": case["trunk_sha"],
        "head_sha": case["head_sha"] or None,
        "answering": case["needs"].split(",") if case["needs"] else [],
        "continues_session": case["session_root"] if case["session_root"] != case["activation_id"] else None,
        "attempt": case["attempt"],
        "state": case["state"],
        "pr": case["pr"],
        "pr_url": case["pr_url"],
        "started_at": case["started_at"],
        "finished_at": case["finished_at"],
        "detail": case["detail"],
        "session_id": case["activation_id"],
    }


def _clip(text: Any, limit: int) -> str:
    text = text if isinstance(text, str) else json.dumps(text, ensure_ascii=False)
    return text if len(text) <= limit else text[:limit] + f"… [{len(text) - limit} more characters]"


def _caller(ctx: Context | None) -> str:
    """Who asked, as the auth proxy named them; `lan` when nothing stood in front."""
    try:
        name = ctx.request_context.request.headers.get("x-auth-username", "") if ctx else ""
    except (AttributeError, LookupError, ValueError):
        name = ""
    return "".join(ch for ch in name if ch.isalnum() or ch in "-_.")[:40] or "lan"


def read_cross_storm_claims(path: Path | None, store: Any, *, watch_ids: set[str] | None = None) -> dict[str, Any]:
    """Active working branches and open task-slice claims across running storms, flagging collisions."""
    empty: dict[str, Any] = {"branches": [], "slices": [], "collisions": []}
    active = {
        r["id"]
        for r in store.jobs()
        if r.get("state") not in {storms.DONE, storms.STOPPED, storms.ARCHIVED}
        and (watch_ids is None or r["id"] in watch_ids)
    }
    if path is None or not path.is_file() or not active:
        return empty
    with closing(read_only(path, database="dispatch")) as db:
        try:
            q = WatchQueries(db)
            branch_rows = [r for r in q.all_dispatch_branches().fetchall() if r.watch_id in active]
            slice_rows = [r for r in q.all_open_task_slices().fetchall() if r.watch_id in active]
        except sqlite3.OperationalError:
            return empty
    by_branch: dict[str, set[str]] = {}
    by_item: dict[tuple[str, str], set[str]] = {}
    by_row: dict[tuple[str, str], set[str]] = {}
    for row in branch_rows:
        by_branch.setdefault(row.branch, set()).add(row.watch_id)
    for row in slice_rows:
        if row.item:
            by_item.setdefault((row.base_ref, row.item), set()).add(row.watch_id)
        if row.row_label:
            by_row.setdefault((row.base_ref, row.row_label), set()).add(row.watch_id)
    collisions = (
        [{"kind": "branch", "branch": b, "storms": sorted(o)} for b, o in sorted(by_branch.items()) if len(o) > 1]
        + [
            {"kind": "item", "base_ref": base, "item": it, "storms": sorted(o)}
            for (base, it), o in sorted(by_item.items())
            if len(o) > 1
        ]
        + [
            {"kind": "row", "base_ref": base, "row_label": rl, "storms": sorted(o)}
            for (base, rl), o in sorted(by_row.items())
            if len(o) > 1
        ]
    )
    return {
        "branches": [{"branch": b, "storms": sorted(o), "collision": len(o) > 1} for b, o in sorted(by_branch.items())],
        "slices": [asdict(r) for r in slice_rows],
        "collisions": collisions,
    }


def _forge_pull(config: WatchConfig, number: int, reader: Forgejo | None = None) -> dict[str, Any]:
    """Fetch the independently available parts of a PR using read-only Forgejo calls."""
    try:
        forge = reader
        if forge is None or (forge.base_url, forge.repo) != (config.forgejo_url.rstrip("/"), config.repo):
            token = resolve_credential(config.credential, os.environ)
            forge = Forgejo(config.forgejo_url, config.repo, token, timeout=3)
        pr = forge.pull(number)
    except (ForgejoError, ValueError, OSError, KeyError, TypeError):
        return {}
    result = {
        key: getattr(pr, key)
        for key in (
            "state",
            "merged",
            "mergeable",
            "wip",
            "title",
            "head_ref",
            "head_sha",
            "base_ref",
            "base_sha",
            "html_url",
        )
    }
    result["labels"] = list(pr.labels)
    result["body"] = pr.body[:12_000]
    try:
        state, contexts = forge.ci(pr.head_sha) if pr.head_sha else ("none", [])
        result["ci"] = {"state": state, "contexts": contexts[:32]}
    except (ForgejoError, ValueError, OSError, AttributeError):
        pass
    try:
        result["forge_reviews"] = [
            {
                "id": review.id,
                "user": review.user,
                "state": review.state,
                "commit_id": review.commit_id,
                "dismissed": review.dismissed,
                "at_head": review.commit_id == pr.head_sha,
                "body": review.body[:4_000],
            }
            for review in forge.reviews(number)
        ]
    except (ForgejoError, ValueError, KeyError, TypeError):
        pass
    return result


def _native_transcript_item(event: dict[str, Any], maximum: int) -> dict[str, Any]:
    kind = event["type"]
    item = {"seq": event["seq"], "at": event.get("recorded_at"), "kind": kind}
    if kind == "message_end":
        message = event["message"]
        content = message.get("content", "")
        parts = content if isinstance(content, list) else []
        text = (
            content
            if isinstance(content, str)
            else "".join(
                str(part.get("text", "")) for part in parts if isinstance(part, dict) and part.get("type") == "text"
            )
        )
        role = message.get("role")
        if role == "assistant":
            calls = [
                {"tool": part.get("name"), "arguments": _clip(part.get("arguments", {}), maximum)}
                for part in parts
                if isinstance(part, dict) and part.get("type") == "toolCall"
            ]
            item.update(kind="agent", text=_clip(text, maximum), tool_calls=calls)
            if message.get("stopReason") == "error":
                item["model_error"] = True
        elif role == "toolResult":
            item.update(
                kind="tool_result",
                tool=message.get("toolName"),
                failed=bool(message.get("isError")),
                output=_clip(text, maximum),
            )
        else:
            item.update(kind=role or kind, text=_clip(text, maximum))
    elif kind in {"activation_prompt", "owner_message", "firestorm_notice"}:
        item["text"] = _clip(event.get("message") or "", maximum)
    elif kind == "tool_execution_end":
        # Exported legacy events keep their original shape. Match the SQLite
        # transcript tool's first result block rather than omitting its output.
        result = event.get("result")
        content = result.get("content") if isinstance(result, dict) else None
        first = content[0] if isinstance(content, list) and content else None
        item.update(
            kind="tool_result",
            tool=event.get("toolName"),
            failed=bool(event.get("isError")),
            output=_clip((first.get("text") if isinstance(first, dict) else None) or "", maximum),
        )
    elif "summary" in event:
        item["summary"] = _clip(event["summary"], maximum)
    return item


def build_lookout(runtime: Callable[[], Any]) -> FastMCP:
    """The MCP server over the console's runtime. `runtime()` is read on every call,
    because the console binds its runtime at startup, after its routes exist."""
    mcp = FastMCP(
        "firestorm",
        instructions=INSTRUCTIONS,
        stateless_http=True,
        json_response=True,
        streamable_http_path="/mcp",
        # DNS-rebinding protection is for a local server acting with its user's
        # privileges. This one sits behind an authenticating proxy under its real
        # Host, which that check would reject.
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
    )

    # One mailbox scan at a time per Lookout. Each worker opens and closes its own
    # read-only Dispatch connection; the console Store stays on the event loop.
    mailbox_reads = CapacityLimiter(1)

    def watch_ids() -> list[str]:
        return [row["id"] for row in runtime().store.jobs() if watched(row["tracker"])]

    def watch_status(watch_id: str, cases: int = 20) -> dict[str, Any]:
        store = runtime().store
        row = store.job(watch_id)
        if not row or not watched(row["tracker"]) or store.conversation_for_job(watch_id):
            raise ValueError(f"no such watch: {watch_id}; watches are {watch_ids()}")
        path = runtime().driver_path
        status = read_watch_status(path, watch_id, limit=cases) if path else None
        if status is None:
            raise ValueError(f"watch {watch_id} has not swept yet")
        status["watch"].update(project=row["project"], project_forge=row["project_forge"])
        return status

    def session_row(session_id: str) -> dict[str, Any]:
        row = runtime().store.console_session(session_id)
        if row is None:
            raise ValueError(f"no such session: {session_id}")
        return row

    @mcp.tool()
    def conversations(project: str | None = None) -> list[dict[str, Any]]:
        """List interactive, investigation, and Apex conversations, optionally for one project."""
        return [
            {**row, "url": f"/conversations/{row['id']}"}
            for row in runtime().store.conversations()
            if project is None or row["project"] == project
        ]

    def storm_summary(row: dict[str, Any], mailbox: dict[str, Any] | None) -> dict[str, Any]:
        sessions = runtime().store.console_sessions(row["id"])
        return {
            **{key: row[key] for key in ("id", "title", "tracker", "state", "project", "project_forge")},
            "sessions": len(sessions),
            "running": sum(session["status"] == "running" for session in sessions),
            "mailbox": mailbox,
        }

    @mcp.tool()
    async def storm(job_id: str) -> dict[str, Any]:
        """Inspect a storm by its ID, including one waiting for its first dispatch."""
        store = runtime().store
        row = store.job(job_id)
        if not row or store.conversation_for_job(job_id):
            raise ValueError(f"no such storm: {job_id}")
        mailbox = await to_thread.run_sync(mailbox_snapshot, runtime().driver_path, job_id, limiter=mailbox_reads)
        result = storm_summary(row, mailbox)
        if goal := commands.job_goal(store, job_id):
            result.update(goal=goal, subgoals=commands.job_subgoals(store, job_id))
        return result

    @mcp.tool()
    async def overview() -> dict:
        """Every job Firestorm knows, with session counts; and for each watch, when and
        why it last swept, any error, its pull requests or flake spans per turn, and
        the reviews or repairs now running."""
        current = runtime()
        store = current.store
        rows = store.jobs()
        mailbox = await to_thread.run_sync(
            mailbox_snapshots, current.driver_path, [row["id"] for row in rows], limiter=mailbox_reads
        )
        jobs = []
        for row in rows:
            job = storm_summary(row, mailbox[row["id"]] if mailbox is not None else None)
            if watched(row["tracker"]):
                try:
                    status = watch_status(row["id"], cases=50)
                except ValueError as exc:
                    job["watch"] = {"error": str(exc)}
                else:

                    def by_turn(rows: list[dict]) -> dict[str, int]:
                        turns: dict[str, int] = {}
                        for item in rows:
                            turns[item["turn"]] = turns.get(item["turn"], 0) + 1
                        return turns

                    job["watch"] = {
                        "last_sweep_at": status["watch"]["last_sweep_at"],
                        "last_sweep_reason": status["watch"]["last_sweep_reason"],
                        "last_error": status["watch"]["last_error"],
                    }
                    if row["tracker"].startswith("chit:"):  # chit's frontier, read only
                        job["watch"].update(
                            tickets_by_turn=by_turn(status["tickets"]),
                            tree_sha=status["tickets"][0]["tree_sha"] if status["tickets"] else None,
                        )
                    elif not row["tracker"].startswith("forgejo:"):  # a repairing source
                        job["watch"].update(
                            flake_spans_by_turn=by_turn(status["spans"]),
                            repairs_running=[
                                {"span": case["span"], "label": case["label"], "session_id": case["activation_id"]}
                                for case in status["repairs"]
                                if case["state"] == "running"
                            ],
                        )
                    else:
                        job["watch"].update(
                            pull_requests_by_turn=by_turn(status["pulls"]),
                            reviews_running=[
                                {"pr": case["pr"], "session_id": case["activation_id"]}
                                for case in status["cases"]
                                if case["state"] == "running"
                            ],
                        )
            jobs.append(job)
        queue = read_queue(runtime().driver_path) if runtime().driver_path else None
        claims = read_cross_storm_claims(runtime().driver_path, store)
        result: dict[str, Any] = {
            "jobs": jobs,
            "conversations": conversations(),
            "admission": (
                {
                    key: queue[key]
                    for key in ("policy_revision", "fault", "slots", "compute", "slots_used", "compute_used", "at")
                }
                | {
                    **{key: queue[key] for key in ("activity", "resources") if key in queue},
                    "waiting": [
                        {
                            "job": row["job_id"],
                            "item": row["item"],
                            "class": row["request_class"],
                            "role": row["role"],
                            "waiting_since": row["waiting_since"],
                            "why": f"{row['reason']}; {row['held']}",
                        }
                        for row in queue["waiting"]
                    ],
                }
                if queue
                else None
            ),
        }
        if claims["branches"] or claims["slices"]:
            result["claims"] = claims
        return result

    @mcp.tool()
    def watch(watch_id: str, include_out_of_scope: bool = False, reviews: int = 20) -> dict:
        """One watch, as of its last sweep. A review watch: whose turn each open pull
        request is, why and since when, and its most recent reviews. A mending watch:
        the same for each flake span in effect on trunk, and its most recent repairs.
        A frontier watch: every ticket chit reads as ready, held or withheld, ranked
        in chit's order, and the commit of the ticket branch it was read at.
        Newest first, each with the session id to read it by. `reviews` is how many
        reviews or repairs, at most 100."""
        status = watch_status(watch_id, cases=max(1, min(reviews, 100)))
        store = runtime().store
        tracker = store.job(watch_id)["tracker"]
        if hotspots := (read_hotspots(runtime().driver_path, watch_id) if runtime().driver_path else None):
            status["watch"] = {**status["watch"], "hotspots": hotspots}
        if tracker.startswith("goal:"):
            pipeline = read_telemetry(runtime().driver_path, store, watch_id)
            claims = read_cross_storm_claims(runtime().driver_path, store)
            status["watch"] = {
                **status["watch"],
                "telemetry": pipeline["summary"] if pipeline else None,
                **({"claims": claims} if claims["branches"] or claims["slices"] else {}),
            }
        if tracker.startswith("chit:"):
            return {
                "watch": status["watch"],
                "tree_sha": status["tickets"][0]["tree_sha"] if status["tickets"] else None,
                "tickets": [
                    {
                        **{
                            key: item[key]
                            for key in (
                                "ticket",
                                "title",
                                "milestone",
                                "kind",
                                "status",
                                "turn",
                                "reason",
                                "unblocks",
                                "since",
                            )
                        },
                        "rank": item["rank"] + 1,
                    }
                    for item in status["tickets"]
                ],
            }
        if not tracker.startswith("forgejo:"):
            spans = [span for span in status["spans"] if include_out_of_scope or span["turn"] != "out_of_scope"]
            return {
                "watch": status["watch"],
                "flake_spans": [
                    {key: span[key] for key in ("span", "label", "open_sha", "turn", "reason", "since")}
                    for span in spans
                ],
                "out_of_scope": sum(span["turn"] == "out_of_scope" for span in status["spans"]),
                "repairs": [_repair(case) for case in status["repairs"]],
            }
        pulls = [pull for pull in status["pulls"] if include_out_of_scope or pull["turn"] != "out_of_scope"]
        return {
            "watch": status["watch"],
            "pull_requests": [
                {key: pull[key] for key in ("pr", "title", "head_sha", "turn", "reason", "since")} for pull in pulls
            ],
            "out_of_scope": sum(pull["turn"] == "out_of_scope" for pull in status["pulls"]),
            "reviews": [
                {
                    "pr": case["pr"],
                    "head_sha": case["head_sha"],
                    "attempt": case["attempt"],
                    "state": case["state"],
                    "verdict": case["verdict"],
                    "review_url": case["review_url"],
                    "started_at": case["started_at"],
                    "finished_at": case["finished_at"],
                    "detail": case["detail"],
                    "session_id": case["activation_id"],
                }
                for case in status["cases"]
            ],
        }

    @mcp.tool()
    async def pull_request(watch_id: str, number: int) -> dict[str, Any]:
        """Read the observed turn, Firestorm attempts, latest restack and current Forgejo PR."""
        if number < 1:
            raise ValueError("a pull request number is positive")
        current = runtime()
        path, store = current.driver_path, current.store
        if watch_id not in watch_ids():
            raise ValueError(f"no such watch: {watch_id}; watches are {watch_ids()}")
        status = read_watch_status(path, watch_id, limit=1) if path else None
        turn = next((pull for pull in status["pulls"] if pull["pr"] == number), None) if status else None
        try:
            config = commands.job_settings(store, watch_id, instance_root=path.parent if path else None)
        except ValueError:
            config = None
        peers = [watch_id]
        if config:
            for job in store.jobs():
                if job["id"] == watch_id or job["tracker"].partition(":")[2] != config.repo:
                    continue
                try:
                    peer = commands.job_settings(store, job["id"], instance_root=path.parent if path else None)
                except ValueError:
                    continue
                if peer.repo_key == config.repo_key:
                    peers.append(peer.id)
        cases, restack = [], None
        if path and path.is_file():
            with closing(read_only(path, database="dispatch")) as db:
                queries = WatchQueries(db)
                cases = [asdict(case) for case in queries.cases_for_pull(watch_id=watch_id, pr=number).fetchall()]
                restack = queries.latest_lookout_rebase(
                    pr=number, watch_ids=json.dumps(peers), repo_key=config.repo_key if config else ""
                )
        details = {}
        if config:
            reader = getattr(getattr(current, "ci_diagnostics", None), "forge", None)
            try:
                details = await asyncio.wait_for(asyncio.to_thread(_forge_pull, config, number, reader), timeout=10)
            except TimeoutError:
                pass
        return {
            "pr": number,
            "as_of": status["watch"]["last_sweep_at"] if status else None,
            "turn": ({key: turn[key] for key in ("title", "head_sha", "turn", "reason", "since")} if turn else None),
            "reviews": [
                {
                    "head_sha": case["head_sha"],
                    "attempt": case["attempt"],
                    "state": case["state"],
                    "verdict": case["verdict"],
                    "review_url": case["review_url"],
                    "started_at": case["started_at"],
                    "finished_at": case["finished_at"],
                    "detail": case["detail"],
                    "session_id": case["activation_id"],
                }
                for case in cases
            ],
            **({"rebase": {**asdict(restack), "patch_equivalent": bool(restack.patch_equivalent)}} if restack else {}),
            **details,
        }

    @mcp.tool()
    def flake_span(watch_id: str, span: int) -> dict:
        """Everything a mending watch knows about one flake span: its test label, its
        turn and the reason as of the last sweep, and every repair Firestorm attempted,
        oldest first, with what became of it, the pull request it opened and the
        session id. A span the last sweep did not see (closed since) has no turn."""
        status = watch_status(watch_id, cases=1)
        turn = next((item for item in status["spans"] if item["span"] == span), None)
        with closing(read_only(runtime().driver_path, database="dispatch")) as db:
            cases = [
                asdict(case) for case in WatchQueries(db).mend_cases_for_span(watch_id=watch_id, span=span).fetchall()
            ]
        return {
            "span": span,
            "as_of": status["watch"]["last_sweep_at"],
            "turn": ({key: turn[key] for key in ("label", "open_sha", "turn", "reason", "since")} if turn else None),
            "repairs": [_repair(case) for case in cases],
        }

    @mcp.tool()
    def sessions(job_id: str, status: str = "running", limit: int = 30) -> list[dict]:
        """A job's agent sessions, newest first. `status` is running, archived, unknown
        or all. Each has its role, what it was asked to do, and what it is doing now."""
        if status not in {"running", "archived", "unknown", "all"}:
            raise ValueError("status is running, archived, unknown or all")
        store = runtime().store
        if store.job(job_id) is None:
            raise ValueError(f"no such job: {job_id}")
        rows = [row for row in store.console_sessions_with_activity(job_id) if status in ("all", row["status"])]
        rows.sort(key=lambda row: row["started_at"], reverse=True)
        return [
            {
                "session_id": row["id"],
                "role": row["session_class"],
                "task": row["tasking"],
                "task_ref": row["task_ref"],
                "status": row["status"],
                "started_at": row["started_at"],
                "ended_at": row["ended_at"],
                "activity": row["activity"]["label"],
                "last_event": row["last_event_seq"],
                "needs_attention": row["attention_count"],
            }
            for row in rows[: max(1, min(limit, 100))]
        ]

    @mcp.tool()
    def session(session_id: str) -> dict:
        """One agent session: its role and task, status, what it produced (for a
        reviewer, the full review it handed in), what it has spent, and for a review
        the workflow and persona revisions it was launched with."""
        store = runtime().store
        row = session_row(session_id)
        spent = store.uq.activation_spend(activation_id=session_id)
        root = store.envelopes.active_root(session_id)
        session_class = row["session_class"]
        try:
            result = store.activation_result(session_id, session_class)
        except ValueError:
            result = None
        result_kind = session_result_kind(session_class)
        review = store.pr_review_for_activation(session_id) if result_kind == "review" else None
        repair = store.repair_for_activation(session_id) if result_kind == "repair" else None
        path = runtime().driver_path
        packet = read_packet(path, session_id) if path else None
        return {
            "session_id": row["id"],
            "job_id": row["job_id"],
            "role": session_class,
            "task": row["tasking"],
            "task_ref": row["task_ref"],
            "status": row["status"],
            "started_at": row["started_at"],
            "ended_at": row["ended_at"],
            "result": result,
            "review": (
                {
                    key: review[key]
                    for key in ("pr", "head_sha", "verdict", "summary", "body", "checks", "ci_unrelated", "created_at")
                }
                if review
                else None
            ),
            "repair": (
                {
                    key: repair[key]
                    for key in ("span", "outcome", "pr", "summary", "root_cause", "evidence", "created_at")
                }
                if repair
                else None
            ),
            "spent": asdict(spent),
            "plan_envelope": store.envelopes.usage(root) if root else None,
            # The workflow revision that started it: which graph, which prompt, which model.
            "launched_with": (
                {
                    "graph_revision": packet["graph_revision"],
                    "persona_revision": packet["actor_profile_revision"],
                    "actor": {key: packet["actor"][key] for key in ("provider", "model", "thinking")},
                }
                if packet
                else None
            ),
        }

    @mcp.tool()
    async def transcript(session_id: str, after: int | str | None = 0, limit: int = 30, max_chars: int = 1200) -> dict:
        """Messages and tool calls/results, oldest first. Null `after` reads the latest page.
        Pass `next_after` back as `after` to continue. Text is clipped to `max_chars` per item."""
        session_row(session_id)
        limit, max_chars = max(1, min(limit, 100)), max(100, min(max_chars, 20000))
        current = runtime()
        store = current.store
        if prepare := getattr(current, "prepare_transcript", None):
            prepare([session_id])
        slices = native_slices(store, [session_id])
        exported = bool(slices and slices[0].harness == "legacy")
        if slices and not exported:
            slice_ = slices[0]
            page = await asyncio.to_thread(native_mcp_page, slice_, after, limit)
            items = [_native_transcript_item(event, max_chars) for event in page["items"]]
            return {
                "session_id": session_id,
                "items": items,
                "more": page["more"],
                "next_after": slice_.key(page["after"]),
            }
        latest = after is None
        native_items = []
        if exported:
            sqlite_after, native_items = await asyncio.to_thread(legacy_mcp_page, slices[0], after, limit + 1)
        elif after is None:
            sqlite_after = 0
        elif isinstance(after, int):
            sqlite_after = max(after, 0)
        else:
            raise ValueError("a legacy transcript requires an integer cursor")
        if latest:
            sqlite_after = store.recent_transcript_cursor(session_id, limit, operations_only=exported)
        # Bodies run to megabytes (a tool's output, a whole conversation): the query cuts them.
        rows = [
            asdict(row)
            for row in store.q.transcript_items(
                max_chars=max_chars + 1, session_id=session_id, after=sqlite_after, operations_only=int(exported)
            )
            .limit(limit + 1)
            .fetchall()
        ]
        items = []
        for row in rows:
            item: dict[str, Any] = {"seq": row["seq"], "at": row["created_at"], "kind": row["kind"]}
            if row["kind"] in ("activation_prompt", "owner_message", "firestorm_notice"):
                item["text"] = _clip(row["prompt"] or "", max_chars)
            elif row["kind"] == "message_end":
                content = row["content"] or ""
                try:
                    parsed = json.loads(content)
                except ValueError:
                    parsed = content
                parts = parsed if isinstance(parsed, list) else []
                text = (
                    parsed
                    if isinstance(parsed, str)
                    else "".join(part.get("text", "") for part in parts if part.get("type") == "text")
                )
                calls = [
                    {"tool": part.get("name"), "arguments": _clip(part.get("arguments", {}), max_chars)}
                    for part in parts
                    if part.get("type") == "toolCall"
                ]
                item.update(kind="agent", text=_clip(text, max_chars), tool_calls=calls)
                if row["stop"] == "error":
                    item["model_error"] = True
            elif row["kind"] == "tool_execution_end":
                item.update(
                    kind="tool_result",
                    tool=row["tool"],
                    failed=bool(row["failed"]),
                    output=_clip(row["output"] or "", max_chars),
                )
            else:
                item.update({key: row[key] for key in ("verdict", "outcome", "summary") if row[key] is not None})
            items.append(item)
        ordered = [((item["seq"], 0), item) for item in items]
        ordered.extend((key, _native_transcript_item(event, max_chars)) for key, event in native_items)
        ordered.sort(key=lambda pair: pair[0])
        selected = ordered[-limit:] if latest else ordered[:limit]
        return {
            "session_id": session_id,
            "items": [item for _, item in selected],
            "more": not latest and len(ordered) > limit,
            "next_after": selected[-1][1]["seq"] if selected else (after if after is not None else 0),
        }

    @mcp.tool()
    def consultations(
        job_id: str | None = None, state: str | None = None, limit: int = 20, *,
        parent_job_id: str | None = None, subtree: bool = False, include_discussing: bool = False,
    ) -> list[dict]:
        """List consultations, newest first. A parent filter lists its delegates' open questions.

        subtree includes indirect descendants; include_discussing also shows current discussions.
        """
        store = runtime().store
        if job_id is not None and store.job(job_id) is None:
            raise ValueError(f"no such job: {job_id}")
        return store.list_consultations(
            job_id=job_id, state=state, limit=limit, parent_job_id=parent_job_id,
            subtree=subtree, include_discussing=include_discussing,
        )

    @mcp.tool()
    def consultation(consultation_id: str) -> dict:
        """Read one consultation in full, including its options, decision, and message history."""
        found = runtime().store.consultation_detail(consultation_id)
        if found is None:
            raise ValueError(f"no such consultation: {consultation_id}")
        return found

    @mcp.tool()
    def efficacy(job_id: str, window_hours: int = 24) -> dict:
        """Read a job's efficacy scorecard, prime duty/decision load, and retroactive statechart hotspots."""
        current = runtime()
        store, path = current.store, current.driver_path
        if store.job(job_id) is None:
            raise ValueError(f"no such job: {job_id}")
        now = datetime.now(timezone.utc)
        hours = max(1, min(window_hours, 720))
        since = now - timedelta(hours=hours)
        hotspots = (read_hotspots(path, job_id, since=since, now=now) or []) if path else []
        mend_hot = {h["state"]: h for h in hotspots if h["chart"] == "mend_turn"}
        duty = duty_records.read(path, store, job_id, since, now)["rollup"] if path else None
        timing = read_telemetry(path, store, job_id, now=now) if path else None
        return {
            "job_id": job_id,
            "window_hours": hours,
            "efficacy": read_efficacy(path, job_id) if path else None,
            "prime_duty": duty,
            "hotspots": hotspots,
            "statechart_dot": StateChart.from_defs("mend_turn.star").dot(hotspots=mend_hot),
            "task_telemetry": timing["summary"] if timing else None,
        }

    @mcp.tool()
    def agent_audit(watch_id: str, agent_id: str) -> dict:
        """Read every resource lease and Tattle ledger line recorded under one agent identity."""
        path = runtime().driver_path
        if not path or watch_id not in watch_ids():
            raise ValueError(f"no such watch: {watch_id}")
        found = read_agent_audit(path, watch_id, agent_id)
        if found is None:
            raise ValueError(f"no audit record for {agent_id} in {watch_id}")
        return found

    @mcp.tool()
    def trigger_sweep(watch_id: str, reason: str, ctx: Context, retry: list[int] | None = None) -> dict:
        """Ask a watch to look now. The dispatcher sweeps within a few seconds and decides
        for itself what to start; requests made before it does are one sweep. Say why
        in `reason`. `retry` names pull requests whose review Firestorm had given up on
        (no verdict, repeated failure, or a held verdict), or for a mending watch the
        flake spans whose repair it had given up on (nothing to repair, or repeated
        failure), so they are tried again. It does not re-review a pull request that
        has a posted verdict, or repair a span whose pull request is open."""
        if watch_id not in watch_ids():
            raise ValueError(f"no such watch: {watch_id}; watches are {watch_ids()}")
        result = runtime().store.submit_watch_trigger(
            watch_id, source=f"mcp:{_caller(ctx)}", reason=reason[:300], retry=retry or []
        )
        return {"requested": True, **result}

    return mcp


class Lookout:
    """The console's /mcp endpoint. A fresh server is built each time the console
    starts, because its session manager can be run only once."""

    def __init__(self, runtime: Callable[[], Any]) -> None:
        self.runtime = runtime
        self.inner: Any = None

    @asynccontextmanager
    async def running(self) -> AsyncIterator[None]:
        server = build_lookout(self.runtime)
        inner = server.streamable_http_app()
        async with server.session_manager.run():
            self.inner = inner
            try:
                yield
            finally:
                self.inner = None

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.inner is None:
            await JSONResponse({"error": "the console is starting"}, status_code=503)(scope, receive, send)
            return
        await self.inner(scope, receive, send)
