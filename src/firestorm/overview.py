"""Bounded, dependency-ordered view of a Tattle campaign queue."""

from __future__ import annotations

import heapq
import json
import shutil
import subprocess
from collections import Counter, defaultdict
from functools import lru_cache
from typing import Any

from firestorm.plugins.agent import session_display


def task_queue(
    snapshot: dict[str, Any], *, allowlist: set[str] | None = None, sessions: list[dict[str, Any]], limit: int = 20
) -> dict[str, Any]:
    all_items = {item["id"]: item for item in snapshot["items"]}
    queued = {
        ref: item
        for ref, item in all_items.items()
        if item["status"] != "integrated" and (allowlist is None or ref in allowlist)
    }
    following: dict[str, list[str]] = defaultdict(list)
    indegree = {ref: 0 for ref in queued}
    for ref, item in queued.items():
        for dependency in item.get("depends", []):
            if dependency in queued:
                following[dependency].append(ref)
                indegree[ref] += 1

    def rank(ref: str) -> tuple[int, str]:
        return (queued[ref].get("firstSeq", 0), ref)

    ready = [rank(ref) for ref, count in indegree.items() if count == 0]
    heapq.heapify(ready)
    ordered: list[str] = []
    while ready:
        _, ref = heapq.heappop(ready)
        ordered.append(ref)
        for successor in following[ref]:
            indegree[successor] -= 1
            if indegree[successor] == 0:
                heapq.heappush(ready, rank(successor))
    # A malformed dependency cycle should remain visible rather than vanish.
    ordered.extend(sorted((ref for ref, count in indegree.items() if count), key=rank))

    # Kahn's residual also contains tasks downstream of a cycle. Identify
    # actual cycle members with strongly connected components.
    visited: set[str] = set()
    finish_order: list[str] = []
    for start in queued:
        stack = [(start, False)]
        while stack:
            ref, finishing = stack.pop()
            if finishing:
                finish_order.append(ref)
            elif ref not in visited:
                visited.add(ref)
                stack.append((ref, True))
                stack.extend(
                    (dep, False) for dep in queued[ref].get("depends", []) if dep in queued and dep not in visited
                )
    cycle_members: set[str] = set()
    assigned: set[str] = set()
    for start in reversed(finish_order):
        if start in assigned:
            continue
        component: set[str] = set()
        stack = [start]
        while stack:
            ref = stack.pop()
            if ref in assigned:
                continue
            assigned.add(ref)
            component.add(ref)
            stack.extend(successor for successor in following[ref] if successor not in assigned)
        if len(component) > 1 or start in queued[start].get("depends", []):
            cycle_members.update(component)

    live_sessions = {
        session["task_ref"]: session["id"]
        for session in sessions
        if session_display(session["session_class"]).links_task and session["status"] != "archived"
    }
    # A plan item is held by an agent: its live session is the one that agent runs in now.
    by_agent = {
        name: session["id"]
        for session in sorted(sessions, key=lambda s: str(s.get("started_at")))
        if session["status"] != "archived"
        for name in (session.get("agent_id"), session.get("agent_name"))
        if name
    }
    rows = []
    for ref in ordered[:limit]:
        item = queued[ref]
        block = item.get("block") or {}
        dependencies = [
            {"id": dep, "status": all_items.get(dep, {}).get("status", "missing")}
            for dep in item.get("depends", [])
            if all_items.get(dep, {}).get("status") != "integrated"
        ]
        rows.append(
            {
                "id": ref,
                "status": item["status"],
                "blocker": block.get("blocker", ""),
                "awaits": block.get("awaits", ""),
                "next": block.get("next", ""),
                "dependencies": dependencies,
                "holder": item.get("holder", ""),
                "session_id": live_sessions.get(ref) or by_agent.get(item.get("holder") or ""),
                "cycle": ref in cycle_members,
            }
        )
    visible = {row["id"] for row in rows}
    edges = sum(dep["id"] in visible for row in rows for dep in row["dependencies"])
    return {
        "cursor": snapshot["cursor"],
        "items": rows,
        "total": len(queued),
        "scoped": allowlist is not None,
        "edges": edges,
        "counts": dict(Counter(item["status"] for item in queued.values())),
    }


def _task_label(ref: str) -> str:
    return "\n".join(ref[index : index + 29] for index in range(0, len(ref), 29))


@lru_cache(maxsize=32)
def _layout(dot_source: str) -> str | None:
    executable = shutil.which("dot")
    if executable is None:
        return None
    try:
        result = subprocess.run(
            [executable, "-Tsvg"], input=dot_source, capture_output=True, text=True, timeout=10, check=False
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode or "<svg" not in result.stdout:
        return None
    return result.stdout[result.stdout.index("<svg") :]


def render_task_graph(queue: dict[str, Any]) -> str | None:
    """Let Graphviz place the visible Tattle dependency subgraph."""
    lines = [
        "digraph task_queue {",
        '  graph [rankdir=LR, bgcolor="transparent", pad="0.15", nodesep="0.20", ranksep="0.50", splines="polyline", outputorder="edgesfirst"];',
        '  node [shape=box, style="rounded,filled", fontname="sans-serif", fontsize=11, margin="0.22,0.15", penwidth=1.6];',
        '  edge [color="#777777", arrowsize=0.65, penwidth=1.35];',
    ]
    positions = {item["id"]: index for index, item in enumerate(queue["items"])}
    for index, item in enumerate(queue["items"]):
        status = item["status"]
        waiting = f" · awaits {item['awaits']}" if item["awaits"] else ""
        label = f"{_task_label(item['id'])}\n{status}{waiting}"
        colors = {
            "blocked": ("#fff2d6", "#a9431b"),
            "claimed": ("#e8f0f5", "#2b6380"),
            "ready": ("#f5f9ef", "#657817"),
            "waiting": ("#f2f2f2", "#777777"),
        }
        fill, stroke = colors.get(status, ("#ffffff", "#777777"))
        lines.append(
            f'  task_{index} [id="task_{index}", class="task-node", label={json.dumps(label)}, '
            f'fillcolor="{fill}", color="{stroke}", fontcolor="#222222"];'
        )
    for item in queue["items"]:
        target = positions[item["id"]]
        for dependency in item["dependencies"]:
            if dependency["id"] in positions:
                lines.append(f"  task_{positions[dependency['id']]} -> task_{target};")
    lines.append("}")
    return _layout("\n".join(lines))


def sparkline(values: list[int], width: int = 96, height: int = 20) -> str:
    """A ledger's counts over its samples as a small inline SVG line; empty without two samples."""
    if len(values) < 2:
        return ""
    low, high = min(values), max(values)
    span = (high - low) or 1
    step = width / (len(values) - 1)
    points = " ".join(
        f"{index * step:.1f},{height - 2 - (value - low) / span * (height - 4):.1f}"
        for index, value in enumerate(values)
    )
    return (
        f'<svg class="sparkline" width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
        f'role="img" aria-label="from {values[0]} to {values[-1]}"><polyline fill="none" '
        f'stroke="currentColor" stroke-width="1.5" points="{points}"/></svg>'
    )
