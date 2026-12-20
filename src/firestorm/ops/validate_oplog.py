"""Check recorded Starlark decisions, resource leases, and historical Firestorm activity."""

from __future__ import annotations

import argparse
import json
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import closing
from dataclasses import asdict
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import Any

import starlark
from firestorm._queries import Queries as WebQueries
from firestorm._usage_queries import Queries as UsageQueries
from firestorm._watch_queries import Queries as WatchQueries
from firestorm._watch_web_queries import Queries as WatchWebQueries

from firestorm.connections import read_only
from firestorm.statechart import StateChart
from firestorm.watch.ci_triage import classify_ci_failure as triage_ci_failure
from firestorm.watch.hotspots import summarize_transitions
from firestorm.watch.worklist import TattleWorklist

_INFRA = (
    "transient",
    "flake",
    "trunk",
    "unrelated",
    "rbe",
    "buildbarn",
    "runner",
    "fetch",
    "timeout",
    "external",
    "passed",
)


def _iso(stamp: str) -> str:
    s = stamp.strip().replace(" ", "T")
    return s if ("+" in s or s.endswith("Z")) else f"{s}+00:00"


def _dur(start: str, end: str) -> float:
    return max(0.0, (datetime.fromisoformat(_iso(end)) - datetime.fromisoformat(_iso(start))).total_seconds())


def _span_row(chart: str, key: str, state: str, tier: str, start: str, end: str, dur: float = 0.0) -> dict[str, Any]:
    return {
        "chart": chart,
        "entity_key": key,
        "to_state": state,
        "tier": tier,
        "started_at": start,
        "ended_at": end,
        "duration_s": dur,
    }


def _observed_conformance(definitions: list[Any], traces: list[Any]) -> dict[str, Any]:
    definitions_by_key = {(row.chart, row.digest): row.definition_json for row in definitions}
    charts, checked = {}, set()
    illegal = []
    transitions: Counter[str] = Counter()
    for row in traces:
        if row.exit_kind == "function":
            continue  # A pure decision has no state-machine path to validate.
        key = (row.chart, row.digest)
        if key not in checked:
            checked.add(key)
            try:
                chart = StateChart.from_definition(definitions_by_key[key], row.chart)
                if chart.digest != row.digest:
                    raise ValueError("chart definition digest does not match trace")
                charts[key] = chart
            except (KeyError, TypeError, ValueError, starlark.StarlarkError) as exc:
                illegal.append(f"{row.chart}@{row.digest[:12]}: invalid recorded definition ({exc})")
        chart = charts.get(key)
        if chart is None:
            continue
        context = f"{row.watch_id}:{row.entity_key}@{row.revision[:12]} ({row.observed_at})"
        try:
            path = json.loads(row.path)
        except ValueError:
            path = None
        if not isinstance(path, list) or not path or not all(isinstance(state, str) for state in path):
            illegal.append(f"{context}: invalid recorded path")
            continue
        if path[0] not in chart.entries:
            illegal.append(f"{context}: {path[0]!r} is not a chart entry")
        for current, target in pairwise(path):
            transitions[row.chart] += 1
            if not chart.can_transition(current, target):
                illegal.append(f"{context}: transition {current!r} -> {target!r} is absent from the recorded chart")
    return {
        "observed_paths": sum(row.exit_kind != "function" for row in traces),
        "observed_transitions": dict(transitions),
        "illegal_transitions": illegal,
    }


def validate_instance(instance_root: Path, *, since: str = "2026-11-28T00:00:00+00:00") -> dict[str, Any]:
    mend_chart = StateChart.from_defs("mend_turn.star")
    with (
        closing(read_only(instance_root / "dispatch.sqlite3", database="dispatch")) as ddb,
        closing(
            read_only(
                instance_root / "state.sqlite3"
                if (instance_root / "state.sqlite3").is_file()
                else instance_root / "web.sqlite3",
                database="web",
            )
        ) as sdb,
    ):
        dq, wq, q, uq = WatchQueries(ddb), WatchWebQueries(sdb), WebQueries(sdb), UsageQueries(sdb)
        w_cases = dq.oplog_watch_cases(since=since).fetchall()
        m_cases = dq.oplog_mend_cases(since=since).fetchall()
        rebases = dq.oplog_watch_rebases(since=since).fetchall()
        tasks = dq.oplog_dispatch_tasks().fetchall()
        samples = dq.oplog_ledger_samples().fetchall()
        res_events = dq.oplog_resource_events().fetchall()
        live_acts = {r.activation_id for r in dq.oplog_running_activations().fetchall()}
        grades = wq.oplog_grade_commands(since=since[:19].replace("T", " ")).fetchall()
        repairs = {r.activation_id: r for r in wq.oplog_repair_submissions().fetchall()}
        consults = q.oplog_consultations().fetchall()
        costs = {r.activation_id: float(r.cost_usd) for r in uq.oplog_activation_costs().fetchall()}
        has_traces = dq.oplog_has_decision_traces().present
        definitions = dq.oplog_decision_definitions().fetchall() if has_traces else []
        traces = []
        if has_traces:
            scan = dq.oplog_decision_traces if dq.has_decision_trace_runs().present else dq.oplog_legacy_decision_traces
            traces = scan(since=since).fetchall()

    conformance = _observed_conformance(definitions, traces)
    inferred: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for case in w_cases:
        if case.started_at and case.finished_at:
            start, end = _iso(case.started_at), _iso(case.finished_at)
            inferred[case.watch_id].append(
                _span_row("review_turn", f"pr:{case.pr}", "review", "workhorse", start, end, _dur(start, end))
            )
    for case in m_cases:
        if case.started_at and case.finished_at:
            start, end = _iso(case.started_at), _iso(case.finished_at)
            state = "mender" if case.kind == "repair" else "rebase" if case.kind == "rebase" else "follow_up"
            tier = "fast" if case.kind == "rebase" else "workhorse"
            inferred[case.watch_id].append(
                _span_row("mend_turn", f"span:{case.span}", state, tier, start, end, _dur(start, end))
            )
    for rebase in rebases:
        if not rebase.activation_id:
            stamp = _iso(rebase.updated_at)
            inferred[rebase.watch_id].append(
                _span_row("mend_turn", f"span:{rebase.span}", "rebase", "classical", stamp, stamp)
            )

    held: dict[tuple[str, str, str], str] = {}
    double_acq = orphan_rel = 0
    for r in res_events:
        if r.action != "use":
            k = (r.activation_id, r.kind, r.resource)
            if r.action == "acquire":
                double_acq += int(k in held)
                held[k] = r.watch_id
            elif k in held:
                del held[k]
            else:
                orphan_rel += 1

    samp_idx: dict[tuple[str, str, str], list[tuple[str, int]]] = defaultdict(list)
    for s in samples:
        samp_idx[(s.watch_id, s.ref, s.name)].append((_iso(s.sampled_at), int(s.count or 0)))
    m_by_w, t_by_w = defaultdict(list), defaultdict(list)
    for m in m_cases:
        m_by_w[m.watch_id].append(m)
    for t in tasks:
        t_by_w[t.watch_id].append(t)

    stalls = []
    for g in grades:
        if (p := json.loads(g.payload)).get("grade") != "verified_wait":
            continue
        ts, job = _iso(g.created_at), g.job_id
        running = any(_iso(m.started_at) <= ts and (not m.finished_at or _iso(m.finished_at) > ts) for m in m_by_w[job])
        open_t = any(_iso(t.created_at) <= ts and (not t.closed_at or _iso(t.closed_at) > ts) for t in t_by_w[job])
        debt = sum(
            arr[i][1]
            for (w, _, _), arr in samp_idx.items()
            if w == job and (i := bisect_right(arr, (ts, 10**9)) - 1) >= 0 and arr[i][1] > 0
        )
        if not running and not open_t and debt > 0:
            stalls.append({"at": g.created_at, "job": job, "debt": debt, "summary": p.get("summary", "")[:140]})

    ci_fups = [m for m in m_cases if m.kind == "follow_up" and "ci_failing" in (m.needs or "")]
    false_infra = wasted_runs = 0
    wasted_usd = 0.0
    for m in ci_fups:
        rep = repairs.get(m.activation_id)
        txt = f"{rep.summary if rep else ''} {rep.root_cause if rep else ''} {m.detail or ''}"
        if (
            m.state == "updated"
            and triage_ci_failure([{"status": "failure", "description": txt}], txt).kind == "infra_transient"
        ):
            false_infra += 1
        if m.state == "no_change" and any(w in txt.lower() for w in _INFRA):
            wasted_runs += 1
            wasted_usd += costs.get(m.activation_id, 0.0)

    unauth_blocks = total_owner_blocks = 0
    eclipsed = []
    if (ledgers_dir := instance_root / "ledgers").is_dir():
        by_con = defaultdict(list)
        for c in consults:
            by_con[c.job_id].append(c)
        for plan in sorted(ledgers_dir.glob("*/plan.jsonl")):
            job = plan.parent.name
            for line in plan.read_text().splitlines():
                if line.strip() and (ev := json.loads(line)).get("event") == "blocked" and ev.get("awaits") == "owner":
                    total_owner_blocks += 1
                    it = ev.get("item") or ""
                    unauth_blocks += int(
                        not any(
                            it and (it in (c.blocked_scope or "") or f"plan:{it}" in (c.evidence_refs or ""))
                            for c in by_con[job]
                        )
                    )
            eclipsed.extend(
                {"job": job, "item": i.id, "uncovered": len(set(i.units) - set(i.closed_units))}
                for i in TattleWorklist(plan).items()
                if i.status == "review" and set(i.units) - set(i.closed_units)
            )

    hotspots = {wid: [asdict(h) for h in summarize_transitions(rows)] for wid, rows in sorted(inferred.items())}
    mend_history = [
        {**row, "entity_key": f"{watch_id}:{row['entity_key']}"}
        for watch_id, rows in inferred.items()
        for row in rows
        if row["chart"] == "mend_turn"
    ]
    mend_hotspots = {entry.state: asdict(entry) for entry in summarize_transitions(mend_history)}
    return {
        "since": since,
        "conformance": {
            "watch_cases": len(w_cases),
            "mend_cases": len(m_cases),
            "rebases": len(rebases),
            **conformance,
            "classical_rebases": sum(1 for r in rebases if r.state in ("published", "current") and not r.activation_id),
            "resolver_rebases": sum(1 for r in rebases if r.activation_id),
        },
        "leases": {
            "events": len(res_events),
            "double_acquires": double_acq,
            "orphan_releases": orphan_rel,
            "leaked": [list(k) for k in held if k[0] not in live_acts],
        },
        "defects": {
            "premature_victory_stalls_caught": stalls,
            "owner_blocks_total": total_owner_blocks,
            "unauthenticated_owner_blocks_caught": unauth_blocks,
            "partial_review_eclipsed_items": eclipsed,
            "ci_failing_followups": len(ci_fups),
            "ci_false_infra_on_code_fix": false_infra,
            "ci_transient_no_change_runs": wasted_runs,
            "ci_transient_wasted_usd": round(wasted_usd, 2),
        },
        "inferred_activation_hotspots": hotspots,
        "mend_turn_dot": mend_chart.dot(hotspots=mend_hotspots),
    }


def render_markdown(report: dict[str, Any]) -> str:
    c, l, d, fence = report["conformance"], report["leases"], report["defects"], "```"
    lines = [
        f"# Historical Oplog Validation Report (since `{report['since']}`)",
        "",
        "## 1. StateChart Trace Conformance & Lease Conservation",
        f"- **Observed chart paths:** `{c['observed_paths']}` paths with `{sum(c['observed_transitions'].values())}` transitions and `{len(c['illegal_transitions'])}` conformance errors",
        *[f"  - {error}" for error in c["illegal_transitions"][:12]],
        f"- **Historical activity:** `{c['watch_cases']}` reviews, `{c['mend_cases']}` repairs/follow-ups and `{c['rebases']}` rebases (`{c['classical_rebases']}` classical, `{c['resolver_rebases']}` resolver)",
        f"- **Resource lease audit (`{l['events']}` events):** `double_acquires={l['double_acquires']}`, `orphan_releases={l['orphan_releases']}`, `leaked_closed={len(l['leaked'])}`",
        "",
        "## 2. Historical Defect Checks",
        f"- **Premature-victory / consultation-shield stalls caught (`event=9923330` class):** `{len(d['premature_victory_stalls_caught'])}` zero-worker `verified_wait` grades with open debt",
        *(
            f"  - `{s['at']}` (`{s['job']}`, debt=`{s['debt']}`): {s['summary']}"
            for s in d["premature_victory_stalls_caught"][-8:]
        ),
        f"- **Unauthenticated `awaits: owner` blocks stripped (`#1736` class):** `{d['unauthenticated_owner_blocks_caught']} / {d['owner_blocks_total']}` lacked an owner consultation",
        f"- **Partial-PR `review` items with residual open rows unlocked (`#1742` class):** `{len(d['partial_review_eclipsed_items'])}`",
        *(
            f"  - `{e['job']}` item `{e['item']}`: `{e['uncovered']}` uncovered rows"
            for e in d["partial_review_eclipsed_items"][:6]
        ),
        f"- **Classical CI triage audit:** `{d['ci_failing_followups']}` `ci_failing` follow-ups; **`{d['ci_false_infra_on_code_fix']}` false-positive infra classifications on real code fixes**; `{d['ci_transient_no_change_runs']}` external/transient `no_change` LLM runs identified (`${d['ci_transient_wasted_usd']:.2f}` historical model spend)",
        "",
        "## 3. Historical Hotspots Inferred from Activation Records",
        *(
            f"- **`{w}`:** "
            + ", ".join(
                f"`{r['chart']}:{r['state']}` (visits={r['visits']}, p90={r['p90_s']}s, total={round(r['total_dwell_s'] / 3600, 2)}h, bounces={r['bounces']}, classical={r['classical_pct']}%)"
                for r in rows[:4]
            )
            for w, rows in report["inferred_activation_hotspots"].items()
            if rows
        ),
        "",
        "## 4. Mend Turn Graph with Inferred Historical Hotspots",
        fence + "dot",
        report["mend_turn_dot"].rstrip(),
        fence,
        "",
    ]
    return "\n".join(lines)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("instance_root", type=Path)
    p.add_argument("--since", default="2026-11-28T00:00:00+00:00")
    p.add_argument("--markdown", type=Path)
    args = p.parse_args()
    report = validate_instance(args.instance_root, since=args.since)
    if args.markdown:
        args.markdown.write_text(render_markdown(report))
    print(json.dumps({k: v for k, v in report.items() if k != "mend_turn_dot"}, indent=2))
    return 1 if report["conformance"]["illegal_transitions"] or report["leases"]["leaked"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
