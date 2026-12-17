"""What a flow's page leads with: the goal it works toward, how much of the machine it holds and spends,
and which of its tracked ledgers measure that goal (the ones on its working refs, not trunk's mirrors)."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from firestorm.bundles.binding import applied_job_settings, standing_targets
from firestorm.watch.config import validate_source
from firestorm.workflow import OrchestrationWorkflow


def flow_summary(
    store: Any,
    job_id: str,
    sessions: list[dict[str, Any]],
    *,
    now: datetime | None = None,
    instance_root: Path | None = None,
) -> dict[str, Any]:
    if row := store.storm_configuration(job_id):
        configs = [applied_job_settings(instance_root, validate_source(job_id, row["kind"], row["options"]))]
        goal = configs[0].goal or (store.job(job_id) or {}).get("title", "")
    elif graph := store.current_graph_bundle(job_id):
        workflow = OrchestrationWorkflow()
        workflow.load(source=graph["source"], personas=graph["personas"])
        configs = [
            applied_job_settings(instance_root, replace(entry["settings"], id=job_id))
            for entry in workflow.sources.values()
        ]
        goal = next((config.goal for config in configs if getattr(config, "goal", "")), "") or workflow.objective
    else:
        # A standing applied watch has no legacy graph revision or storm invocation.
        standing = standing_targets(instance_root).get(job_id) if instance_root else None
        configs = [standing[0]] if standing else []
        goal = standing[0].goal if standing else ""
    since = ((now or datetime.now(timezone.utc)) - timedelta(hours=24)).isoformat()
    usage = [row for row in store.usage_credits(since) if row["job_id"] == job_id]
    pressure = [row for row in store.backpressure(since) if row["job_id"] == job_id]
    return {
        "goal": goal,
        "trusted_refs": sorted({config.trusted_ref for config in configs}) or ["trunk"],
        "slots": sum(config.slots for config in configs) or None,
        "live": sum(session["status"] in ("running", "unknown") for session in sessions),
        "credits": round(sum(row["credits"] or 0 for row in usage)),
        "calls": sum(row["calls"] or 0 for row in usage),
        "retries": sum(row["retries"] for row in pressure),
        "backoff_s": round(sum(row["backoff_ms"] for row in pressure) / 1000),
    }


def working_refs(ledgers: dict[str, Any] | None, trusted_refs: list[str]) -> tuple[list[str], list[str]]:
    """The refs a flow's tracked ledgers sit on, split into its working refs and the trusted ones that
    mirror them. A flow that tracks only trusted refs leads with those."""
    refs = list(
        dict.fromkeys(
            row["ref"]
            for row in (ledgers or {}).get("tracked", [])
            if row["state"] == "tracked" or row.get("completed")
        )
    )
    working = [ref for ref in refs if ref not in trusted_refs]
    return (working, [ref for ref in refs if ref in trusted_refs]) if working else (refs, [])
