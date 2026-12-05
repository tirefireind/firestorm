<img src="src/firestorm/static/logo.svg" alt="firestorm" width="72" align="right">

# Firestorm

Firestorm is TireFire's watch-driven orchestration runtime and web console for autonomous and interactive Pi agent sessions.

## Architecture

- **Starlark Bundles & Minion Rules (`Stormfile`, `defs/minions.star`, `defs/policy.star`).** Stormfiles declare repositories, mounts, forge identities, versioned `storm.actor` bundles (`terra` / `neon` / `sol` / `carbon` cost tiers), and composable `storm.rule` targets (`rebase_minion`, `review_minion`, `mend_minion`, `watchdog_minion`, `prime`) with zero inline SQL (`anosqlc` throughout). See [`docs/storms.md`](docs/storms.md), [`docs/starlark-dsls.md`](../../docs/starlark-dsls.md), and [`docs/watches.md`](docs/watches.md).
- **Trampolined Turn Machines & AST Abstract Interpretation (`defs/review_turn.star`, `defs/mend_turn.star`, `src/firestorm/charts/consultation.star`).** State machines are authored as ordinary Starlark functions (`def <state>(...):`) that return the next state function to a bounded trampoline or settle via `step.*`. `firestorm.statechart` abstractly interprets the Starlark AST to derive the static transition graph, state classifications, completeness checks, and heat-shaded hotspot Graphviz diagrams without hand-authored `transition()` tables.
- **Classical-First Reflexes.** Standing watches run `$0` classical CI failure triage (`watch/ci_triage.py`) and `$0` Git + Mergiraf + Gazelle + sinbin restacks under exact-head `PULL_HOLD` leases before waking LLM resolvers or follow-up menders.
- **Persistent Ledger Homes & Anti-Stuck Supervision.** Each storm keeps `<instance>/ledgers/<job>` across restarts, tracks repository burndown ledgers on working and trusted refs, enforces per-task `SliceLease`s, and shields active consultations from premature-victory closure.

## Control Planes & Agent Surfaces

The console groups work by project checkout. A project can contain several storms and conversations at once. A storm opens its status board and a conversation opens its chat. An implementer, investigator, or Apex session starts as a loose conversation and can be attached to a storm in the same project later. The conversation keeps its URL and transcript across attachment and runner restarts.

1. **Web Console (`//projects/firestorm:firestorm`).** Serves `/` (project composer), `/conversations/{conversation_id}` (direct chat), `/jobs/{job_id}` (status board, storm agents, tracked burndown ledgers, and pipeline telemetry), `/jobs/{job_id}/effectiveness` (Prime Duty windows and spend), `/jobs/{job_id}/workflow` (applied Stormfile self-graph), and `/instance` (global capacity and admission queue). Published externally via `bazel run --config=release //projects/firestorm:deploy` behind `arstotzka`.
2. **Lookout MCP (`/mcp` on the web console, `firestorm.lookout`).** Streamable HTTP MCP surface offering `overview`, `conversations`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`, `consultations`, `consultation`, `efficacy` (with hotspot-annotated DOT), `agent_audit`, and `trigger_sweep`.
3. **Director / Apex MCP (`//projects/firestorm:firestorm-mcp`, `firestorm.mcp`).** Dedicated repository-scoped MCP server (stdio, streamable-http, or SSE) for listing/inspecting storms and watches, starting/messaging/closing interactive conversations and storms, reading/answering/ignoring consultations, live-tuning actor bundles and capacities (`storm_tune_bundle`), and updating `instance.star`.
4. **Pi Extension (`pi/src/index.ts`).** Sandboxed activations load only Firestorm's bounded extension (`firestorm_log`, `firestorm_look`, `firestorm_consult`, `firestorm_ci_diagnostics`, `firestorm_submit_review`, `firestorm_submit_repair`, `firestorm_supervise`, `firestorm_bundles`, `firestorm_watchdog`, plus `bothash` prose repair and `command_guard` / `worker_checks` enforcement).

## Operations & Local Releases

- **Visual verification:** `projects/firestorm/bin/firestorm-shot URL PROJECT/.tmp/SESSION/render.png --width 1440 --height 980`.
- **Oplog validation:** `bazel run //projects/firestorm:validate_oplog -- "$FIRESTORM_INSTANCE_ROOT"` checks observed Starlark paths against the stored chart definitions and derives historical dwell estimates from activation records.
- **Zero-downtime release staging & cutover:** Stage self-contained launchers and runfiles with `projects/firestorm/bin/firestorm-stage-release <release-dir>`, then switch `firestorm-web@<instance>` and `firestorm-dispatch@<instance>` while preserving resident tmux runners via `<release-dir>/activate_release <instance> <release-dir> --url http://127.0.0.1:8766/`. See [`docs/online-restart.md`](docs/online-restart.md), [`docs/isolation.md`](docs/isolation.md), and [`docs/notifications.md`](docs/notifications.md).
