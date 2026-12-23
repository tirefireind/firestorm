# Firestorm Documentation

Use this index as the entrypoint to Firestorm's documentation. Each page covers one focused topic.

## Core Concepts

- **[Design Principles](principles.md)** — Five invariants: classical-first reflexes, unified directed-actor autonomy dial, explicit capability sandboxing, GitOps skeleton + dynamic tunables, and inspectable replay.

## Authoring & Testing Storms

- **[Stormfile Guide](stormfile-guide.md)** — Repo `.firestorm/` discovery, four-section `Stormfile` layout, hermetic bundle evaluation, dynamic `storm.param` overrides, and global vs. repo-scoped storm graphs.
- **[Example Storms](../storms/README.md)** — Starter `review.Stormfile` and `full.Stormfile` templates.
- **[Starlark Rule & Statechart API](rule-api.md)** — `storm.*`, `duration.*`, `source.*`, and `attr.*` constructors, built-in minion rules, project-defined pull flows, and trampolined `storm.machine` statecharts.
- **[Watches](watches.md)** — Standing watch turns, admission, holds, forge actions, rebase stages, watchdog audits, and protected landing.
- **[Review Workflows, Auto-Merge & Auto-Rebase](review-workflows.md)** — Custom Starlark review workflows, matrix panels (`review_panel`), independent acceptance (`firestorm/acceptance`), visible holds, integration auto-merge, host auto-rebase, repair arbitration, and supervised catch-up.
- **[Readiness & Landing Continuation](review-decisions.md)** — Strict/named CI qualification and read-only delivery replay.
- **[Testing Firestorm Starlark](../starlark/testing/README.md)** — `storm_library`, `storm_test`, import isolation, and ordered scenario-log replay.
- **[Shadow Replay & Safe Forks](replay-and-forks.md)** — `$0` policy counterfactual replay over recorded observations and isolated session/storm forking.

## Console, Agents & Control-Plane Interfaces

- **[Console Sessions & Rooms](console-sessions.md)** — Detached chat conversations, idle hibernation, workspace retention, live slash commands, and multi-participant rooms.
- **[Agent Tools & MCP Surfaces](agent-tools.md)** — In-session Pi extension tools, `firestorm_supervise` actions, Director/Apex MCP (`firestorm-mcp`), and Lookout MCP (`/mcp`).
- **[HTTP API, Events, Scoreboard & Finding Eval](http-api.md)** — Console & bridge HTTP routes, `/api/events` inspector, `/api/scoreboard`, the public pages, session import, repeat-finding oscillation detection, and offline finding quality evaluation.
- **[Pull Request Event Feed & Watch Briefings](pr-events.md)** — Structured `/api/events` payload contracts and `/api/watch-briefings` notification modes.

## Operations, Isolation & Subsystems

- **[Operator Guide & Online Restart Contract](operator-guide.md)** — Instance layout, systemd units, SQLite database split, zero-downtime release staging/cutover, trunk auto-deploy, recovery invariants, and landing grant rules.
- **[Legacy Transcript Maintenance](transcript-maintenance.md)** — Verify and export archived history, then safely purge redundant SQLite bodies and reclaim fully consumed journals.
- **[Dispatch Database Maintenance](dispatch-maintenance.md)** — Plan, back up, prune, and compact decision trace storage.
- **[Native Plugins](plugins.md)** — Host integration registry, effect signatures, and agent capability profiles.
- **[Pi Filesystem Boundary](isolation.md)** — Bubblewrap mount/PID namespaces, credential mounts, scratch directories, and same-user boundary limits.
- **[Owner Notifications & Wakes](notifications.md)** — Consultation inbox, `firestorm_notify`, PR status wakes, scheduled self-wakes, and external notification webhooks.
- **[Directed Actor Mailboxes](mailboxes.md)** — Delivery/ack/settle contracts, FIFO backpressure, sender-first TTL recovery, topology declarations, and bottleneck observability.
- **[Trusted-Base Investigators](investigators.md)** — CI investigator hooks, pins, receipts, and provisioning.
- **[Latency Telemetry](latency.md)** — SQLite timing logs and Prometheus HTTP duration histograms.
