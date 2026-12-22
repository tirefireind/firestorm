# Agent Tools & MCP Surfaces

Firestorm exposes three agent/operator tool surfaces over the same SQLite stores and runner sockets (see [HTTP API](http-api.md) for the fourth surface, the web console HTTP JSON API).

## 1. In-Session Pi Extension Tools (`pi/src/index.ts`)

Pi activations receive a role-based tool allowlist enforced in `runtime/activation.py`. Apex conversations the director starts from the console may run on the Firestorm host; Director MCP conversations remain sandboxed regardless of tool authority. Delegated conversations never inherit Apex authority and, like child primes and workers, keep their role-specific sandboxes. `summit` is director-only; use `investigate` for delegated read-only research.

| Tool | Granted Roles | Capabilities |
| --- | --- | --- |
| `firestorm_log` | `critic`, `mender`, `implementer`, `supervisor`, `watchdog`, `search` | Append structured progress notes to the session feed. |
| `firestorm_consult` | `implementer`, `supervisor` | File or revise a cold-reader consultation (`title`, `question`, `decision_needed`, `options[]` with `who_acts`, optional `blocked_scope`, `evidence_refs`, `independent_work`). |
| `firestorm_notify` | `implementer`, `supervisor` | Page the director only for out-of-band operator action (`title`, `body`, `action_needed`, optional `severity`, `dedupe_key`). |
| `firestorm_wake_in` / `firestorm_cancel_wake` | `implementer`, `supervisor` | Schedule or cancel durable self-wakes (10s–24h) by key or ID. |
| `firestorm_ci_diagnostics` | `critic`, `mender`, `implementer`, `supervisor` | Inspect Forgejo Actions step status and bounded Kubernetes CI runner pod logs for repositories configured in `FIRESTORM_CI_DIAGNOSTICS_CONFIG`. |
| `firestorm_look` | `implementer`, `supervisor`, `watchdog` | Read `overview`, `storm`, `conversations`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`, `consultations`, `consultation`, `efficacy`, `agent_audit`, `bundles`, `projects`, `models`, `self`, `minions`, `ledgers`. |
| `firestorm_submit_review` | `critic` | Standalone critics submit a PR verdict (`approve \| request_changes \| no_verdict`), body and summary without a `report`. Panel critics submit a structured `report` without a standalone verdict; acceptance's outer `no_verdict` is a transport marker only. |
| `firestorm_submit_repair` | `mender`, `search` | Submit a repair outcome (`pr_opened \| updated \| no_fix \| no_change`), `pr`, `summary`, and `root_cause`. |
| `firestorm_supervise` | `supervisor`, `implementer` | Execute schema-validated actions from `bundles/prime_actions.star` plus any custom `storm.action(...)` on the applied rule. Director-started Apex chats can act across storms. Delegated implementers can work on their own branches and pull requests, but cannot start other conversations or act on other storms. |
| `firestorm_bundles` | `supervisor`, `implementer` | `read` applied bundles, `revise_actor` (`attr` to choose among actors on a target, `model`, `tier`, `thinking`, `budget_seconds`, `timeouts`, `template_source`), and `revise_capacity` (Apex). |
| `firestorm_watchdog` | `watchdog` | Record efficacy findings, prune deadlocks, or re-drive stalled primes within configured `authority`. |

### `firestorm_supervise` action groups (`bundles/prime_actions.star`)

- **Goal, plan & ledgers (`supervisor`):** `grade_turn`, `track_ledger`, `untrack_ledger`, `exempt_ledger_rows` (requires owner-answered consultation), `record_negative_finding`, `finish` (guarded against open tasks/PRs, un-burned-in debt, and open consultations).
- **Tasks, branches, pulls & minions (`supervisor`):** `spawn_task`, `stop_task`, `scout`, `create_branch`, `adopt_branch`, `refresh_trusted_ref`, `open_pull`, `edit_pull`, `close_pull`, `register_pr`, `rebase_pull`, `rerun_ci`, `request_review`, `dismiss_review`, `record_external_incident`, `attach_minion`, `invoke_minion`.
- **Cross-storm, conversations & consultations (Apex):** `create_storm`, `spawn_supervisor`, `stop_supervisor`, `steer_goal`, `steer_subgoals`, `pause_storm`, `resume_storm`, `cancel_storm`, `archive_storm`, `queue_plan_item`, `discard_plan_items`, `start_conversation`, `close_conversation`, `send_storm_message`, `answer_consultation`, `retire_legacy_helper`, `set_title`.

`close_pull` closes obsolete open PRs in the job's repository, including into `trunk`. A prime or conversation can close its own same-login PR; Apex can directly close any same-login PR. Otherwise, ask for approval in a consultation that explicitly names the PR (e.g. `#123` or its Forgejo URL). Include the [fixed immediate-close option](review-workflows.md#closing-obsolete-prs) for that number. Pass `consultation_id` only after the authorized answerer selects that option without a note. The director or Apex can approve closure of a same-login PR; only the director can approve closure of another author's PR. See [closing obsolete PRs](review-workflows.md#closing-obsolete-prs) for how ownership is checked before registration.

## 2. Director / Apex MCP (`//projects/firestorm:firestorm-mcp`)

Repository-scoped MCP server (stdio, streamable-http, or SSE) for external Apex clients and human directors. Apex sessions running inside Firestorm use the instance-wide Pi tools above instead.

| Tool | Purpose |
| --- | --- |
| `storms_list` | List goal-driven storms for the repository. |
| `conversations_list` / `conversation_inspect` | List conversations and inspect project, state, storm attachment, and sessions. |
| `conversation_start` / `conversation_attach` / `close_conversation` | Start a conversation, change storm attachment, or close an owned child (`force` closes a busy child without bypassing ownership). |
| `conversation_steer` | Queue a director message or answer a conversation consultation. |
| `storm_inspect` | Full storm dossier: config, sessions, open consultations, 24h `prime_duty`, `hotspots`, and AST-derived `statechart_dot`. |
| `watches_inspect` | Inspect standing watches and admission queue, or trigger an immediate sweep. |
| `instance_policy` | Read or revise the instance-wide `instance.star` capacity/priority policy. |
| `consultations_list` / `consultation_inspect` | List consultations (filterable by `job_id`, `state`) and inspect full options and history. |
| `storm_plan_read` / `storm_plan_write` | Read Tattle plan state at cursor or append/claim/complete/block/release items idempotently. |
| `storm_lifecycle` | `instantiate_template`, `play`, `pause`, `stop`, `archive`, `start_conversation`, `close_conversation`. |
| `storm_steer` | `goal`, `subgoals`, `session_message`, `consultation_reply`, `consultation_ignore`. |
| `storm_tune_bundle` | `read`, `revise_actor`, `revise_capacity`. |
| `storm_act` | Queue any validated `prime_actions.star` action onto a storm's dispatcher mailbox. |

## 3. Lookout MCP (`/mcp` on Web Console)

Stateless Streamable-HTTP MCP endpoint served directly by `firestorm` at `http://<host>:<port>/mcp`:

- **Read tools:** `overview`, `conversations`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`, `consultations`, `consultation`, `efficacy` (scorecard, `prime_duty`, `hotspots`, `statechart_dot`), `agent_audit` (resource leases joined with Tattle lines).
- **Write tool:** `trigger_sweep(watch_id, reason, retry?)`.
