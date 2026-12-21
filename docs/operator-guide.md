# Operator Guide & Online Restart Contract

Operational reference for running, inspecting, upgrading, and recovering a live Firestorm instance.

## Instance layout & systemd user services

Firestorm splits control-plane services from agent runners into four user units (templates in `projects/firestorm/systemd/`):

- `firestorm-tmux@<instance>.service` — owns the dedicated tmux server hosting runner panes. Keep it in its own cgroup/scope so restarting broker/web/dispatch never kills running Pi processes. Stop/restart only for a deliberate drain or host shutdown.
- `firestorm-tmux-broker@<instance>.service` — bounded broker passing `PATH`, bridge URL, and workspace root to new runner panes.
- `firestorm-web@<instance>.service` — web console, WebSockets, Lookout MCP, and agent bridge.
- `firestorm-dispatch@<instance>.service` — watch sweeps, admission scheduler, mailboxes, and runner reconciliation.

Start units in that order after `systemctl --user daemon-reload`. Enable `loginctl enable-linger` for unattended startup after reboot.

### Standard host paths

- **Instance root (`FIRESTORM_INSTANCE_ROOT`):** `state.sqlite3`, `dispatch.sqlite3`, `releases/`, `bundles/`, `ledgers/`, `config.json`. Keep this path short enough to satisfy Linux's **107-byte Unix socket pathname limit** (the runner pre-checks all three socket paths before launching Pi).
- **Environment & landing grants:** `~/.config/firestorm/<instance>.env` and optional `~/.config/firestorm/<instance>.landing.env`.

### Two-database split & schema gotchas

Both `web` and `dispatch` run the serialized `migrate` pre-start command under an instance file lock and refuse mismatched schema versions.

- **`state.sqlite3` (web/durable state):** `job`, `conversation`, `pr_ownership`, `model_call`, `job_command`, `job_command_claim`, `owner_incident`.
  - `agent_session` uses `status` (not `state`).
  - `consultation` is ordered by `rowid` (no `created_at` column).
  - `agent_notification` marks unread rows with `read_at IS NULL` (no `state` column).
- **`dispatch.sqlite3` (scheduler/watch state):** `watch`, `watch_sweep_event`, `watch_observation`, `watch_case`, `supervisor_task`, `supervisor_head`, `supervisor_event`, `efficacy_finding`, `watchdog_audit`.
  - `decision_chart_trace` timestamps use `observed_at` (not `at`).

## Online restart & recovery invariants

Broker, web, and dispatcher processes are independently replaceable while resident tmux runners and their Pi subprocesses stay live:

1. **No prompt replay:** A runner journal with a prior `runner_started` event never spawns a second Pi process for the same activation ID. Accepted initial commands and owner replies are reconciled by command ID, never blindly reissued.
2. **Explicit start proof:** Pi's initial response must confirm `disposition: started` before an activation is marked running; `handled`, `queued`, or missing dispositions mark it `unknown`, reserve its slot/worktree, and raise one deduplicated owner incident.
3. **Transactional journal tailing:** Web reconnects to live sockets (and replays durable journals for stopped runners), committing each event and cursor update in one SQLite transaction. Pi RPC framing supports records up to 16 MiB.
4. **Idempotent bridge & outbox retries:** Pi bridge calls retry transient outages under the same tool-call ID; web deduplicates consultations, reviews, and proposals. Saved owner replies and tracker intents survive restarts under their original command IDs. If an answered consultation loses its delivery route, web retires it at startup or on the next sweep without replaying the reply to an unrelated activation. The answer remains in the consultation history; the job resumes only when no remaining consultation holds it. A saved PR acceptance clarification does not hold the job for runner delivery. The same PR snapshot still requires an explicit review retry, which can use the clarification even if runner delivery was rejected or retired.
5. **Proof-gated runner shutdown:** `stop_after_settled` runs only after every accepted turn settles, writes `exit.json` (`activation_id`, `stop_command_id`, final sequence, exit code), and confirms tmux pane exit before releasing worktrees or admitting qualifiers.
6. **Host reboot recovery:** After a reboot (different boot ID in `birth.json`), missing runners become `unknown` with tasks/worktrees reserved and one owner alert. An operator can trigger recovery on clean, un-progressed worktrees, which records `blocked`/`released` with no acceptance credit.

## Staging & zero-downtime release cutover

Stage an immutable self-contained release (isolated Bazel output base with `--remote_download_all`) before switching services — never point systemd directly at `bazel-bin`:

```sh
projects/firestorm/bin/firestorm-stage-release /abs/path/to/releases/rel-YYYYMMDD
systemd-run --user --collect /abs/path/to/releases/rel-YYYYMMDD/activate_release \
  <instance> /abs/path/to/releases/rel-YYYYMMDD --url http://127.0.0.1:8766/
```

`activate_release` acquires the release lock, saves a recovery journal of the previous env, pauses admission, swaps launchers atomically, restarts broker/web/dispatch, verifies readiness and resident tmux runner survival, and rolls back launchers automatically on startup failure (migrations remain applied, so ensure backward schema compatibility).

To verify that resident runners survive a restart, set `instance` to the systemd instance name and run the verifier. It restarts web and dispatch in turn, not the broker:

```sh
bazel run //projects/firestorm:online_restart -- \
  --instance "$instance" --config /abs/path/to/dispatch-config.json \
  --url http://127.0.0.1:8766/ --component both
```

The restart verifier and managed `migrate` command check schema readability by default. Pass `--quick-check` when explicitly checking database integrity; it scans both databases and can take substantially longer.

## Trunk auto-deploy

`firestorm-autodeploy@<instance>.service` polls `trunk` every minute, builds the release targets in its own output base, hashes launchers + runfiles by logical path and content, and stages/activates `<instance-root>/releases/auto-<UTC>-<commit>` only when the hash changes:

- Retries failed builds twice, then waits for a new commit. Skips the same failed release hash for 1 hour (`--retry-failed-after`; `--force` bypasses).
- Prunes `auto-*` releases beyond the newest three, preserving the active release, last deployed/failed release, and any release referenced by a live runner or `bwrap` bind. Never deletes hand-staged releases.
- Pause/resume deploys by creating/removing `<instance-root>/autodeploy/paused`; status lives in `<instance-root>/autodeploy/state.json`.
- Manual forced deploy (while unit is stopped): `firestorm-autodeploy <instance> --url <url> --once --force`.

Install from the repo root:

```sh
root="$FIRESTORM_INSTANCE_ROOT"
git clone <repo-clone-url> "$root/autodeploy/source"
install -D -m 0755 -t "$root/autodeploy/bin" \
  projects/firestorm/bin/firestorm-autodeploy projects/firestorm/bin/firestorm-stage-release
cp projects/firestorm/systemd/firestorm-autodeploy@.service ~/.config/systemd/user/
systemctl --user daemon-reload && systemctl --user enable --now "firestorm-autodeploy@<instance>.service"
```

## Landing grant invariants

- Never add new fields to `FIRESTORM_LANDING_GRANT` in `<instance>.landing.env` before the release supporting them is active — `LandingGrant._parse` rejects unknown fields and disables landing for the entire file.
- Always **replace** (never append alongside) overlapping repository entries; `matching_from_env` requires an exact single match.

## Maintenance utilities

- **Idle compaction:** Only resumable conversations and prime heads are eligible for Firestorm's automatic compaction. It runs after `FIRESTORM_IDLE_COMPACTION_SECONDS` of settled idle time (default `900`, the same as the default hibernation delay). Guarded hibernation and detaching a head that stays live can request an earlier check; ordinary stops and one-shot tasks do not start a compaction. In all cases, automatic compaction requires context above `FIRESTORM_MIN_COMPACTION_TOKENS` (default `196608`) and has a 180s timeout. Set the idle delay to `0` to disable Firestorm idle and detach compaction. Manual `/compact`, Pi's context-window compaction, and `compact_at_tokens` are unaffected.
- **Quota sampling:** The dispatcher reads every subscription quota and balance Pi holds credentials for (Google AI Ultra, Codex, Claude, OpenRouter and the other [pi-usage](https://github.com/patrick-lindemann/pi-extensions/tree/main/packages/usage) providers) every `quota_sample_seconds` of the dispatch config (default `600`, minimum `60`, `0` disables). Each sample is a headless `/usr/bin/pi` (or `FIRESTORM_PI`) loading only the quota sampler from the dispatcher's runfiles. Startup package installs and resource discovery are disabled; quota HTTP and OAuth refresh still work. No prompt is sent. Only explicitly allowed provider environment variables reach the sampler; dispatcher credentials such as `FIRESTORM_EMBEDDING_API_KEY` are not inherited. Readings land in the web DB's `quota_sample` tables, one row per provider including failures, and each provider's latest is `plans` in `GET /api/usage`. pi-usage is GPL-3.0 and comes from the monorepo's Bazel build only; a checkout without it skips sampling.
- **Oplog validation:** `bazel run //projects/firestorm:validate_oplog -- "$FIRESTORM_INSTANCE_ROOT"` checks observed Starlark paths against stored chart definitions.
- **Clean-break instance reset:** Stop web, dispatch, and any other processes using their databases before running `bazel run //projects/firestorm:reset_instance -- --instance "$FIRESTORM_INSTANCE_ROOT" --web-state "$FIRESTORM_STATE"`. This archives the configured web DB, dispatcher DB, and active bundle pointers into `<instance>/archive/<timestamp>/`. Pass the configured web path explicitly: the CLI defaults to `web.sqlite3`, not the example instance's `state.sqlite3`.
- **Visual capture:** `projects/firestorm/bin/firestorm-shot <url> <out.png> --width 1440 --height 980`.
