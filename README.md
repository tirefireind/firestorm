<img src="src/firestorm/static/logo.svg" alt="firestorm" width="72" align="right">

# Firestorm

Firestorm is TireFire's watch-driven orchestration runtime and web console for autonomous and interactive Pi agent sessions.

## Outside the monorepo

Firestorm is developed in the `arrdem/source` monorepo. Every change there is
exported to [github.com/tirefireind/firestorm](https://github.com/tirefireind/firestorm),
along with the query modules and chart bundle that Bazel generates. The
`bazel run` commands below work only in the monorepo. Firestorm runs from a
checkout and expects [tattle](https://github.com/tirefireind/tattle) checked out
beside it. It also needs Node 24.2 or newer on `PATH`: tattle's Pi package and
`tattlectl` are TypeScript that Node runs directly, and an older Node can't run
them, so the tests that drive them fail:

```sh
git clone https://github.com/tirefireind/firestorm
git clone https://github.com/tirefireind/tattle
cd firestorm
uv venv && uv pip install -e . pytest pytest-asyncio pytest-timeout httpx
uv run pytest tests --ignore=tests/test_session_browser.py  # that one also needs Playwright
```

## Architecture

- **Design Principles.** See [`docs/principles.md`](docs/principles.md) for Firestorm's five core invariants (classical-first reflexes, unified directed-actor autonomy dial, explicit capability sandboxing, GitOps skeleton + dynamic tunables, inspectable replay).
- **Directed Actor Mailboxes.** Durable delivery/ack/settle, non-blocking FIFO backpressure, sender-first TTL recovery, declared topology, and queue/cycle/critical-path observability. See [`docs/mailboxes.md`](docs/mailboxes.md).
- **Shadow Replay & Forks.** Compare candidate turn policies against 30 days of deterministic observations at $0 model cost, or fork a conversation/storm into an isolated interactive chat. See [`docs/replay-and-forks.md`](docs/replay-and-forks.md) for CLI/API usage and snapshot semantics.
- **Cold Boot & Project Checkouts.** Firestorm boots clean with zero projects and zero storms (no hardcoded default repository). Registering a host Git checkout reads its forge, repository, and trusted branch (`trunk`) from `origin` and accepts an optional repository-relative `stormfile_path` (default `Stormfile`). Having no `Stormfile` or zero storms bound to a project is a first-class, valid state.
- **Starlark Bundles, `trunk` Reconciliation & Global Storm Graphs (`Stormfile`, `defs/minions.star`, `defs/policy.star`).** Stormfiles declare mounts, forge identities, versioned `storm.actor` bundles, and composable `storm.rule` targets (`rebase_minion`, `review_minion`, `mend_minion`, `watchdog_minion`, `prime`) with zero inline SQL (`anosqlc`-generated store queries and `aiosql` mailbox queries). Project Stormfiles on `trunk` use `storm.current_repo()` and Tiller-style `load()` composition and are reconciled automatically when `trunk` advances; global storm graphs omit `repo` and can be explicitly invoked for any registered repository. See [`docs/storms.md`](docs/storms.md), [`docs/starlark-dsls.md`](../../docs/starlark-dsls.md), and [`docs/watches.md`](docs/watches.md).
- **Trampolined Turn Machines & AST Abstract Interpretation (`defs/review_turn.star`, `defs/mend_turn.star`, `charts/consultation.star` under `starlark/firestorm_starlark/`).** State machines are authored as ordinary Starlark functions (`def <state>(...):`) that return the next state function to a bounded trampoline or settle via `step.*`. `firestorm.statechart` abstractly interprets the Starlark AST to derive the static transition graph, state classifications, completeness checks, and heat-shaded hotspot Graphviz diagrams without hand-authored `transition()` tables.
- **Classical-First Reflexes.** Standing watches run `$0` classical CI failure triage (`watch/ci_triage.py`) and `$0` Git + Mergiraf + Gazelle + sinbin restacks under exact-head `PULL_HOLD` leases before waking LLM resolvers or follow-up menders.
- **Persistent Ledger Homes & Anti-Stuck Supervision.** Each storm keeps `<instance>/ledgers/<job>` across restarts, tracks repository burndown ledgers on working and trusted refs, enforces per-task `SliceLease`s, and shields active consultations from premature-victory closure.

## Control Planes & Agent Surfaces

The console groups work by project checkout. Creating a new session defaults to a **detached chat conversation** (`/conversations/{id}`) with no storm created or attached. Interactive chat sessions work on their own branch with both coding tools and Apex storm-control tools (`firestorm_look`, `firestorm_supervise`, `firestorm_bundles`), so the same session can explore a repository, author a `Stormfile`, launch storms, and iterate. Autonomous storms (`sv-*`) are launched explicitly against an applied repo-scoped or global Starlark template and open their own status board (`/jobs/{id}`).

Detached conversations hibernate after 15 minutes of idle time by default
(`FIRESTORM_IDLE_HIBERNATE_SECONDS`, set on the dispatcher). The Pi process
stops, but the conversation stays open and keeps its checkout. Send a message
to resume the saved Pi session; a watch trigger or requested-changes review
can also wake it. A checkout that cannot be reopened safely (for example,
while Git is stopped on a rebase conflict) keeps its runner available.
The conversation's scrollback includes earlier activations after a wake. To
inspect just one activation, open it from **Actions → Sessions**.

### Continue a local Pi session in Firestorm

Upload a local Pi `.jsonl` file from any client with access to the console:

```sh
bazel run //projects/firestorm:firestorm -- import-session path/to/session.jsonl \
  --project arrdem/source --title 'Efficacy follow-up' --apex
```

The command prints the conversation ID and console URL. Set `--url` or
`FIRESTORM_URL` to select an instance (default `http://127.0.0.1:8766`).
`--apex` grants director-level Firestorm tools; omit it for an ordinary
conversation. `--mode investigate` gives a read-only checkout, and
`--mode summit --apex` gives a read-only Apex conversation.

The import copies the transcript, not the local checkout, credentials, or Pi
configuration. Firestorm leaves the source file alone. It displays the readable
history from the active branch immediately and starts no model turn until the
conversation is woken. To keep the two transcripts from diverging, send future
messages in Firestorm rather than in the original local session. Only upload
transcripts you are comfortable storing on the Firestorm instance: the copy
includes raw tool results and other context, not just the text shown in the console.

The CLI uses `POST /api/conversations/import` with JSON fields `project` and
`session_jsonl`, plus optional `title`, `mode` (default `implementer`), and
`apex` (default `false`). The endpoint accepts an upload up to 24 MiB, not a
server-side path, and returns `201` with `conversation_id`, `session_id`, and `url`.

### Workspace retention

Closed or stopped implementer conversations retain their workspaces for 24
hours by default (`FIRESTORM_DONE_WORKTREE_TTL_SECONDS`). The dispatcher
collects archived conversation workspaces on its next pass, without a retention
window. Collection leaves transcripts, artifacts, and ledgers intact; see
`/instance` for collection status. Publish work you want to keep before the
retention window expires: reopening a collected conversation recreates the
working branch from the forge, not from local-only commits or edits. If a
closed or stopped checkout has a detached HEAD (for example, mid-rebase),
collection waits until it can record a branch to reopen. Archiving does not need
a restoration branch.

Promoting a hibernated implementer chat starts the supervisor at the trusted
ref in a separate clone. Its workers can follow up on the chat's published PR
without changing the chat's branch or local edits. Publish those edits if the
storm needs to work from them. If the chat came from a storm takeover, the new
clone also imports the storm's saved task refs, so a later worker can recover
unpublished work saved before the takeover.

1. **Web Console (`//projects/firestorm:firestorm`).** Serves `/` (cross-project composer), `/projects` (mount and manage checkouts), `/projects/{owner}/{repo}` (project chat, pending decisions, active work, and recent events), `/events?project={owner}/{repo}` (project event history), `/conversations/{conversation_id}` (direct chat), `/jobs/{job_id}` (status board, storm agents, tracked burndown ledgers, and pipeline telemetry), `/jobs/{job_id}/effectiveness` (Prime Duty windows and spend), `/jobs/{job_id}/workflow` (applied Stormfile self-graph), and `/instance` (global capacity and admission queue). Published externally via `bazel run --config=release //projects/firestorm:deploy` behind `arstotzka`.
2. **Lookout MCP (`/mcp` on the web console, `firestorm.lookout`).** Streamable HTTP MCP surface offering `overview`, `conversations`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`, `consultations`, `consultation`, `efficacy` (with hotspot-annotated DOT), `agent_audit`, and `trigger_sweep`.
3. **Director / Apex MCP (`//projects/firestorm:firestorm-mcp`, `firestorm.mcp`).** Dedicated repository-scoped MCP server (stdio, streamable-http, or SSE) for listing/inspecting storms and watches, starting/messaging/closing interactive conversations and storms, reading/answering/ignoring consultations, live-tuning actor bundles and capacities (`storm_tune_bundle`), and updating `instance.star`.
4. **Pi Extension (`pi/src/index.ts`).** Sandboxed activations load only Firestorm's bounded extension (`firestorm_log`, `firestorm_look`, `firestorm_consult`, `firestorm_ci_diagnostics`, `firestorm_submit_review`, `firestorm_submit_repair`, `firestorm_supervise`, `firestorm_bundles`, `firestorm_watchdog`, plus `bothash` prose repair and `command_guard` / `worker_checks` enforcement).

### Event inspector

Open **Events** in the console sidebar to follow triggers, `$0` Starlark decisions, runner activity, verdicts, reconcile outcomes, and errors. Expand a row to see the recorded evidence and jump to its session or pull request. Routine no-op sweeps are hidden unless you turn them on. On a storm's graph, select a node to open the right-hand inspector without covering the graph. It refreshes the scoped feed, current session counts, and recent activity as you switch nodes.

`GET /api/events` returns the newest matching `events` and the applied `filters`. It accepts `project` (owner/repo), `job_id`, `node` (graph node ID within the storm, or an event scope such as `pr:42`), `kind` (`trigger`, `decision`, `dispatch`, `verdict`, `lifecycle`, `reconcile`, `error`), `include_noop=1`, and `limit` (1–200; default 60). Reconcile outcomes are project-wide and do not appear in a job-only filter. The graph additionally requests `graph=1` for health and edge counts. Policy edge counts are observed path traversals; other edges show activity recorded at the scoped endpoint, not inferred traversals.

The [PR event feed contract](docs/pr-events.md) documents revision keys, outcomes, and blockers in `/api/events`.

### Scoreboard

**Waiting on you** on `/scoreboard` counts the same pending owner questions as the landing page. Reading a notification does not answer its question. Answered, ignored, expired, and superseded questions drop out. **Longest wait on you** measures from the oldest pending question's first notification, not from a PR's last review. The unanswered-question rows link to the asking session and question.

**Director turn** under **Open pull requests** is a separate workflow status recorded by Dispatch. An `approved at head` reason does not by itself mean there is a question to answer or that the PR can merge. A PR can appear in the workflow group and have a linked consultation, but only the consultation contributes to **Waiting on you**. The scoreboard uses local records; it does not query Forgejo for mergeability.

`GET /api/scoreboard` mirrors these two concepts: `pending_questions` contains the unanswered questions with links and ages, and `open` and `open_groups` contain PR workflow rows. The legacy PR `turn` value `you` still identifies the director turn; display labels call it **Director turn**.

### Repeat review findings

Set `FIRESTORM_EMBEDDING_URL` in the dispatcher environment to a trusted OpenAI-compatible API base (for example, `http://embeddings.internal:11434/v1`), or to the full `/embeddings` endpoint. `FIRESTORM_EMBEDDING_MODEL` defaults to `qwen3-embedding:latest`; `FIRESTORM_EMBEDDING_API_KEY` is optional. The endpoint receives the text of unpublished blocking findings, so use an endpoint approved for the repositories under review.

Before publishing `REQUEST_CHANGES`, Firestorm compares each P0/P1 finding with findings published on earlier heads of that PR. It withholds the whole verdict if any match scores at least `FIRESTORM_EMBEDDING_THRESHOLD` (default `0.80`), or at least `FIRESTORM_EMBEDDING_SHARED_FILE_THRESHOLD` (default `0.75`) with a shared cited file. It skips automated repair, records `review_finding_oscillation` in **Events**, and opens one owner consultation per PR head. A push alone doesn't prove the finding was fixed. The owner can steer the next round, approve or merge under the normal policy, or verify the current head and post a still-valid blocker manually. Answering the consultation does not repost the withheld review.

When embeddings are unset or unavailable, review publication proceeds normally and stores the finding text without a vector. Only findings recorded with a compatible endpoint and model can match; this does not backfill reviews published before the feature was enabled.

### Finding quality labels and offline eval

Open **Quality labels** on a session transcript to tag the session, its submitted review, or an individual P0/P1 finding. Choose a subject, optionally enter a note, and click a label. Remove a label with **×**. For API clients, `POST /api/labels` takes `subject_kind`, `subject_ref`, `namespace`, and `label`, plus optional `session_id`, `job_id`, `note`, `metadata` (a JSON object), and `labeled_by` (an operator-supplied attribution, not an authenticated identity). `GET /api/labels` filters by those first six fields; `DELETE /api/labels/{id}` removes one annotation. A local session supplies its job; other subject kinds may use external references without a local session or job.

```sh
# List local historical blocking submissions. Pick a command_id and activation_id from the result.
bazel run //projects/firestorm:firestorm-findings -- reviews --db state.sqlite3 --pr 42
bazel run //projects/firestorm:firestorm-findings -- label --db state.sqlite3 \
  --session-id <activation_id> --subject-ref '<command_id>#finding-1' --label contrived

bazel run //projects/firestorm:firestorm-findings -- eval --db state.sqlite3 --no-embeddings
bazel run //projects/firestorm:firestorm-findings -- export --db state.sqlite3 --out /tmp/findings.jsonl
bazel run //projects/firestorm:firestorm-findings -- eval --jsonl /tmp/findings.jsonl --no-embeddings
```

Finding references use one-based positions in the submitted structured report, or in the extracted P0/P1 list for legacy Markdown. Labels on local findings infer the session from the reference and capture the submitted text. For external findings, `contrived` and `genuine_p1` require nonblank `--text` (API: `metadata.text`). A standalone JSONL fixture needs string fields `ref`, `text`, and `label` on each line; see [`tests/fixtures/finding_quality.jsonl`](tests/fixtures/finding_quality.jsonl) for a smoke fixture, not a calibration set. Exports include review text and operator notes: scrub them before sharing or checking them in.

By default `eval` uses `review_finding_quality`, treats `contrived` as positive and `genuine_p1` as negative, and counts other tags as ignored. It collapses identical repeated annotations, refuses conflicting binary labels, and reports undefined metrics as `null`. `--threshold` lets you compare operating points without changing the checked-in default. A flag also requires a structural score of 1.0: embedding similarity cannot substitute for evidence of a fault chain. For an embedding-assisted run, configure the same embedding variables as above in the CLI's environment; per-item margins are `null` when only the structural score is available. Compare on a held-out corpus before changing the anchors, heuristic, or default threshold in `finding_classifier.py`; bump the classifier version with those changes. This classifier never changes what Firestorm publishes.

To collect **provisional** labels, give the driver submission command IDs and the origin of the Firestorm console using that same live database:

```sh
bazel run //projects/firestorm:firestorm-findings -- agent-label --db state.sqlite3 \
  --url http://127.0.0.1:8766 --review-id <command_id> --review-id <another_command_id>
bazel run //projects/firestorm:firestorm-findings -- export --db state.sqlite3 \
  --namespace review_finding_quality_agent --out /tmp/label-proposals.jsonl
```

The driver starts one text-only conversation at a time in the review's project. Pi starts without tools, extensions, MCP, skills, or checkout context files. The driver validates the labels, records the source conversation event, and closes the conversation. It skips findings that already have proposals. Use `--model provider/model` to choose an available Pi model with thinking off (normal model costs apply), and only send reviews to a model approved for the project. Proposals, including `uncertain`, stay in `review_finding_quality_agent`; use the console or `label` to record human-confirmed ground truth in `review_finding_quality`.



### Experimental fish tanks

Open **Fish tanks** from the sidebar to try a room with 2–5 named participants. Each room gets one checkout of the mounted project's trusted branch, shared by all fish and never linked to the host's Git store. It uses the remote-tracking ref if present, otherwise the local trusted branch; uncommitted files aren't copied. Read-only is the default. In read-write mode fish can edit files in the room checkout, but cannot run commands or make arbitrary network requests. They receive no forge credentials, storm controls, or access to other sessions. Pi loads the host's read-only model and credential files under a private agent directory where it can take its own auth lock. Refresh expiring OAuth credentials outside the room.

A director message gives the floor to the named `@mentions` (case-insensitive), or to the whole roster if there are none. Unknown names are rejected rather than silently broadcasting. Each selected fish sees the original director prompt and the shared posts it hasn't seen; agent mentions never schedule turns. Long histories are paged, and partial reads leave the cursor unchanged. The floor proceeds in roster order for at most the configured number of rounds (default two), or settles early if nobody contributes. Replying exactly `[PASS]` or `pass` passes. **+1 round** extends a settled prompt with the same participants; **Stop** cancels the current floor and discards pending turns. New director prompts are accepted once the room is idle.

## Live session commands

Use `/help` in a running console to see its commands, including the extensions, prompt templates and skills loaded by that Pi session. These commands are not offered when composing a new session’s opening task. `/status` reports the current session activity. On a prime, `/goal <new goal>` restates the goal and starts a fresh head; `/subgoal` lists, adds, removes or clears numbered subgoals without replacing the head.

- `/model` shows Pi’s active model and effort. `/model provider/model [effort]` switches an idle session and reports what Pi actually accepted. With no effort argument, Firestorm reapplies the old effort; Pi can clamp it to a level the new model supports. The verified selection becomes the launch override for a configured conversation or prime head, including on resume. Switching an individual worker does not change its storm’s head configuration.
- `/compact` asks idle Pi to compact the active context without starting a chat turn. This can make a model call to summarize the context. Firestorm does not expose Pi’s `new_session` as `/clear`, because changing Pi’s session identity would break Firestorm’s resume tracking. Start a separate conversation for a clean context.

Already-running Pi runners from before slash dispatch must be replaced before they can run runner-side commands. Firestorm rejects those commands on older runners instead of forwarding them as chat.

## Operations & Local Releases

- **Latency diagnostics:** [SQLite timing logs and Prometheus HTTP metrics](docs/latency.md).
- **Session compaction:** Firestorm asks Pi to compact after 300 seconds of settled idle time or when a session is detached or stopped. It skips sessions with less than 65,536 tokens of current context and does not retry against unchanged context. Set `FIRESTORM_IDLE_COMPACTION_SECONDS` and `FIRESTORM_MIN_COMPACTION_TOKENS` in the dispatcher environment for newly launched runners; a delay of `0` disables Firestorm-triggered compaction without changing Pi’s own compaction policy. The session journal records `auto_compaction_started` and `auto_compaction_finished`, including the trigger and outcome. Firestorm gives compaction 180 seconds, then allows a short grace period for Pi to abort and return a final response. If Pi never confirms completion, Firestorm shuts down the old runner and waits for Pi to exit before another runner can open the saved session.
- **Visual verification:** `projects/firestorm/bin/firestorm-shot URL PROJECT/.tmp/SESSION/render.png --width 1440 --height 980`.
- **Oplog validation:** `bazel run //projects/firestorm:validate_oplog -- "$FIRESTORM_INSTANCE_ROOT"` checks observed Starlark paths against the stored chart definitions and derives historical dwell estimates from activation records.
- **Clean-break instance archive/reset:** `bazel run //projects/firestorm:reset_instance -- --instance "$FIRESTORM_INSTANCE_ROOT"` moves live SQLite databases and `bundles/active/` pointers into `<instance>/archive/<timestamp>/` so the instance boots fresh on the current schema.
- **Trunk auto-deploy:** `firestorm-autodeploy@<instance>.service` polls `trunk` every minute, builds the release targets, and stages and activates a new release only when the build differs from the active one. See [Auto-deploy from trunk](docs/online-restart.md#auto-deploy-from-trunk).
- **Zero-downtime release staging & cutover:** Stage self-contained launchers and runfiles with `projects/firestorm/bin/firestorm-stage-release <release-dir>`, then switch `firestorm-web@<instance>` and `firestorm-dispatch@<instance>` while preserving resident tmux runners via `<release-dir>/activate_release <instance> <release-dir> --url http://127.0.0.1:8766/`. See [`docs/online-restart.md`](docs/online-restart.md), [`docs/isolation.md`](docs/isolation.md), and [`docs/notifications.md`](docs/notifications.md).
