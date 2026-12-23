# HTTP API, Events, Scoreboard & Finding Eval

Reference for the web console HTTP JSON API, event inspector, scoreboard, session import, repeat-finding oscillation guard, and offline finding quality evaluation.

## Console & bridge HTTP endpoints

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/api/agents` | `POST` | Start a detached chat conversation (`implementer`, `summit`, `investigate`) or a `prime` storm (`template`). Returns `url` and resource ID. |
| `/api/conversations/import` | `POST` | Upload a local Pi `.jsonl` transcript (up to 24 MiB) to continue it in Firestorm. |
| `/api/conversations/{id}` | `GET` / `PATCH` | Read or update `title`, `title_pinned`, or `storm_id` (`null` detaches). |
| `/api/conversations/{id}/close` | `POST` | Close or cancel a conversation while preserving its transcript. |
| `/api/conversations/{id}/wakes` | `GET` | Return pending timers, live child work, open consultations, and registered watches. |
| `/api/supervisors` | `POST` | Create a goal-driven supervisor storm with optional subgoals and readable mounts. |
| `/api/jobs/{id}` | `GET` | Storm overview, sessions, tracked ledgers, and consultation summary. |
| `/api/jobs/{id}/goal`, `.../subgoals` | `POST` | Restate a storm's goal (`{"goal": "..."}`) or subgoal list. |
| `/api/jobs/{id}/params` | `GET` / `PATCH` | Inspect or atomically override `storm.param` values (`DELETE .../params/{name}` resets). |
| `/api/sessions/{id}/messages` | `POST` | Queue an idempotent director message (with optional image attachments). |
| `/api/consultations/{id}/reply`, `.../ignore` | `POST` | Answer (`expected_revision`, `idempotency_key`, `option_id` and/or `message`) or dismiss a consultation. |
| `/api/notifications/{id}/read` | `POST` | Mark an `agent_notification` read. |
| `/api/bundles`, `/api/bundles/actor`, `/api/bundles/capacity` | `GET` / `POST` | Inspect applied flowset bundles or publish live actor/capacity revisions. |
| `/api/projects/reconcile` | `POST` | Reload mounted `.firestorm/` bundles from trusted refs. |
| `/api/instance`, `/api/instance/bundles` | `GET` / `POST` | Read admission state and instance policy or save a new `instance.star` revision. |
| `/api/watches/{id}`, `.../trigger`, `.../agents/{agent_id}` | `GET` / `POST` | Inspect standing watch turn tables, trigger sweeps, or view per-agent audits. |
| `/api/commands` | `GET` | Advisory slash-command catalog (`?project=owner/repo` or `?session_id=…`). |
| `/api/agent/{look,consult,notify,pr-review,repair,supervise,bundles,watchdog,goal,ci-diagnostics}` | `POST` | Activation-token-authenticated bridge routes backing the Pi extension tools. |

- **Capacity revisions:** `/api/bundles/capacity` patches only the supplied `slots`, `max_open`, or `allocation` fields. Supply at least one; when omitting `slots`, an `allocation` must include `tokens`. Fields declared as `storm.param` are writable only through the job’s Dynamic parameters.
- **Title pinning:** A director `PATCH` with `{"title": "..."}` pins the title unless `"title_pinned": false` is also sent. Unpinned conversations also derive titles from Pi's compaction summary with no extra model call.

## Event inspector (`/api/events`)

`GET /api/events` returns newest-first `events` and applied `filters`. Query parameters: `project` (`owner/repo`), `job_id`, `node` (graph node ID or scope like `pr:42`), `kind` (`trigger`, `decision`, `dispatch`, `verdict`, `lifecycle`, `reconcile`, `error`), `include_noop=1`, `graph=1`, and `limit` (1–200, default 60). Reconcile events are project-wide and excluded by a `job_id`-only filter.

See [Pull Request Events](pr-events.md) for payload contracts and `/api/watch-briefings`.

## Scoreboard (`/api/scoreboard`)

`GET /api/scoreboard` separates two concepts that `/scoreboard` renders independently:

- **`pending_questions` ("Waiting on you"):** Unanswered owner consultations with links and ages measured from each question's first notification. Reading a notification does not answer it.
- **`open` / `open_groups` ("Open pull requests"):** Dispatch workflow rows based on local records (not live Forgejo mergeability). The legacy `turn` value `"you"` maps to **Director turn** in the UI.

## Public pages (`/public/`)

Everything a public page needs is under `/public/`, so one prefix can be allowed through without a session. Each response is built field by field from an allowlist in `public_board.py` or `fishtank.py`; a field added to the console later stays private until it is added there.

| Route | What it shows |
| --- | --- |
| `/public/scoreboard` | The scoreboard's counts and timings, pull request numbers by turn, and tokens by model. |
| `/public/fishtank` | The floor: every storm's workflow, the agents at work on it, and four hours to replay. |
| `/public/fishtank.json` | The feed behind the fish tank, read at most once every two seconds however many ask. |

- **Published:** storm IDs, pull request and task numbers, timings, whose turn, review verdicts, model names, role names, and what sort of work a running agent is doing (`read`, `search`, `edit`, `test`, `build`, `send`, `shell`).
- **Kept for replay:** a pull request reviewed in the last four hours stays in the feed after it closes, marked with when it left. Live, it is not counted as open.
- **Not published:** titles, repository names, forge links, session IDs, commands, tool names, reasons, errors, owner questions, and money.

The deployed proxy serves `/public/` to anyone, read-only and with every identity header and cookie removed. Anything the console serves under that prefix is open to the world.

## Continuing a local Pi session (`import-session`)

Upload a local Pi `.jsonl` transcript (copies transcript only — not local checkout, credentials, or Pi config; starts no model turn until woken):

```sh
bazel run //projects/firestorm:firestorm -- import-session path/to/session.jsonl \
  --project arrdem/source --title 'Follow-up' --apex --url "$FIRESTORM_URL"
```

- Pass `--mode investigate` for a read-only checkout, or `--mode summit --apex` for a read-only Apex session.
- Equivalent JSON API: `POST /api/conversations/import` with `{project, session_jsonl, title?, mode?, apex?}` (max 24 MiB, returns `201`).

## Repeat review findings (oscillation guard)

Set `FIRESTORM_EMBEDDING_URL` on the dispatcher to an OpenAI-compatible embeddings endpoint (`FIRESTORM_EMBEDDING_MODEL` defaults to `qwen3-embedding:latest`; `FIRESTORM_EMBEDDING_API_KEY` is optional):

- Before publishing `REQUEST_CHANGES`, Firestorm compares each P0/P1 finding against findings published on earlier heads of that PR.
- If similarity meets `FIRESTORM_EMBEDDING_THRESHOLD` (default `0.80`), or `FIRESTORM_EMBEDDING_SHARED_FILE_THRESHOLD` (default `0.75`) with a shared cited file, Firestorm withholds the verdict, skips automated repair, logs `review_finding_oscillation`, and opens one owner consultation per PR head.
- When embeddings are unset or unavailable, publication proceeds normally without vectors.

## Finding quality labels & offline evaluation (`firestorm-findings`)

Annotate sessions, submitted reviews, or individual P0/P1 findings in the transcript **Quality labels** UI or via `POST`/`GET` `/api/labels` and `DELETE /api/labels/{id}` (`subject_kind`, `subject_ref`, `namespace`, `label`, optional `session_id`, `job_id`, `note`, `metadata`, `labeled_by`):

```sh
bazel run //projects/firestorm:firestorm-findings -- reviews --db state.sqlite3 --pr 42
bazel run //projects/firestorm:firestorm-findings -- label --db state.sqlite3 \
  --session-id <activation_id> --subject-ref '<command_id>#finding-1' --label contrived
bazel run //projects/firestorm:firestorm-findings -- eval --db state.sqlite3 --no-embeddings
bazel run //projects/firestorm:firestorm-findings -- export --db state.sqlite3 --out /tmp/findings.jsonl
```

- `eval` scores `review_finding_quality` (`contrived` positive, `genuine_p1` negative), refuses conflicting binary labels, and requires a structural score of `1.0` alongside any embedding match. It never alters live publication.
- `agent-label --db state.sqlite3 --url http://127.0.0.1:8766 --review-id <command_id>` collects provisional text-only proposals in `review_finding_quality_agent` (human-confirmed labels stay in `review_finding_quality`). Scrub exported JSONL before sharing.
