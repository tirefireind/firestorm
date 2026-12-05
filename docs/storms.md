# Storms and the Storm Starlark API

A **storm** is a managed line of agentic work in Firestorm: an autonomous coordinator (`prime`) driving a goal across working branches, pull requests, and tracked burndown ledgers; an interactive coding or investigation conversation (`implementer`); an instance-wide operator session (`summit` / Apex); or a standing watch (`review_minion`, `mend_minion`, `rebase_minion`, `watchdog_minion`).

This document covers the two halves of working with storms:

1. **The Storm Starlark DSL** — authoring `Stormfile` bundles (`storm.*`, `duration.*`, `source.*`, `attr.*`), reusable minion rules (`defs/minions.star`), prime actions (`prime_actions.star`), and trampolined state machines (`storm.machine`, `storm.record`, `step.*`).
2. **The Storm API Outline** — inspecting, steering, conversing with, consulting, and live-tuning storms across the Pi extension, Director/Apex MCP (`firestorm-mcp`), Lookout MCP (`/mcp`), and the HTTP JSON console API.

For general Starlark DSL design principles across this monorepo, see [`docs/starlark-dsls.md`](../../../docs/starlark-dsls.md). For standing watch operations and admission details, see [`watches.md`](watches.md).

---

## 1. Storm Starlark (`Stormfile` & `defs/*.star`)

### Evaluation & Content-Addressed Bundles

Evaluating a `Stormfile` executes zero side effects, opens zero network connections, and resolves zero secrets:

1. **Hermetic evaluation (`firestorm-bundle check` / `build`):**
   - Evaluates the `Stormfile` and its `load()`ed `.star` libraries in a restricted, deterministic Starlark sandbox (no inline SQL anywhere in `.star` or `.py`, enforced by `test_inline_sql`).
   - Validates every `storm.rule` target's attributes against its `attr.*` schema.
   - Hashes and embeds referenced prompt files (`storm.prompt`) into content-addressed bundle layers (`sha256:<hex>`), statically checking every Jinja2 template variable against the rule's declared `inputs` contract.
   - Preserves secrets (`storm.env_secret`, `storm.onepassword`) as symbolic descriptors—never plaintext—inside the manifest.
2. **Host-side installation & live revisioning (`firestorm-bundle apply` & `revise_*`):**
   - Verifies that every referenced environment variable and `op://` item resolves on the host before writing `<instance>/bundles/<digest>` and advancing `<instance>/bundles/active/<flowset>.json`.
   - Running activations stay pinned to the immutable `manifest_id` they launched with. Live edits to an actor's prompt, model, tier, thinking budget, timeouts, or pool capacity construct a new content-addressed bundle naming `parent` in `manifest.revisions` and atomically swing the active pointer.

```sh
bazel run //projects/firestorm:firestorm-bundle -- check path/to/Stormfile
bazel run //projects/firestorm:firestorm-bundle -- build path/to/Stormfile -o .tmp/session/bundle
bazel run //projects/firestorm:firestorm-bundle -- apply path/to/Stormfile --instance "$FIRESTORM_INSTANCE_ROOT" --env-file ~/.config/firestorm/firestorm-review.env
```

### Four-Section `Stormfile` Layout

Every `Stormfile` reads top-to-bottom in four flat sections:

```python
# 1. Loads (Bazel-style labels: //projects/firestorm/defs:*, //pkg:file, or :file)
load("//projects/firestorm/defs:minions.star", "mend_minion", "prime", "rebase_minion", "review_minion", "watchdog_minion")

# 2. Repositories, Mounts & Identities
REPO = storm.repo(
    name = "contact-light",
    forge = "https://git.tirefireind.us",
    repo = "contact-light/source",
    clone = "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
    trusted_ref = "trunk",
)
DOCS = storm.mount("/home/user/Documents/hobby/contact-light/docs", read_only = True)
AUTHOR = storm.identity(
    login = "claude",
    token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"),
    name = "claude",
    email = "claude@claude.ai",
)
REVIEWER = storm.identity(
    login = "claude-reviewer",
    token = storm.env_secret("FIRESTORM_REVIEWER_TOKEN"),
)

# 3. Actor Bundles (Versioned Persona + Model Tier + Secret Env + Budgets)
critic_bundle = storm.actor(
    name = "critic",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/critic.md.j2"),
    skill = storm.skill(REPO, ".claude/skills/pr-review/SKILL.md"),
    budget = storm.budget(elapsed = duration.hours(2)),
    timeouts = {"default": duration.minutes(30), "bash": duration.minutes(15)},
)

implementer_bundle = storm.actor(
    name = "implementer",
    role = "mender",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/implementer.md.j2"),
    env = {"EMB_TOKEN": storm.onepassword("op://vault/item/field")},
    budget = storm.budget(elapsed = duration.hours(6)),
    timeouts = {"default": duration.minutes(30), "bash": duration.hours(1)},
)

prime_bundle = storm.actor(
    name = "prime",
    role = "prime",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "apex"),
    template = storm.prompt("prompts/prime.md.j2"),
    timeouts = {"default": duration.minutes(2)},
)

# 4. Targets, Triggers & Single Terminal storm.apply([...])
cl_rebase = rebase_minion(name = "cl-rebase", repo = REPO, identity = AUTHOR, sinbin_ledgers = [])
cl_review = review_minion(name = "cl-review", repo = REPO, critic = critic_bundle, identity = REVIEWER, mounts = [DOCS])
cl_tasks = mend_minion(name = "cl-tasks", repo = REPO, mender = implementer_bundle, identity = AUTHOR, review_ref = cl_review, rebase_ref = cl_rebase)

cl_prime = prime(
    name = "cl-prime",
    repo = REPO,
    head = prime_bundle,
    minion_ref = cl_tasks,
    review_ref = cl_review,
    rebase_ref = cl_rebase,
    mounts = [DOCS],
    allocation = storm.allocation(4, implementer = 4, finisher = 2, prime = 1),
)

storm.apply([
    storm.flowset(
        name = "contact-light",
        flows = [cl_rebase, cl_review, cl_tasks, cl_prime],
        triggers = [
            storm.trigger(
                target = cl_review,
                source = source.forgejo_pulls(REPO, REVIEWER, active_within = duration.hours(72)),
                on = [storm.timer(duration.minutes(5)), storm.webhook(REPO, ["pull_request", "pull_request_sync"])],
            ),
        ],
    ),
])
```

### Namespace Reference

#### `storm.*` Constructors

| Constructor | Signature | Purpose |
| --- | --- | --- |
| `storm.repo` | `(name, forge, repo, clone, trusted_ref = "trunk")` | Declare a Git repository (`owner/name`) and its trusted base ref. |
| `storm.mount` | `(path, read_only = True)` | Bind an absolute host path into sandboxed activations. |
| `storm.identity` | `(login, token, name = None, email = None)` | Forge account and secret token used for commits, PRs, and reviews. |
| `storm.env_secret` | `(var_name)` | Reference a host environment variable resolved only at apply/launch. |
| `storm.onepassword` | `(op_ref)` | Reference an `op://vault/item/field` secret resolved on the host (sandboxes never receive `OP_SERVICE_ACCOUNT_TOKEN`). |
| `storm.model` | `(ref, thinking = None, parameters = None, tier = None)` | Select `"provider/model"`, optional thinking effort, sampling parameters (`temperature`, `top_p`, `top_k`, `max_tokens`, `max_output_tokens`, `presence_penalty`, `frequency_penalty`, `seed`), and cost tier (`"classical" \| "fast" \| "workhorse" \| "apex"`). |
| `storm.prompt` | `(path)` | Embed a packaged or Stormfile-relative Jinja2 prompt template. |
| `storm.skill` | `(repo, path)` | Name a repository-relative skill read from `trusted_ref`. |
| `storm.budget` | `(elapsed = None)` | Wall-clock activation budget (`duration.*`). |
| `storm.allocation` | `(tokens, **buckets)` | Shared assignment-token pool for a `prime` and optional per-bucket ceilings (`implementer`, `finisher`, `prime`). |
| `storm.actor` | `(name, role, model, template, skill = None, skills = None, env = None, budget = None, timeouts = None)` | Package a versioned persona, model, narrow secret `env`, budget, and per-tool deadlines. |
| `storm.function` | `(label, name)` | Pin a public module function by label and exported name. |
| `storm.machine_ref` | `(label, name)` | Pin an exported state machine for an adapter's decision. |
| `storm.rule` | `(name, attrs, implementation = ..., resources = {}, inputs = {}, key = None, supersedes = None, ...)` | Define a reusable target constructor. A pull flow's `implementation(ctx)` runs by deterministic replay. Built-in adapters declare their available decisions and bindings on the same rule. |
| `storm.action` | `(implementation, args = {}, doc = "", aliases = [], name = None)` | Expose a `storm.function` on `firestorm_supervise` for targets of a rule or flow. |
| `storm.trigger` | `(target, source, on)` | Wire a standing minion `target` to a `source.*` and one or more `storm.timer` / `storm.webhook` schedules. |
| `storm.timer` | `(every)` | Poll trigger firing at `duration.*` intervals. |
| `storm.webhook` | `(repo, events)` | Forgejo webhook trigger matching `events`. |
| `storm.view` | `(name, source, every, doc = "")` | Periodic read-only source projection (for example `chit_frontier`). |
| `storm.flowset` | `(name, flows, triggers = [], views = [], pipeline = [])` | Group targets, triggers, and views and run `pipeline` transforms over every target. |
| `storm.apply` | `(flowsets)` | Terminal declaration (called once in the root `Stormfile`; inert in `load()`ed modules). |

#### `duration.*`, `source.*`, and `attr.*`

- **`duration.*`:** `duration.minutes(n)`, `duration.hours(n)`, `duration.days(n)`.
- **`source.*`:**
  - `source.forgejo_pulls(repo, identity, active_within = None, exclude_labels = [])`
  - `source.midden_flakes(repo, url, token)`
  - `source.sinbin_entries(repo, path)`
  - `source.chit_frontier(mount)`
  - `source.tattle_plan(path, mount = None)`
- **`attr.*` (schemas on `storm.rule` and `storm.action`):**
  `attr.repo`, `attr.actor_bundle`, `attr.prompt`, `attr.identity`, `attr.mount_list`, `attr.int(min, max)`, `attr.bool`, `attr.string(values, min_len, max_len, pattern, strip)`, `attr.string_list(min_len, max_len, pattern)`, `attr.object(check)`, `attr.duration`, `attr.ref(rule)`, `attr.ref_list(rule)`, `attr.allocation`, `attr.workflow`, `attr.review_panel`.
- **Flow resources.** A rule's `resources` map names pure functions called with the target's attributes and pull snapshot. The flow reads their returned values from `ctx.resources`.

#### Built-in rules

Load these constructors from `//projects/firestorm/defs:minions.star`.

- **`rebase_minion`** tries Git, Mergiraf, Gazelle, and ledger resolution before assigning residual conflicts to a `resolver`. `resolve_within` bounds the assignment. Publication checks the head lease.
- **`review_minion`** admits pull requests through the applied turn policy, then runs a single `critic` or replays a configured workflow.
- **`mend_minion`** assigns repair and follow-up turns to a `mender`, delegates conflicts to `rebase_ref`, and tracks whether the original item clears during post-merge burn-in.
- **`watchdog_minion`** samples storm scorecards and starts an `auditor` with the configured thresholds and authority.
- **`prime`** supplies the coordinator actor, allocation pool, branch prefix, and attached minion references for a storm. The Mirror renders the applied targets and decision topology.

#### Starlark review workflows

A `review_minion` can use a public Starlark `workflow` function in place of a single critic.
The admission chart uses the rule's review policy. The workflow selects reviewers, combines
their results, and decides what to publish. Replace `cl_review` in the example above with these
actor and target declarations.

```python
integration = storm.actor(
    name = "integration-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("prompts/review_report.md.j2"),
)

schema = storm.actor(
    name = "schema-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("reviewers/schema.md.j2"),
)

cl_review = review_minion(
    name = "cl-review",
    repo = REPO,
    identity = REVIEWER,
    workflow = storm.function("//projects/firestorm/defs:review.star", "review_workflow"),
    workflow_options = struct(
        reviewers = [
            struct(
                name = "integration",
                actor = integration,
                instructions = "Trace changed components through their normal entry points.",
            ),
            struct(
                name = "schema",
                actor = schema,
                globs = ["**/*.sql"],
                deadline = duration.hours(1),
                retry = struct(attempts = 2, initial = duration.minutes(1), cap = duration.minutes(5)),
            ),
        ],
    ),
)
```

Put this Jinja template at `reviewers/schema.md.j2` beside the Stormfile.

```jinja2
Review PR #{{ pr }} at {{ head_sha }} for schema compatibility.
Inspect `git diff {{ patch.from_sha }} {{ patch.to_sha }}`.
Check upgrades from existing databases and preservation of old rows.
```

At build time Firestorm resolves `storm.prompt(...)` from the Stormfile directory or its packaged
templates and stores the content in the bundle by digest. The selected actor renders the bundled
template with the pinned PR context and workflow inputs, including `patch`, `novelty`, and
`instructions`. The runner accepts a version-1 JSON report through
`firestorm_submit_review(report = ...)`. A report contains `findings`, optional `checks`, and
optional `limitations`. Findings have severity, path, start and end lines, title, evidence, and an
optional suggestion. The bridge records the report against the assigned PR and head.

`ctx.attr` contains the target attrs, with reviewer records available as
`ctx.attr.workflow_options.reviewers`. `ctx.event["change"]` carries the full patch and prior-review
Git evidence. The bundled workflow selects incremental novelty when the previous reviewed head is
an ancestor, the base is unchanged or advanced, the merge base is unchanged, and the previous
review used the same bundle. A first
review or an incomparable snapshot uses the full patch. Rename entries carry both paths. Patch
text carries a `truncated` flag, and reviewers can read the pinned checkout for more context.

`ctx.actions.spawn_actor(key, actor, inputs = {}, deadline = ..., retry = ...)` declares a future
for an actor bundle on the target. The required deadline starts when the host first sees the
effect and covers queueing and all attempts. `retry.attempts` counts the initial attempt.
`retry.initial` and `retry.cap` set the retry backoff.

`ctx.actions.await_all(keys)` suspends the run until those futures settle. On replay it returns the
results in requested order. Each result has `state` and `report`. Failed and expired futures have a
null report. Stable keys preserve successful results across restarts. Settled actors and due
retries resume webhook-only flows as well as timer-driven flows. A deterministic program error
fails the run and records the reason. The bundled workflow records a no-verdict result when a
nonempty patch matches no reviewer.

`ctx.item.post(result, publish, max_body_chars)` records the combined result with `verdict`,
`summary`, and Markdown `body`. The Starlark workflow chooses when to publish and bounds the body.
The Forgejo adapter checks the PR snapshot and posts at most one review per run. A fast-forward
of the base preserves in-flight reviewers when its merge base stays the same. A rewritten base
fences their results.

#### Project-defined pull flows

Define a new rule in a project library when a built-in target's attributes no longer fit. The
same `storm.flowset` can apply native targets and custom pull flows. Put this example in
`defs/pull_snapshot.star` under the directory containing the Stormfile.

```python
def remember(ctx):
    ctx.actions.done({"pr": ctx.item.number, "head": ctx.item.head})

def identity(pr):
    return "%d@%s" % (pr.number, pr.head)

pull_snapshot = storm.rule(
    name = "pull_snapshot",
    implementation = storm.function(":defs/pull_snapshot.star", "remember"),
    attrs = {"repo": attr.repo(mandatory = True), "identity": attr.identity(mandatory = True)},
    key = storm.function(":defs/pull_snapshot.star", "identity"),
)
```

In the Stormfile, load `pull_snapshot`, call it with `repo = REPO` and `identity = REVIEWER`,
then attach a `storm.trigger` from `source.forgejo_pulls(REPO, REVIEWER)`. A custom flow can also
spawn actors or publish through the same replay effects as the reviewer panel.

Run identity is scoped to the work item, its head, and its base ref. The optional `key` function
refines that identity within the snapshot fence. A proven fast-forward of the same base ref can keep
the run when it preserves the reviewed diff and its declared identity. Use `supersedes` to group
runs whose older in-flight work should stop. A failed run is terminal for its bundle revision.
Rebinding to a corrected revision makes the same snapshot eligible again.

For a mend minion attached to a prime, `merge` defaults to `"auto"`, the same default as a prime
with saved settings. Set `merge = "director"` to require the director to land the pull request.
The supervisor's `merge_phase` and `release_orphan_hold` decisions can defer an effect within host
limits. The host requires an owned working base, independent approval, green CI, and the absence of
a hold or a pending restack before merging. It releases a hold only on an owned pull with no active
lease or session. A rebase decision can choose escalation, and the host only publishes a clean Git
result or starts the resolver for actual conflicts.

### Saved chart retirement

Saved graph revisions and the bundled chart seeds still use `node`, `edge`, `source`, and
`persona_template`. Keep this compatibility reader while migrating standing jobs to applied
Stormfile triggers and prime invocations to native settings. On the first bind to a matching applied
target, Firestorm imports saved configuration and preserves operator controls such as dry-run and
scope filters. A saved branch prefix stays in use when the applied repair target omits it, so
in-flight pull requests keep their branch ownership. New applied repairs default to a `firestorm/`
namespace when their target leaves the prefix blank. A standalone project can be migrated by applying its Stormfile and checking that
each dispatch-managed job binds to its target and keeps its project, identity, and work scope.

Before removing the old editor and seed paths, inventory active jobs with saved graph revisions,
migrate each one, and verify that launching and resuming both standing jobs and prime invocations
works with only native settings. Keep immutable graph revisions readable in history. Remove the
legacy runtime after the dispatcher no longer binds active jobs to those revisions and the upgrade
tests cover both already-migrated and imported jobs.

---

## 2. Trampolined State Machines (`storm.machine`, `storm.record`, `step.*`)

Applied review and mend adapters bind their turn charts through
`decisions = {"turn": storm.machine_ref(label, name)}`. The chart receives two typed records,
one for current forge and activation observations and one for effective policy. A scope check
can return `observe` to request detailed evidence, after which the chart selects the turn.
Each recorded decision includes its interpreter path and the pinned definition that ran.
The oplog validator labels statistics inferred from older activation logs separately.

Turn policies (`defs/review_turn.star`, `defs/mend_turn.star`) and consultation lifecycles (`src/firestorm/charts/consultation.star`) are written as **ordinary Starlark functions**, never as explicit `transition(src, event, dst)` edge tables:

- **States are functions:** Each phase is `def <state>(...):`.
- **Transitions are function returns:** Returning another state function (`return wait_quiet`, `return follow_up`, `return resolved`) jumps to that state on a bounded 64-step in-Starlark trampoline with zero call-stack growth.
- **Typed input records (`storm.record(**defaults)`):** Coerce incoming dicts/structs into attribute-accessible Starlark `struct`s with defaults filled and unknown/misspelled fields rejected immediately.
- **Explicit settlements (`step.*`):**
  - `step.wait(turn, reason, tier = "classical", **extra)` — hold/wait in the current state (`kind = "wait"`, `dispatch = False`).
  - `step.classical(turn, reason, **extra)` — execute a `$0` classical reflex in the current state (`kind = "active"`, `tier = "classical"`).
  - `step.dispatch(turn, reason, tier = "workhorse", **extra)` — launch an actor activation in the current state (`kind = "active"`, `dispatch = True`).
  - `step.done(turn = "director", reason = "", **extra)` / `step.terminal()` — terminal completion (`kind = "terminal"`).
  - `step.escalate(reason, turn = "director", **extra)` — escalate to the `director` state (`kind = "escalated"`).
  - `step.out_of_scope(reason)` / `step.reject(event)` — filter out-of-scope items or reject invalid events.

```python
PullObservation = storm.record(head_age_seconds = 0)
ReviewPolicy = storm.record(quiet_seconds = 300)

def quiet(pr, policy):
    if pr.head_age_seconds < policy.quiet_seconds:
        return step.wait(turn = "settling", reason = "head moved recently")
    return ready

def ready(pr, policy):
    return step.dispatch(turn = "reviewer", reason = "head is quiet")

quiet_turn = storm.machine(name = "quiet_turn", entry = quiet, args = [PullObservation, ReviewPolicy], decision = True)
```

The analyzer derives graph edges from the functions and checks that each path can settle. A
turn decision starts from its entry state with fresh observations each sweep. Firestorm records
the states the interpreter actually visited in `decision_chart_trace` with the pinned chart
definition. Persistent event-driven state machines, such as consultations, advance from the
recorded state and keep their transition history separately.

---

## 3. Storm API Outline

Firestorm exposes four coordinated surfaces over the same SQLite stores and runner sockets:

### A. In-Session Pi Extension Tools (`pi/src/index.ts`)

Sandboxed Pi activations load only Firestorm's extension; `runtime/activation.py` allowlists tools strictly by role:

| Tool | Granted Roles | Capabilities |
| --- | --- | --- |
| `firestorm_log` | `critic`, `mender`, `implementer`, `supervisor`, `watchdog`, `search` | Append structured progress notes to the session feed. |
| `firestorm_consult` | `mender`, `implementer`, `supervisor` | File or revise a structured consultation (`decision_needed`, `understanding`, `unresolved_reason`, `options[]`, `blocked_scope`) and receive answered decisions. |
| `firestorm_ci_diagnostics` | `critic`, `mender`, `implementer`, `supervisor` | Inspect Forgejo Actions step status and bounded Kubernetes CI runner pod logs. |
| `firestorm_look` | `implementer`, `supervisor`, `watchdog` | Read storm summaries, sessions, transcripts, pull requests, consultations, efficacy, audits, bundles, projects, and models. An Apex can use `overview` to discover storms across all projects in its Firestorm instance and `storm` with `job_id` to inspect one before or after its first sweep. Storm summaries include `project` and `project_forge`. |
| `firestorm_submit_review` | `critic` | Submit a bound PR verdict (`approve \| request_changes \| no_verdict`), optional `max_severity` (`none \| P2 \| P1 \| P0`; non-blocking `none`/`P2` `request_changes` are rejected), and `ci_unrelated`. |
| `firestorm_submit_repair` | `mender`, `search` | Submit a repair outcome (`pr_opened \| updated \| no_fix \| no_change`), `pr` number, `summary`, and `root_cause` (or `slice \| finding \| none` for spare searches). |
| `firestorm_supervise` | `supervisor` | Execute schema-validated actions from `bundles/prime_actions.star` plus any custom `storm.action(...)` declared on the applied rule/target (see below). |
| `firestorm_bundles` | `supervisor` | `read` applied bundles, `revise_actor` (`model`, `tier`, `thinking`, `budget_seconds`, `timeouts`, `template_source`), and `revise_capacity` (Apex). |
| `firestorm_watchdog` | `watchdog` | Record efficacy findings, prune deadlocks, or re-drive stalled primes within configured `authority`. |

#### `firestorm_supervise` Actions (`bundles/prime_actions.star`)

- **Goal, Plan & Ledgers (every `supervisor`):**
  `grade_turn`, `steer_goal`, `queue_plan_item`, `discard_plan_items`, `track_ledger`, `untrack_ledger`, `exempt_ledger_rows` (requires an answered consultation), `finish` (guarded against open tasks/PRs, un-burned-in ledger debt, and unanswered consultations).
- **Tasks, Branches, Pulls & Child Primes (every `supervisor`):**
  `spawn_task` (supports `slices` row leases and `test_policy`), `stop_task`, `create_branch`, `adopt_branch`, `refresh_trusted_ref`, `open_pull`, `edit_pull`, `close_pull`, `rebase_pull`, `rerun_ci`, `request_review`, `dismiss_review`, `record_external_incident`, `attach_minion`, `invoke_minion`, `spawn_supervisor`, `stop_supervisor`.
- **Cross-Storm, Interactive Conversations & Consultations (Apex `summit` sessions):**
  Use the `job` argument to act on storms across the instance by their listed IDs. Lifecycle actions apply to standing watches as well as goal-driven storms. Goal and plan actions apply to primes. `send_storm_message` can address a running session directly with `session_id` or send a notice to a prime. Use the stable conversation ID to address a loose session.

### B. Director / Apex MCP (`firestorm-mcp`, `firestorm.mcp`)

The external MCP server for Apex agents and human directors is repository-scoped (`//projects/firestorm:firestorm-mcp`). Apex sessions launched inside Firestorm use the instance-wide Pi tools above.

| Tool | Purpose |
| --- | --- |
| `storms_list` | List goal-driven storms for the repository. |
| `conversations_list` / `conversation_inspect` | List the repository's conversations and inspect their project, state, optional storm attachment, and runner sessions. |
| `conversation_start` / `conversation_close` / `conversation_attach` | Start a conversation and get its direct console URL, close or cancel it, or change its storm attachment. |
| `conversation_steer` | Queue a director message or respond to a conversation's consultation. |
| `storm_inspect` | Full storm dossier: configuration, active sessions, open consultations, 24h `prime_duty`, `hotspots`, and AST-derived `statechart_dot`. |
| `watches_inspect` | Inspect standing watches (`cl-review`, `cl-mend`, `cl-isolated`, `cl-deliver`), admission queue, or trigger an immediate sweep. |
| `instance_policy` | Read or revise the instance-wide `instance.star` capacity/cost/priority policy. |
| `consultations_list` / `consultation_inspect` | List consultations (filterable by `job_id` and `state`) and read full options, message history, and decisions. |
| `storm_plan_read` / `storm_plan_write` | Read the Tattle plan graph at its current cursor or append/claim/complete/block/release items idempotently. |
| `storm_lifecycle` | `instantiate_template`, `play`, `pause`, `stop`, `archive`. Existing `start_conversation` and `close_conversation` callers continue to work. |
| `storm_steer` | `goal`, `subgoals`, `session_message` (auto-resolving a live runner session when `session_id` is omitted), `consultation_reply`, `consultation_ignore`. |
| `storm_tune_bundle` | `read`, `revise_actor` (`model`, `tier`, `thinking`, `budget_seconds`, `timeouts`, `template_source`), `revise_capacity` (`slots`, `max_open`, `allocation`). |
| `storm_act` | Queue any validated `prime_actions.star` action directly onto a storm's dispatcher mailbox. |

### C. Lookout MCP (`/mcp` on Web Console, `firestorm.lookout`)

Stateless Streamable-HTTP MCP endpoint served directly by `firestorm` at `http://<host>:<port>/mcp`:

- **Read tools:** `overview`, `conversations`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`, `consultations`, `consultation`, `efficacy` (scorecard + `prime_duty` + `hotspots` + `statechart_dot`), `agent_audit` (resource leases joined with Tattle lines).
- **Write tool:** `trigger_sweep(watch_id, reason, retry?)`.

### D. HTTP JSON Console & Bridge Endpoints

| Endpoint | Method | Purpose |
| --- | --- | --- |
| `/api/agents` | `POST` | Start a loose conversation (`implementer`, `investigate`, or `summit`) or a `prime` storm. Returns a direct `url` and a stable resource ID. |
| `/api/conversations/{conversation_id}` | `GET` / `PATCH` | Read a conversation or set `storm_id` to a storm in its project. Set `storm_id` to null to detach. |
| `/api/conversations/{conversation_id}/close` | `POST` | Close or cancel a conversation while preserving its transcript. |
| `/api/supervisors` | `POST` | Create a goal-driven supervisor storm with optional initial subgoals and readable mounts. |
| `/api/jobs` | `GET` / `POST` | List jobs or instantiate a packaged source chart. |
| `/api/jobs/{job_id}` | `GET` | Storm overview, sessions, tracked ledgers, and consultation summary. |
| `/api/jobs/{job_id}/goal` / `.../subgoals` | `POST` | Restate a storm's objective or subgoal list. |
| `/api/jobs/{job_id}/conversations/{session_id}/close` | `POST` | Cleanly close an interactive implementer conversation. |
| `/api/sessions/{session_id}/messages` | `POST` | Queue an idempotent director message (with optional image attachments) to a session. |
| `/api/consultations/{id}/reply` / `.../ignore` | `POST` | Answer a consultation (structured `option_id` or free-text `message` at `expected_revision`) or dismiss it. |
| `/api/bundles`, `/api/bundles/actor`, `/api/bundles/capacity` | `GET` / `POST` | Inspect applied flowset bundles or publish live actor/capacity bundle revisions. |
| `/api/instance`, `/api/instance/bundles` | `GET` / `POST` | Read admission state and instance policy or save a new `instance.star` revision. |
| `/api/watches/{watch_id}`, `.../trigger`, `.../agents/{agent_id}` | `GET` / `POST` | Read standing watch turn tables, trigger sweeps/webhooks, or inspect per-agent resource/ledger audits. |
| `/api/agent/{look,consult,pr-review,repair,supervise,bundles,watchdog,goal,ci-diagnostics}` | `POST` | Activation-token-authenticated bridge routes backing the Pi extension tools. |
