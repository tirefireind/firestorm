# Storms and the Storm Starlark API

A **storm** is a managed line of autonomous agentic work in Firestorm defined in Starlark: a goal-driven coordinator (`prime`) driving work across branches, pull requests, and tracked burndown ledgers, or a standing watch (`review_minion`, `mend_minion`, `rebase_minion`, `watchdog_minion`).

**Detached chat sessions** (`/conversations/{id}`) are separate from storms and are the default when starting a new session in a project. A project may have zero `Stormfile`s and zero storms bound to it — chat sessions still launch and operate cleanly without attaching to or displaying any storm.

### Product Flow

1. **Cold boot:** Start Firestorm with zero projects and zero storms.
2. **Configure a project:** Register a host checkout path (origin supplies forge, repo, and `trusted_ref`). Set `stormfile_path` to `.firestorm` for repo-level storms, or leave it empty for a chat-only project.
3. **Start a detached chat session (default):** Opens `/conversations/{id}` on its own branch with coding tools (`read/edit/write/bash`) **and** Apex control-plane tools (`firestorm_look`, `firestorm_supervise`, `firestorm_bundles`).
4. **Author Stormfiles on the trusted branch (or apply global storm graphs):** Use `storm.current_repo()` and `load()` to declare standing watches and repo-scoped templates. The dispatcher reconciles changes from that branch automatically.
5. **Launch and iterate:** Explicitly launch storms against a repo-scoped or global Starlark template and steer/inspect them from your detached chat session.

This document covers the two halves of working with storms:

1. **The Storm Starlark DSL** — authoring `Stormfile` bundles (`storm.*`, `duration.*`, `source.*`, `attr.*`), reusable minion rules (`defs/minions.star`), prime actions (`prime_actions.star`), and trampolined state machines (`storm.machine`, `storm.record`, `step.*`).
2. **The Storm API Outline** — inspecting, steering, conversing with, consulting, and live-tuning storms across the Pi extension, Director/Apex MCP (`firestorm-mcp`), Lookout MCP (`/mcp`), and the HTTP JSON console API.

For general Starlark DSL design principles across this monorepo, see [`docs/starlark-dsls.md`](../../../docs/starlark-dsls.md). For standing watch operations and admission details, see [`watches.md`](watches.md).

---

## 1. Storm Starlark

### Repo-level layout

Set the project's **Stormfile path** in [Projects](/projects) to `.firestorm`. A typical layout:

```text
.firestorm/
  review.star
  mend.star
  defs/
    helper.star
```

Firestorm discovers top-level `*.star` files in filename order, plus a file named `Stormfile`
if present. It skips `_*.star` helpers and does not descend into subdirectories. Load helpers
explicitly with `load(".firestorm/defs/helper.star", "symbol")`, and load Firestorm's packaged rules
with labels such as `@firestorm//defs:minions.star`. Each entrypoint calls `storm.apply(...)` once;
all its flowsets and triggers go into one bundle. Flowset names and flow target names cannot
collide across files. If compilation fails, reconciliation leaves the previously applied bundle in place.

A missing directory on the trusted branch, or one with no committed entrypoints, reconciles to zero
storms. Keep entrypoints out of Git's `export-ignore` rules: if staging omits a committed
entrypoint, reconciliation reports an error and keeps the active bundle.
A single-file path such as `Stormfile` or `.firestorm/review.star` still evaluates just that file.
An empty path never discovers either layout, even if both exist.

### Firestorm's shipped Starlark

The [`//projects/firestorm/starlark` Bazel package](../starlark/BUILD.bazel) owns the shipped Starlark:
`defs/` holds the rule library, its state machines (including the consultation lifecycle) and the
ledger readers; `bundles/` holds the preludes and the instance policy's first revision. Its
`firestorm_starlark/` directory is a Python resource namespace
shared by Bazel runfiles and the Firestorm wheel. The physical path is not a Stormfile load label:
continue to use `@firestorm//defs:<file>` or the existing `//projects/firestorm/defs:<file>` alias.
Installed bundles replay the sources captured in their manifests. The example Stormfiles in
[`storms/`](../storms/) are not inputs to the shipped resource package; copy one to start.
See [Testing Firestorm Starlark](../starlark/testing/README.md) for Bazel imports and ordered scenario replay.

### Evaluation & Content-Addressed Bundles

Evaluating a `Stormfile` executes zero side effects, opens zero network connections, and resolves zero secrets:

1. **Hermetic evaluation (`firestorm-bundle check` / `build`):**
   - Evaluates each entrypoint and its `load()`ed `.star` libraries in a restricted, deterministic Starlark sandbox (no inline SQL anywhere in `.star` or `.py`, enforced by `test_inline_sql`).
   - Validates every `storm.rule` target's attributes against its `attr.*` schema.
   - Hashes and embeds referenced prompt files (`storm.prompt`) into content-addressed bundle layers (`sha256:<hex>`), statically checking every Jinja2 template variable against the rule's declared `inputs` contract.
   - Preserves secrets (`storm.env_secret`, `storm.onepassword`) as symbolic descriptors—never plaintext—inside the manifest.
2. **Host-side installation & live revisioning (`firestorm-bundle apply` & `revise_*`):**
   - Verifies that every referenced environment variable and `op://` item resolves on the host before writing `<instance>/bundles/<digest>` and advancing `<instance>/bundles/active/<flowset>.json`.
   - Running activations keep the settings they launched with. The legacy `revise_*` tools construct a new content-addressed bundle and swing the active pointer; settings declared with `storm.param` instead use the durable override layer below.

```sh
bazel run //projects/firestorm:firestorm-bundle -- check path/to/repo/.firestorm
bazel run //projects/firestorm:firestorm-bundle -- build path/to/Stormfile -o .tmp/session/bundle
bazel run //projects/firestorm:firestorm-bundle -- apply path/to/repo/.firestorm --instance "$FIRESTORM_INSTANCE_ROOT" --env-file ~/.config/firestorm/firestorm-review.env
```

### Dynamic parameters

Declare a parameter once and pass it directly as a value, rather than using it in Starlark control flow:

```starlark
slots = storm.param("review-slots", "int", 3, min = 1, max = 8, doc = "Concurrent review turns.")
engine = storm.param(
    "review-engine", "model", storm.model("openai/gpt-6.2-sol", thinking = "high"),
    allowed = [storm.model("openai/gpt-6.2-sol", thinking = "high"), "openai/gpt-6.1-sol"],
)
# Pass slots to review_minion(slots = slots) and engine to storm.actor(model = engine).
```

`storm.param(name, kind, default, min=None, max=None, allowed=None, doc="")` supports `int`,
`float`, `bool`, `string`, and `model`. Numeric bounds are inclusive; field constraints also
apply (for example, review slots must be at least one). A string `allowed` list is an enum.
In a model `allowed` list, a ref string permits that model at any supported effort, while
`storm.model(...)` permits only that ref and effort. Runtime model selections cannot change
an actor's tier or provider-specific parameters.

Parameters can be bound to actor model fields, prime allocation tokens with fixed bucket limits,
and operational scalar attributes (custom rules opt in with `attr.int(tunable = True)` or the
corresponding `attr.float`, `attr.bool`, or `attr.string`). Repository trust, mounts, secrets,
and other structural fields are not runtime inputs. Definitions and defaults come from the active
trusted bundle; overrides apply only to a job and its copy of its referenced targets, not to other
jobs using the same template or minion.

Use **Dynamic parameters** in job settings, or `GET /api/jobs/{id}/params` to see each parameter's
schema, override, effective value, and status. `PATCH` accepts e.g.
`{"values":{"review-slots":5},"reason":"More reviewer quota"}`; model values use
`{"ref":"provider/model","thinking":"high"}`. The whole patch must validate before any write.
Optionally include `expires_at` as a future ISO 8601 timestamp with a time zone. Use
`DELETE /api/jobs/{id}/params/{name}` to reset to the trunk default or remove an orphaned override.

Overrides live in the console's state database, not the bundle. The dispatcher picks them up on
rebind without restarting running agents. If trunk tightens the schema, out-of-range numbers are
clamped and incompatible values fall back to the new default (`clamped`). If trunk removes the
parameter, its override is `orphaned` and has no effect. Reconciliation never rewrites the saved
value; if trunk relaxes the constraints again, an unexpired override can take effect again.

### Four-Section `Stormfile` Layout

Every `Stormfile` reads top-to-bottom in four flat sections. [`storms/full.Stormfile`](../storms/full.Stormfile)
is a complete example.

```python
# 1. Loads (Bazel-style labels: //projects/firestorm/defs:*, //pkg:file, or :file)
load("//projects/firestorm/defs:minions.star", "mend_minion", "prime", "rebase_minion", "review_minion", "watchdog_minion")

# 2. Repositories, Mounts & Identities
REPO = storm.repo(
    name = "widget",
    forge = "https://forge.example.com",
    repo = "example/widget",
    clone = "ssh://git@forge.example.com/example/widget.git",
    trusted_ref = "main",
)
DOCS = storm.mount("/srv/widget/design-docs", read_only = True)
AUTHOR = storm.identity(
    login = "widget-bot",
    token = storm.env_secret("WIDGET_AUTHOR_TOKEN"),
    name = "widget-bot",
    email = "widget-bot@example.com",
)
REVIEWER = storm.identity(
    login = "widget-reviewer",
    token = storm.env_secret("WIDGET_REVIEWER_TOKEN"),
)

# 3. Actor Bundles (Versioned Persona + Model Tier + Secret Env + Budgets)
critic_bundle = storm.actor(
    name = "critic",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/critic.md.j2"),
    skill = storm.skill(REPO, "docs/review-checklist.md"),
    budget = storm.budget(elapsed = duration.hours(2)),
    timeouts = {"default": duration.minutes(30), "bash": duration.minutes(15)},
)

implementer_bundle = storm.actor(
    name = "implementer",
    role = "mender",
    model = storm.model("openai/gpt-6.1-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/implementer.md.j2"),
    env = {"EMBEDDINGS_TOKEN": storm.onepassword("op://vault/item/field")},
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
widget_rebase = rebase_minion(name = "widget-rebase", repo = REPO, identity = AUTHOR, sinbin_ledgers = [])
widget_review = review_minion(name = "widget-review", repo = REPO, critic = critic_bundle, identity = REVIEWER, mounts = [DOCS])
widget_tasks = mend_minion(name = "widget-tasks", repo = REPO, mender = implementer_bundle, identity = AUTHOR, review_ref = widget_review, rebase_ref = widget_rebase)

widget_prime = prime(
    name = "widget-prime",
    repo = REPO,
    head = prime_bundle,
    minion_ref = widget_tasks,
    review_ref = widget_review,
    rebase_ref = widget_rebase,
    mounts = [DOCS],
    allocation = storm.allocation(4, implementer = 4, finisher = 2, prime = 1),
)

storm.apply([
    storm.flowset(
        name = "widget",
        flows = [widget_rebase, widget_review, widget_tasks, widget_prime],
        triggers = [
            storm.trigger(
                target = widget_review,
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
| `storm.repo` | `(name, forge, repo, clone, trusted_ref = "trunk")` | Declare a concrete Git repository (`owner/name`) and its trusted base ref. |
| `storm.current_repo` | `()` | Return the registered project's `git_repo` descriptor when evaluating a project's `Stormfile` from `trunk`. |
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
| `storm.apply` | `(flowsets)` | Terminal declaration (called once per entrypoint; not allowed in `load()`ed modules during compilation). |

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

#### Visible Forgejo holds for mender follow-ups

The default follow-up lease is local to Firestorm. To require a Forgejo `wip` label
during task follow-ups, add `visible_follow_up_hold = True` to the
`mend_minion(...)` declaration. It uses `hold_label` (default `"wip"`), which must already be a
repository label writable by the minion’s existing identity. No reviewer
configuration or merge gate changes are needed.

The host acquires the label on the assigned pull request before starting the
follow-up. If that label is already present, even past the usual hold expiry,
the host leaves it alone and does not start the turn. The mender keeps the pull
request description current before submitting its outcome; it does not manage
the label. The host releases its own hold only after the runner stops, including
failed launches and recovery after a dispatcher restart. On an opted-in prime,
the older unowned-label sweep is disabled. Initial repairs and rebase effects
do not use this option.

Release uses Forgejo’s label timeline to check that the activation’s addition
has not been replaced. Forgejo does not offer a conditional label delete, so do
not manage the same hold concurrently with a running activation or use the
minion’s identity to add an out-of-band hold during acquisition.

#### Auto-merge into integration branches

A review minion can set `auto_merge_bases = ["integration"]` to opt in
specific branches. The default is no auto-merge, and `auto_merge_method` defaults
to `"squash"`. Firestorm refuses `trunk` and the repository's `trusted_ref` even
if listed explicitly. A separate [protected landing decision](watches.md#protected-landing)
can request a squash, but a Stormfile cannot grant the capability to execute it.

The watch can merge an unheld, mergeable PR when it posts or observes an approval
in scope. It requires its identity's current, non-dismissed approval at the exact
head, or the narrowly scoped host rebase handoff below. Drafts and dry runs are
never merged. A conflict resolution needs a new approval.
Forgejo enforces merge permissions and branch protections, including required checks.
Configure it to deny this identity merge access to human-gated branches: the Forgejo
API pins the head SHA but does not pin the base branch in the merge request.

Merge records are available under `merges` in watch status. After an automatic
merge or an observed merge of a tracked PR, Firestorm closes the owning detached
conversation if it has no other open PR in the repository.

#### Catching up approved task branches after a trusted-base fix

A prime can opt specific invocations into `catch_up_jobs = ["widget-goal"]` alongside
`rebase_ref`. New jobs on that list attach both mend and rebase. For an existing
job, verify the actual attachments and use `attach_minion rebase` if missing:
a template reference alone does not change an existing job's minion set.

The replayable `catch_up` decision in `defs/catch_up.star` requests a clean topic
replay for approved PRs with failing CI on an older base. It preserves green and
pending heads. This also covers a PR whose task finished `no_change` after
attributing the failure to the old base. The author must still own that exact
PR and unprotected task branch. Labelled, shared, held and busy topics are
ineligible. The host compares the replay with the clean merge tree and leases
only the topic head. Before opting in, provision the reserved repository label
`firestorm:catch-up` and include it alongside `wip` in the reviewer's
`hold_labels`. Only this effect may write the reserved label. Forgejo cannot
distinguish a duplicate label add from an acquisition, so catch-up must not
borrow a human's `wip`. Missing labels fail closed. The host verifies the
marker around publication and releases it immediately, including on refusal.
Review and CI must run on the new head. This grants no permission to merge,
update the trusted ref or relax the review watch's integration-base restrictions.
Remove the job from the list to revoke its catch-up write grant, even if its
rebase minion remains attached for other work.

A prime can override `decisions["catch_up"]` with a pinned machine named and
exported as `catch_up_v2`. The export name declares the host protocol; the
host traces four phases under the same `catch_up` decision slot:

| Phase | Facts and effect contract |
| --- | --- |
| `scope` | The observed pull, matching task records in any state, the branch task span, job config, and template attributes. `observe` requests the detailed evidence. This phase cannot start a rewrite. |
| `settled` | Exact PR ownership, holds, restack/ancestry observations, open branch edges, running workers, raw reviews, any exact-head verdicts selected by the bound reviewer, and individual CI contexts. `rebase` requests a replay of this head/base pair. |
| `publication` | Fresh observations before the publication hold. `publish` authorizes attempting the prepared update, still subject to the host's independent write fences. |
| `result` | The original observations and `effect` (`outcome`, `detail`, optional `head_sha`). The pin can `follow` or wait for `next_sweep`, including after a refusal, conflict, no-op or already-claimed snapshot. |

A pin cannot widen the job's actual rewrite authority or reuse evidence from a
superseded snapshot. The host checks the bound job's `catch_up_jobs` grant and
automatic rebase capability independently of the chart, as well as same-repository
ownership, protected and shared refs, holds, worker exclusion, the exact clean
merge tree, and the head lease. It never hands an old approval or CI result to
the new topic head. In the `catch_up` slot, only `catch_up_v2` selects the phased
contract. Any already-applied legacy pin, including a custom export, still
receives its original typed topic record. Its `approved` field uses independent
reviews at the exact head, without the bound verdict selector, including at
publication rechecks. After the pin authorizes publication, the host rereads its
review and CI evidence under the hold, then checks the refs,
branch sharing, and other holds again before Git pushes. Changed evidence or a
transient pre-push read failure can defer publication for the same head and base.
An unacknowledged hold write or push does not open that pair for retry. The legacy
adapter does not expand grants or substitute the phased policy. Adopting the
phased contract requires building and applying a new trusted bundle that
references `catch_up_v2` explicitly.

#### Host auto-rebase into integration branches

Set `auto_rebase_bases = ["integration"]` on a review minion to opt in
for a subset of its `auto_merge_bases`. The default is off. A clean PR can keep
its head and follow the normal review, CI, acceptance and merge path when the
base advances. In particular, opting in does not require a clean PR to be
up to date. Firestorm tries a Git replay when Git confirms a conflict or when
`auto_merge_method = "fast-forward-only"` requires the base to be in the head's
history. It also tries a replay if an otherwise ready merge is explicitly
rejected by Forgejo's up-to-date branch protection rule. An unconfirmed
mergeability check or a generic merge failure is not evidence for a rewrite.

Opt in only integration bases that move forward. Firestorm replays from Git's
unique merge base in a disposable worktree, even if the integration branch
advanced before the PR opened. Only same-repository, unheld, non-draft PRs are
eligible, and the watch identity must be allowed to push the PR branch. The host
does not rewrite `trunk`, the trusted ref, integration branches, protected
branches, or branches with active repairs, stacked children or shared PR heads.

Direct replay requires the review target's pinned `auto_rebase` decision (the
stock `review_minion` binds `auto_rebase_v1`). An older applied bundle without
this slot does not perform direct replay, conflict routing, or approval handoff,
even with the branch grant. A trusted operator must build and explicitly apply a
new bundle to enable the slot; building or upgrading the host alone never
changes the pin. This does not affect supervised catch-up.

The selecting pin runs again against fresh observations in the original replay
phase before any push. This pass can observe and authorize publication, but cannot
push, notify, or route a repair. The host compares the exact-head CI and review
evidence again and checks live scope, refs, protection, and consent. The Git lease
fences the head ref, not Forgejo metadata. A confirmed pre-push deferral (including
transient read failures) may retry the same head/base; failed or unfinished writes
are not reopened. The host records the push boundary before invoking Git. If a
later poll still reports the selecting head, Firestorm blocks review while the
push is unfinished or the actual branch cannot confirm that head. A base advance
or bundle change does not remove that fence. CI runs on the new head; review
normally does too.

`classical_auto_rebase` events in `/events` show attempt outcomes. Read-only bundle
replay uses the ordered `auto_rebase` receipt for the original phase, including
any reached publication pass. A candidate that reaches offer admission must
consume the recorded integration effects, even when they supply no downstream
fields. A candidate can still stop before admission. Shadow replay does not read
Forgejo or run Git.

Firestorm can skip a redundant technical review when that same host push preserved
an applicable legacy or panel approval. Its rebase record ties the native approval
and reviewed patch base to the exact PR, branch pair, input and output commits.
Git must show identical nonempty net and ordered commit deltas (paths, modes and
full pre/post blob IDs). This deliberately rejects even unrelated edits within a
touched file. A moved output base, missing proof, stale, unknown or dismissed
review, or superseding verdict falls back to normal review. Acceptance-enabled
and custom flows run normally on the new snapshot; neither CI nor acceptance is
carried.

Forgejo v17.0.3 exposes `stale` independently of `dismissed`. Firestorm requires
explicit `stale=false` but cannot use it alone: Forgejo's three-tree combined diff
can miss a dropped change that now matches the base. The projected technical
status identifies the native source review and host rebase record; Firestorm does
not file another approval. After publishing readiness, Firestorm rechecks the
approval and actual target ref immediately before a handoff-backed merge. If
that check fails, it withdraws readiness. Forgejo remains the final authority:
only the server can close the race after the last read, since the merge API
pins the head but not the base. A future native patch-sensitive gate would need
a complete patch comparison and an approval result bound to the current head,
base and PR.

When Git finds a conflict, an approved PR with an owning conversation can get
one verified rebase prompt for that tuple.
Routing and delivery both require an unprotected branch at the expected head.
Before delivery, Dispatch also rechecks approval for the exact PR and head (a
green status must link to that PR), shared heads, and stacked children. A
queued conflict prompt does not block a stacked child's ordinary review repair.
Once claimed, the prompt keeps the branch reserved until the owner's turn
settles, even if the base advances. The prompt can reopen the conversation,
but does not spend a change-request round or carry approval to a new head.

`review_minion.repair_step` handles validation, queued offers, pickup and
refusals. Each row retains its recorded policy. Offers are evaluated once for
rows with the same function and transitive module content, even across bundle
reapplies. Each such group sees its candidates in queue order, with dependency
facts even for parents outside the group.

The applied `review_minion.repair_arbitrator` selects among the authorized
cohort offers. It receives `facts.offers` with `queue_index`, `pr`, and `action`
for each offer and returns one offered queue index or `None`. The default
selects the earliest offered row. Reapplying can change the arbitrator without
rebinding any queued repair. Bindings that predate the attribute record a
content-addressed fallback at their first sweep with queued repairs. The host
can apply only the selected offer and rechecks authority and the owner lease.

A new publication from a binding without `repair_step` records a pin to a
bundle snapshot of the shipped fallback. The snapshot is stored without
changing any active binding. Only historical records without a reference use
the immutable compatibility policy at pickup. `pickup` can return `wait` to keep
the lease or `defer` to requeue a still-unclaimed prompt and free the lease. A
claimed or uncertain command cannot be released this way. Conflict prompts
also require fresh consent for the exact head and base at pickup: the publisher's
review evidence, branch protection, and both live ref tips must still authorize
that prompt. Unclaimed legacy conflict prompts without a selection can be
replaced after a fresh sweep; already claimed prompts are never replaced.

An open repair circuit keeps that PR's prompts out of arbitration, including
conflict rebases. It releases an unclaimed repair slot without charging an
attempt or interrupting a claimed turn. The watch's applied `repair_step` also
receives `review_circuit` with `repo`, `pr`, `head_sha`,
`base_sha`, and `circuit_open`. Return `review` to let ordinary review scope,
dispatch, and publication continue, or `pause` (the default) to pause review
too. Dispatch checks the policy against the fetched base, and publication
checks it again if the pull request is refreshed during finding analysis.
This does not reset the circuit or authorize a repair. At pickup, a new
repair round must fit both the pinned budget and the current operator
ceiling. If it does not, the pinned `pickup` policy gets the
`budget_exhausted` blocker and can `defer` an unclaimed command to release
the owner's lease. Otherwise the pinned `budget` phase can open the normal
repair circuit. Neither phase can authorize a send over the ceiling, and
retrying delivery of an already claimed command does not spend another round.

`on_verdict` ignores approvals by default. A custom policy can request a
consultation for an owned PR after fresh snapshot validation, without sending
a repair or spending an attempt.

A policy returning `retry` after a definitive refusal requests a fresh
activation, not another send to the same receiver. At `offer`, a candidate's
`receiver_blocked` fact means the live activation already received an attempt
for that repair. The policy can wait for the normal conversation lifecycle or
return `{"index": index, "action": "escalate", "reason": "..."}` to settle that
retry and open an owner consultation. Escalation does not stop the activation
or spend another round. The host checks the reviewed snapshot, ownership,
receiver history and attempt ceiling before sending a replacement command.

#### Starlark review workflows

A `review_minion` can use a public Starlark `workflow` function in place of a single critic.
The admission chart uses the rule's review policy. The workflow selects reviewers, combines
their results, and decides what to publish. Replace `widget_review` in the example above with these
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

widget_review = review_minion(
    name = "widget-review",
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
for an actor bundle on the target. The required deadline starts when the offer is first selected
and covers queueing and all attempts. `retry.attempts` counts the initial attempt.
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

#### Retention of deferred reviews

`review_minion` and `review_panel` accept `review_retention = storm.function(label, symbol)`.
The callback comes from the bundle that admitted the critic or panel, not the latest applied bundle.
On a draft, human label hold, or repair-circuit pause it receives `kind` (`critic`, `panel`, or `lens`)
and the booleans `wip`, `human_hold`, and `circuit_paused`. It returns `{"action": "retain", "reason": "..."}`,
or `{"action": "retire", "reason": code}` for an observed deferral: `review_no_longer_eligible`,
`publication_held`, or `review_repair_circuit_open`, respectively.

The default retires running critics and lenses on those deferrals, but keeps the panel itself live
on drafts and human holds so it can replay settled lenses. Retention never grants publication or
opts out of snapshot invalidation. `firestorm-bundle replay` compares decisions on the recorded
facts without retiring or resuming any review.

#### Matrix reviews

Use `review_panel` in place of `review_minion` to opt in. It returns the same target type, so
existing pull triggers and `review_ref` bindings do not change. A `review_minion` with only
`critic = ...` still runs one critic and accepts the standalone verdict protocol.

```python
load("//projects/firestorm/defs:review_panel.star", "review_panel")

review = review_panel(name = "review", repo = REPO, identity = REVIEWER)
```

The packaged matrix always runs `correctness_and_races` and `reward_hack_and_tests`. It adds
`sql_and_transactions` for `**/*.sql`, `**/store.py`, or `**/cases.py`; `ui_and_live_state` for
`**/*.html`, `**/*.js`, or `**/*.css`; and `security_and_capabilities` for `**/*.star`,
`**/sandbox*`, or `**/activation.py`. Routing uses both sides of renames and the whole pinned PR
patch, not just commits added since the last review. Matched lenses run independently up to
`slots` (five by default).

To replace the defaults, load `review_lens` and pass `lenses = [...]` to `review_panel`. For
example, `review_lens("schema", "Check upgrades and rollbacks", schema_actor, paths = ["**/*.sql"])`
uses the supplied actor's model, tier, and prompt. Omit `paths` or pass `always = True` for an
unconditional lens. `DEFAULT_LENSES` can also be loaded and extended. Selected lenses are
required by default; use `required = False` for best-effort coverage. Each lens can override its
`deadline` and `retry` policy. Prompts receive the assigned `lens` name alongside the existing
reviewer inputs.

Each lens submits a report with `lens`, `verdict_hint`, `summary`, and `findings`. Findings have
`severity`, `file`, `line`, `title`, `claim`, and `reproduction` (concrete evidence, or `null`). The
panel merges findings at the same location or with similar claims within three lines of one
another, preserving the highest reported severity and listing confirming lenses. Only P0/P1
findings backed by concrete evidence block; a critic's approve or request-changes hint is not a
vote. An explicit `no_verdict` signals incomplete coverage. If a **required** lens fails,
expires, returns an invalid report, or cannot finish, the panel still publishes any evidenced
blockers. Without an evidenced blocker, it records `no_verdict` and posts nothing. An operator
can retry that same head through the review watch once coverage recovers. A matrix with no
matching lenses also withholds its verdict. The panel publishes at most one review per run,
with separate blocking and advisory sections.

#### Independent acceptance review

Opt in to `firestorm/acceptance` for final deliveries. It establishes acceptance criteria from the
PR owner's original assignment before reading the PR body or patch. It does not use subsequent
conversation turns, a restated storm goal, or the implementer's framing as a substitute.

```python
load("//projects/firestorm/defs:review_panel.star", "DEFAULT_LENSES", "acceptance_lens", "review_panel")

review = review_panel(
    name = "delivery-review",
    repo = REPO,
    identity = REVIEWER,
    lenses = DEFAULT_LENSES + [acceptance_lens()],
)
```

Use `lenses = [acceptance_lens()]` for a separate acceptance-only target. Bind it to the usual
pull triggers. An acceptance-only pass publishes `firestorm/acceptance` but is not a native
technical approval. For Firestorm integration auto-merges, an opted-in target requires a published
pass for the exact PR head and base as well as native technical approval and green repository CI.
For merges outside that watch, configure forge branch protection to require the acceptance status
and independent technical approval; adding a Stormfile target does not change forge policy.

- `accepted` passes acceptance; the combined panel still needs complete technical coverage and no evidenced blockers.
- `rejected` requests changes with the gaps between what was asked and built, and uses the normal repair policy.
- `inconclusive` withholds a verdict and records the specific verification gap. A missing acceptance report also withholds the panel's verdict.
- `needs_decision` withholds a verdict and opens an owner consultation for the reviewed snapshot instead of triggering repair. An unanswered consultation does not expire on the ordinary owner-question timer; the watch retires it if the PR snapshot changes or the PR closes. An owner clarification does not issue an approval. Trigger an explicit retry to review the same snapshot; the critic receives the clarification separately from the immutable assignment.

The gate is intended for PRs that deliver their owner's assignment, not intermediate slices of a
larger storm. PRs without registered ownership or without a captured original assignment (including
legacy jobs) are inconclusive; the watch does not reconstruct an assignment from mutable records.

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
refines that identity within the snapshot fence. Movement of the same base ref does not supersede
a review or invalidate its posted verdict. The run keeps its pinned patch, and identity checks use
its original base SHA and mergeability when the base moves. An incompatible verdict stays visible
but cannot authorize auto-merge or trigger an automated repair. CI and conflict follow-ups are
still evaluated independently. After a Firestorm rebase, the supervisor and the review turn carry
an approval only when the proof covers both the reviewed patch and the live patch, even if the
working branch was rewritten. Otherwise the new head is eligible for review under the usual policy.
Acceptance reviews still certify a specific base commit and do not carry across base movement.
Use `supersedes` to group runs whose older in-flight work should stop. A failed run is terminal for
its bundle revision. Rebinding to a corrected revision makes the same snapshot eligible again.

For a mend minion attached to a prime, `merge` defaults to `"auto"`, the same default as a prime
with saved settings. Set `merge = "director"` to require the director to land the pull request.
`merge = "review-watch"` leaves supervisor auto-merge off and delegates protected delivery to
its `review_ref` in the same applied repo bundle. It does not itself request or authorize a merge.
The supervisor's `merge_phase` and `release_orphan_hold` decisions can defer an effect within host
limits. The host requires an owned working base, independent approval, green CI, and the absence of
a hold or a pending restack before merging. It releases a hold only on an owned pull with no active
lease or session. A rebase decision can choose escalation, and the host only publishes a clean Git
result or starts the resolver for actual conflicts.

### Global Storm Graphs & Strict Repository Scoping

`prime`, `mend_minion`, `review_minion`, and `rebase_minion` accept an optional `repo` attribute (`default = None`):

- **Repo-scoped targets (`repo = REPO` or `repo = storm.current_repo()`):** Bound strictly to that `(forge, owner/repo)`. Bundle resolution never wildcards across repositories. Standing `storm.trigger(...)` declarations always require a concrete `repo`.
- **Global storm templates (`repo = None`):** Reusable storm graphs applied once to an instance and explicitly invoked for any registered repository by naming `(project, template)` (via the console's "Drive a goal" template picker, Apex `create_storm(project=..., template=..., ...)`, or `firestorm-mcp`). At instantiation time, Firestorm binds the target project's repository descriptor onto the prime and all repo-parameterized minions it references.

### Clean-Break Instance Reset

Firestorm does not carry packaged workflow seeds or `graph_bundle`/`persona_bundle` compatibility migrations. When cutting over an older instance, archive its existing databases and active bundle pointers before booting cold:

```sh
bazel run //projects/firestorm:reset_instance -- --instance "$FIRESTORM_INSTANCE_ROOT"
```

---

## 2. Trampolined State Machines (`storm.machine`, `storm.record`, `step.*`)

Applied review and mend adapters bind their turn charts through
`decisions = {"turn": storm.machine_ref(label, name)}`. The chart receives two typed records,
one for current forge and activation observations and one for effective policy. A scope check
can return `observe` to request detailed evidence, after which the chart selects the turn.
Each recorded decision includes its interpreter path and the pinned definition that ran.
The oplog validator labels statistics inferred from older activation logs separately.

Turn policies (`defs/review_turn.star`, `defs/mend_turn.star`) and consultation lifecycles (`defs/consultation.star`), all under `starlark/firestorm_starlark/`, are written as **ordinary Starlark functions**, never as explicit `transition(src, event, dst)` edge tables:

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

A rule instance may override a declared decision slot using `decisions = {"slot": ref}`;
the override must use the same reference kind as the rule's default. The review adapter's
`landing` machine uses the typed `Landing` observation in `defs/landing.star`. On its
scope pass it may return `step.classical(..., action = "observe")` to ask for verdict history,
CI and graph evidence. On detailed facts it may settle to `director`, `wait`, or return
`step.classical(..., action = "squash", landing = squash_request(pr))`. That last settlement
is a request pinned to the repository, PR, and head and base refs and commits. The host
validates it against a separate grant and refreshed live observations; no chart receives
credentials or runs an effect during replay. See the [landing example and runbook](watches.md#protected-landing).

The analyzer derives graph edges from the functions and checks that each path can settle. A
turn decision starts from its entry state with fresh observations each sweep. Firestorm records
the states the interpreter actually visited in `decision_chart_trace` with the pinned chart
definition. Persistent event-driven state machines, such as consultations, advance from the
recorded state and keep their transition history separately.

---

## 3. Storm API Outline

Firestorm exposes four coordinated surfaces over the same SQLite stores and runner sockets:

### A. In-Session Pi Extension Tools (`pi/src/index.ts`)

Pi activations use a role-based tool allowlist in `runtime/activation.py`. The director's Apex
heads started from the console may run on the Firestorm host. Director MCP conversations
retain their sandbox independently of their tool authority. Delegated conversations never
inherit Apex authority and, like child primes and worker roles, retain their role-specific
sandboxes. The `summit` mode is director-only; delegate read-only research with `investigate`.

| Tool | Granted Roles | Capabilities |
| --- | --- | --- |
| `firestorm_log` | `critic`, `mender`, `implementer`, `supervisor`, `watchdog`, `search` | Append structured progress notes to the session feed. |
| `firestorm_consult` | `implementer`, `supervisor` | File or revise a structured cold-reader consultation (`title`, `question`, `decision_needed`, `options[]` with `who_acts`, optional `blocked_scope`, `evidence_refs`, `independent_work`) and receive answered decisions. |
| `firestorm_ci_diagnostics` | `critic`, `mender`, `implementer`, `supervisor` | Inspect Forgejo Actions step status and bounded Kubernetes CI runner pod logs. Available only for the Forgejo repository configured by `FIRESTORM_CI_DIAGNOSTICS_CONFIG` in the instance environment. |
| `firestorm_look` | `implementer`, `supervisor`, `watchdog` | Read storm summaries, sessions, transcripts, pull requests, consultations, efficacy, audits, bundles, projects, and models. An Apex can use `overview` to discover storms across all projects in its Firestorm instance and `storm` with `job_id` to inspect one before or after its first sweep. Storm summaries include `project` and `project_forge`. |
| `firestorm_submit_review` | `critic` | Submit a bound PR verdict (`approve \| request_changes \| no_verdict`), optional `max_severity` (`none \| P2 \| P1 \| P0`; non-blocking `none`/`P2` `request_changes` are rejected), and `ci_unrelated`. |
| `firestorm_submit_repair` | `mender`, `search` | Submit a repair outcome (`pr_opened \| updated \| no_fix \| no_change`), `pr` number, `summary`, and `root_cause` (or `slice \| finding \| none` for spare searches). |
| `firestorm_supervise` | `supervisor`, `implementer` | Execute schema-validated actions from `bundles/prime_actions.star` plus any custom `storm.action(...)` declared on the applied rule/target (see below). Director-started Apex chats can act across storms. Delegated implementers can work on their own branches and pull requests, but cannot start other conversations or act on other storms. |
| `firestorm_bundles` | `supervisor`, `implementer` | `read` applied bundles, `revise_actor` (`model`, `tier`, `thinking`, `budget_seconds`, `timeouts`, `template_source`), and `revise_capacity` (Apex). |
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
| `conversation_start` / `conversation_attach` | Start a conversation and get its direct console URL, or change its storm attachment. |
| `close_conversation` (also `conversation_close`) | Close an idle conversation started by this Apex. Use `force` to close a busy child; it does not bypass ownership. |
| `conversation_steer` | Queue a director message or respond to a conversation's consultation. |
| `storm_inspect` | Full storm dossier: configuration, active sessions, open consultations, 24h `prime_duty`, `hotspots`, and AST-derived `statechart_dot`. |
| `watches_inspect` | Inspect standing watches and the admission queue, or trigger an immediate sweep. |
| `instance_policy` | Read or revise the instance-wide `instance.star` capacity/cost/priority policy. |
| `consultations_list` / `consultation_inspect` | List consultations (filterable by `job_id` and `state`) and read full options, message history, and decisions. |
| `storm_plan_read` / `storm_plan_write` | Read the Tattle plan graph at its current cursor or append/claim/complete/block/release items idempotently. |
| `storm_lifecycle` | `instantiate_template`, `play`, `pause`, `stop`, `archive`. Also supports `start_conversation` and `close_conversation`; closing applies the same ownership and idle checks as the standalone tool. |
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
| `/api/agents` | `POST` | Start a detached chat conversation (`implementer` by default, or read-only `summit` / `investigate`) or explicitly start a `prime` storm (with optional `template`). Returns a direct `url` and a stable resource ID. |
| `/api/conversations/{conversation_id}` | `GET` / `PATCH` | Read a conversation or update its `title`, `title_pinned`, or `storm_id`. Set `storm_id` to null to detach. |
| `/api/conversations/{conversation_id}/close` | `POST` | Close or cancel a conversation while preserving its transcript. |
| `/api/supervisors` | `POST` | Create a goal-driven supervisor storm with optional initial subgoals and readable mounts. |
| `/api/jobs/{job_id}` | `GET` | Storm overview, sessions, tracked ledgers, and consultation summary. |
| `/api/jobs/{job_id}/goal` / `.../subgoals` | `POST` | Restate a storm's objective or subgoal list. |
| `/api/jobs/{job_id}/conversations/{session_id}/close` | `POST` | Cleanly close an interactive implementer conversation. |
| `/api/commands` | `GET` | List slash suggestions as `{name, insert, kind, description}` entries. Scope by `?project=owner/repo` or `?session_id=…`. |
| `/api/sessions/{session_id}/messages` | `POST` | Queue an idempotent director message (with optional image attachments) to a session. |
| `/api/consultations/{id}/reply` / `.../ignore` | `POST` | Answer a consultation (structured `option_id` or free-text `message` at `expected_revision`) or dismiss it. |
| `/api/bundles`, `/api/bundles/actor`, `/api/bundles/capacity` | `GET` / `POST` | Inspect applied flowset bundles or publish live actor/capacity bundle revisions. |
| `/api/instance`, `/api/instance/bundles` | `GET` / `POST` | Read admission state and instance policy or save a new `instance.star` revision. |
| `/api/watches/{watch_id}`, `.../trigger`, `.../agents/{agent_id}` | `GET` / `POST` | Read standing watch turn tables, trigger sweeps/webhooks, or inspect per-agent resource/ledger audits. |
| `/api/agent/{look,consult,pr-review,repair,supervise,bundles,watchdog,goal,ci-diagnostics}` | `POST` | Activation-token-authenticated bridge routes backing the Pi extension tools. |

The slash catalog is advisory: an entry doesn't grant a capability or execute anything. Firestorm
handles prime `/goal` and `/subgoal` itself; other text goes to the runner, whose active Pi setup
determines which slash commands execute.

A director's PATCH with `{"title":"New title"}` pins the title. Use `{"title_pinned":false}` to
allow automatic retitling again, or set a title and pass `"title_pinned":false` in the same PATCH.
A live agent can use `firestorm_supervise` → `set_title` for its own conversation or storm, without
changing its task or goal. For unpinned conversations, Firestorm also derives a title from Pi's
completed compaction summary (current work first, then the goal), with no additional model call.
