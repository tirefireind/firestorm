# Starlark Rule & Statechart API

Reference for Firestorm's Starlark constructors, built-in rules, and declarative policies. See [Stormfile Guide](stormfile-guide.md) for layout and bundle compilation.

## `storm.*` constructors

| Constructor | Signature | Purpose |
| --- | --- | --- |
| `storm.repo` | `(name, forge, repo, clone, trusted_ref = "trunk")` | Declare a Git repository (`owner/name`) and its trusted ref. |
| `storm.current_repo` | `()` | Return the registered project's repo descriptor when evaluating from `trunk`. |
| `storm.mount` | `(path, read_only = True)` | Bind an absolute host path into sandboxed activations. |
| `storm.identity` | `(login, token, name = None, email = None)` | Forge account and token descriptor for commits, PRs, and reviews. |
| `storm.env_secret` | `(var_name)` | Symbolic reference to a host environment variable (resolved only at apply/launch). |
| `storm.onepassword` | `(op_ref)` | Symbolic `op://vault/item/field` secret resolved on the host (`OP_SERVICE_ACCOUNT_TOKEN` never enters sandboxes). |
| `storm.model` | `(ref, thinking = None, parameters = None, tier = None)` | Select `"provider/model"`, thinking effort, sampling parameters (`temperature`, `top_p`, `top_k`, `max_tokens`, `max_output_tokens`, `presence_penalty`, `frequency_penalty`, `seed`), and tier (`"classical" \| "fast" \| "workhorse" \| "apex"`). |
| `storm.prompt` | `(path)` | Embed a packaged or Stormfile-relative Jinja2 template by digest. |
| `storm.skill` | `(repo, path)` | Reference a repo-relative skill file read from `trusted_ref`. |
| `storm.budget` | `(elapsed = None)` | Wall-clock activation budget (`duration.*`). |
| `storm.allocation` | `(tokens, **buckets)` | Shared assignment-token pool for a `prime` and optional per-bucket caps (`implementer`, `finisher`, `prime`). |
| `storm.actor` | `(name, role, model, template, skill = None, skills = None, env = None, budget = None, timeouts = None)` | Package a versioned persona, model, narrow secret `env`, budget, and per-tool timeouts. |
| `storm.param` | `(name, kind, default, min = None, max = None, allowed = None, doc = "")` | Declare a runtime-tunable parameter bounded by `trunk`. |
| `storm.graph_ref` | `(label, name)` | Pin a public RuleGraph by module label and exported name. |
| `storm.rule` | `(name, attrs, implementation = ..., resources = {}, inputs = {}, key = None, supersedes = None, ...)` or `(name, graph, arguments = [], entry = "run", entries = [], decision = False)` | Define a target schema or a typed executable graph. |
| `storm.provider` | `(kind = None, record = None, nullable = False)` | Declare the type of a graph input or settlement. |
| `storm.trigger` | `(target, source, on)` | Wire a standing target to a `source.*` and one or more `storm.timer` / `storm.webhook` schedules. |
| `storm.timer` | `(every)` | Poll trigger firing at `duration.*` intervals. |
| `storm.webhook` | `(repo, events)` | Forgejo webhook trigger matching `events`. |
| `storm.view` | `(name, source, every, doc = "")` | Periodic read-only source projection (e.g. `chit_frontier`). |
| `storm.deployment` | `(name, targets, triggers = [], views = [], pipeline = [])` | Group targets, triggers, and views; run `pipeline` transforms on each target in order before validating target names and references. |
| `storm.apply` | `([deployment, ...])` | Terminal declaration (called once per entrypoint; forbidden in `load()`ed libraries). |

`storm.flowset(name, flows = ...)` and the unqualified `flowset(...)` are deprecated aliases. They still accept the same `triggers`, `views`, and `pipeline` arguments. The `flowsets` keyword is deprecated for both `storm.apply(flowsets = ...)` and `apply(flowsets = ...)`; both forms remain supported. Pass the list positionally in new code. These are authoring changes only: serialized bundles still use `flowsets` and `flows`, and existing pins replay their saved sources.

## `duration.*`, `source.*`, and `attr.*`

- **`duration.*`:** `duration.minutes(n)`, `duration.hours(n)`, `duration.days(n)`.
- **`source.*`:**
  - `source.forgejo_pulls(repo, identity, active_within = None, exclude_labels = [])`
  - `source.midden_flakes(repo, url, token)`
  - `source.sinbin_entries(repo, path)`
  - `source.chit_frontier(mount)`
  - `source.tattle_plan(path, mount = None)`
- **`attr.*` (schemas on target rules):**
  `attr.repo`, `attr.actor_bundle`, `attr.prompt`, `attr.identity`, `attr.mount_list`, `attr.int(min, max, tunable)`, `attr.float(...)`, `attr.bool(tunable)`, `attr.string(values, min_len, max_len, pattern, strip, tunable)`, `attr.string_list(min_len, max_len, pattern)`, `attr.object(check)`, `attr.duration`, `attr.ref(rule)`, `attr.ref_list(rule)`, `attr.allocation`, `attr.policy`, `attr.workflow`, `attr.review_panel`.
- **Pull resources:** A target's `resources` map binds graphs receiving a struct with the target attributes and pull snapshot. Resource graphs cannot request handoffs.

## Built-in rules (`@firestorm//defs:minions.star`)

| Rule | Responsibility |
| --- | --- |
| `rebase_minion` | Attempts `$0` Git, Mergiraf, Gazelle, and ledger resolution before assigning residual conflicts to a `resolver` bounded by `resolve_within` (default model: `openai/gpt-6.1-terra`, `high` thinking, `fast` tier). Publication checks the head lease. |
| `review_minion` | Admits PRs via its applied turn policy, then runs a single `critic` or replays a Starlark review workflow / matrix panel. |
| `mend_minion` | Authors first drafts with `strategy = "heavy"` (default, `mender` only), `"prewalk_light"` (`mender` through the first write), or `"plan_light"` (read-only planning with optional `planner`, otherwise `mender`). Both light strategies require `finisher` to execute after handoff. Existing PRs start directly on `finisher` if set, otherwise `mender`; conflicts use `rebase_ref`. Supports `merge = "auto" \| "director" \| "review-watch"`. |
| `watchdog_minion` | Samples storm scorecards and starts an `auditor` within configured thresholds and authority. |
| `prime` | Supplies the coordinator actor, allocation pool, branch prefix, and attached minion references for a goal-driven storm. |

For detailed per-rule attributes and forge behavior, see [Watches](watches.md#configuration).

### Native review graphs

On a new bundle build (including Stormfile shadow replay), Firestorm checks native graphs bound to
review slots against the watch's argument types, invocation routes, and allowed action/effect pairs.
It does not run compute functions. Every reachable compute node may settle, even if it declares a
successor. Selection must therefore bind `select_review → review_select_offers` at each settlement;
the reactor's `before_collect` phase likewise requires `collect → review_collect`. A native workflow
must be fully reachable through the host's `offer` and `aggregate` calls: a selector cannot declare
extra branches, even aliases for live nodes. Its `workflow_options` must resolve to a struct; an
omitted or falsey fixed value uses the empty roster. The roster itself cannot be a scalar tunable.
Workflow aggregation always needs `post → post`, even after an empty offer or when `publish = False`.
The `spawn_actor` handoff is required at runtime only when the offer is nonempty. The host still checks
returned values and resolves requested handoffs at the node that actually settled. Saved revisions
are not revalidated against the current authoring contract.

## Project-defined pull flows (`storm.rule`)

In a project library, define a target schema and bind its `implementation` to a graph export:

```python
pull_snapshot = storm.rule(
    name = "pull_snapshot",
    implementation = storm.graph_ref(":defs/pull_snapshot.star", "snapshot_graph"),
    attrs = {"repo": attr.repo(mandatory = True), "identity": attr.identity(mandatory = True)},
)
```

Load and instantiate `pull_snapshot` in your Stormfile, then attach a `storm.trigger` with
`source.forgejo_pulls(...)`. Define `snapshot_graph` with the same `(phase, patch, roster, results)`
providers and `offer` and `aggregate` routes as `attr.workflow`. Declare only one workflow binding
on the target. This is not a completion-only pull ABI. The runner can request actors and publication
through the graph's declared handoffs.

- Run identity is scoped to `(work_item, head, base_ref)`, optionally refined by `key`.
- Moving `base_ref` does not supersede an in-flight review or invalidate its posted verdict; the run retains its pinned patch and original base SHA for identity checks.
- Use `supersedes` to cancel superseded older in-flight runs. A failed run is terminal for its bundle revision until rebound to a corrected revision.

## Declarative decision graphs (`storm.rule`, `storm.provider`)

A rule with `graph = {name: node, ...}` defines a program rather than a target constructor. Bind an exported program into a target's decision or supported implementation slot with `storm.graph_ref(label, name)`. The bundle pins both the program and its libraries. Review admission, publication, readiness and protected landing use these graphs.

- `arguments` is a list of providers, one per input. `storm.provider("dict")` describes a value type; `storm.provider(record = PullObservation)` validates and normalizes a fact record using its `storm.record` constructor. Every declared result kind at every reachable compute node must fit the host contract. A union or `nullable = True` is valid only if the host accepts each alternative. A node can be reachable without being a host entrypoint; each declared entry also needs an explicit host invocation.
- `storm.node(run, returns, next = [], handoffs = {})` computes a typed result. A node may return one of its declared successor functions instead. `storm.select(argument, cases)` chooses a node by a string input, such as the review phase. `entry` defaults to `"run"`; `entries` may expose additional starts for the host, such as observing Git state separately from offering work.
- `storm.effect(name)` names a registered plugin operation. A compute node's `handoffs` map describes which outcomes can request it. Evaluating a decision never invokes an effect: the host must accept the request, supply the effect inputs, and hold the operation's grant, lease and filesystem permissions. The protected landing graph emits only a request, not a credential or an executable merge.
- The stock follow rule in `defs/supervision.star` selects a graph node by phase. Effectful phases return a result and an ordered set of requested actions, resolved against that node's handoffs before the bound watch acts. The journal records the selected bindings and pinned graph path; shadow replay compares the requests without running them. The working-branch merge handoff does not grant protected landing authority.
- The authoring gate checks graph declarations, uninstantiated policy defaults, unattached target instances, and staged and applied deployments. It rejects invalid providers, cycles, unreachable nodes and selector branches, ambiguous successors, unsupported host calls and handoffs, and duplicate webhook paths. It never runs compute nodes or grants access. Conservative reachability treats every compute node as a potential settlement.
- Staged declarations are checked but not installed. A fresh build pins its authoring inputs separately from its runtime modules, deployments and secret inventory. `firestorm-bundle apply` re-evaluates those frozen inputs with the current DSL and verifies the resulting deployment before checking credentials or writing active pointers. A digest verifies identity, not admission; rebuild a prebuilt artifact that lacks current authoring inputs.
- `storm.function`, `storm.machine`, `storm.machine_ref`, and `storm.action` are not current authoring APIs. Saved bundles and chart definitions still decode and replay from their own recorded layers. The gate does not rewrite old pins or revalidate historical receipts.
- Set `decision = True` for a `step.*` decision with the same traced results and observation records as saved charts.
- The stock mend turn (`defs/mend_turn.star`) exposes `scope`, `after_ci_rerun`, `execute_follow_up`, and `follow_up_result`. Its handoffs describe the work the watch may request; live dispatch still checks the observed pull and head, holds, and CI reservations. Shadow replay validates those same declarations against recorded observations and never executes them. Fresh graph references must target a slot with a current host contract. Old value-only supervision overrides (`release_orphan_hold`, `merge_phase`, and `conflict_phase`) are replay-only; compose those changes through `follow` and its declared handoffs. Typed mend pins must expose all three execution entries. Saved machine pins keep their own decisions and use the historical execution policy only for missing continuation entries.
- `watchdog_minion` pins score, priority-stall, cooldown, wake and severity separately. A typed wake that returns fresh causes for a configured auditor must declare an `audit` handoff to `spawn_actor` on its final node. This is only a request: sample and finding receipts, durable handoff queuing, and auditor admission remain host-owned. Saved function slots keep their positional arguments, and each omitted slot uses its installed graph.

### Durable timer graphs

For a standing target triggered by `source.timer(name, every, payload, policy = "coalesce", max_catch_up = 10)`, omit `on` and bind the target's `implementation` to a `storm.graph_ref`. A timer graph takes two arguments: the timer event dictionary (`kind`, `source`, `key`, `observed_at`, `payload`, `manifest_id`) and the bound attribute dictionary. Return the JSON-compatible completion value directly through the final node's `returns` provider. The timer runner invokes only the default entry and gives the graph no effect authority; current authoring rejects alternate entries and handoffs.

Timer receipts and the schedule checkpoint commit together. If evaluation or result serialization fails, the batch does not advance the checkpoint. Existing `storm.function` timer implementations still replay from their pinned bundles.
The installed consultation rule (`defs/consultation.star`) selects by stored state and event. An outcome is the next state for a **later** call, so each evaluation is acyclic even when the lifecycle can revisit a state. Inter-call reachability follows those same declared outcomes without running policy functions. The rule declares no effects; the host still authorizes events and owns database transactions and delivery.

## Saved machine pins (`storm.machine`)

Historical machine pins can use ordinary Starlark state functions without explicit edge tables:

- **States are functions:** Each phase is `def <state>(...):`.
- **Transitions are function returns:** Returning another state function jumps on a bounded 64-step trampoline with zero call-stack growth.
- **Typed records (`storm.record(**defaults)`):** Coerce inputs into attribute-accessible structs, filling defaults and rejecting unknown fields immediately.
- **Settlements (`step.*`):**
  - `step.wait(turn, reason, tier = "classical", **extra)` — hold without dispatching (`dispatch = False`).
  - `step.classical(turn, reason, **extra)` — execute a `$0` classical reflex (`tier = "classical"`).
  - `step.dispatch(turn, reason, tier = "workhorse", **extra)` — launch an LLM activation (`dispatch = True`).
  - `step.done(turn = "director", reason = "", **extra)` / `step.terminal()` — terminal completion.
  - `step.escalate(reason, turn = "director", **extra)` — escalate to the director.
  - `step.out_of_scope(reason)` / `step.reject(event)` — exclude out-of-scope items or reject invalid events.

A historical definition might contain the following (new policies use the graph API above):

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

- Override a current rule's decision slot via `decisions = {"slot": storm.graph_ref(...)}`. Preserve the slot's input and settlement contract.
- `firestorm.statechart` abstractly interprets `storm.machine` ASTs to derive transition graphs, verify every path can settle, and render heat-shaded hotspot diagrams.
- Turn decisions start from their entry state each sweep and record every visited state in `decision_chart_trace` alongside the pinned definition; persistent event-driven machines (such as `consultation`) advance from their stored state.
- For protected landing charts (`defs/landing.star`), returning `step.classical(..., action = "squash", landing = squash_request(pr))` emits a request pinned to repo, PR, head, and base; the host independently validates grants and live state before executing. See [Watches: Protected landing](watches.md#protected-landing).
