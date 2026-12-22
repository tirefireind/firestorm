# Review Workflows, Auto-Merge & Auto-Rebase

Advanced review-watch capabilities configured on `review_minion`, `review_panel`, `mend_minion`, and `prime`. See [Watches](watches.md) for base watch mechanics and turn lifecycles.

## Starlark review workflows

Use `review_panel` to select multiple specialized reviewers, combine their reports, and decide what to publish. It binds the stock `panel_workflow` graph with `storm.graph_ref` instead of a coroutine function:

```python
load("@firestorm//defs:review_panel.star", "review_lens", "review_panel")

integration = storm.actor(
    name = "integration-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.2-sol", tier = "workhorse"),
    template = storm.prompt("prompts/review_report.md.j2"),
)
schema = storm.actor(
    name = "schema-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.2-sol", tier = "workhorse"),
    template = storm.prompt("reviewers/schema.md.j2"),
)

review = review_panel(
    name = "widget-review",
    repo = REPO,
    identity = REVIEWER,
    lenses = [
        review_lens("integration", "Trace changed entry points.", integration, always = True),
        review_lens(
            "schema", "Check schema changes.", schema, paths = ["**/*.sql"],
            deadline = duration.hours(1),
            retry = struct(attempts = 2, initial = duration.minutes(1), cap = duration.minutes(5)),
        ),
    ],
)
```

The `offer` phase declares a `spawn_actor` handoff; the `aggregate` phase declares a `post` handoff. The watch, not the graph, settles the actor futures and checks the PR snapshot before publication. Critics submit version-1 JSON via `firestorm_submit_review(report = ...)` with `findings` (`severity`, `path`, `start`, `end`, `title`, `evidence`, optional `suggestion`), optional `checks`, and optional `limitations`.

The old `ctx.actions.spawn_actor`, `ctx.actions.await_all` and `ctx.item.post` interface remains available to already-pinned coroutine workflows, not to current Stormfiles.

### Durable documents and embeddings

Saved coroutine pull workflows can still call `ctx.actions.docs` and `ctx.actions.embed`. These are synchronous in Starlark: a call suspends the function until the host journals its receipt, then returns the receipt on replay. Use stable future keys, distinct from actor keys. Arguments are captured at the call, so later mutations do not change earlier requests. Calling with different arguments under an already journaled key fails the run. Graph callbacks, timers, and webhooks do not have these coroutine actions; the fresh-eyes graph uses declared handoffs to the same receipt journal.

- `docs.put(key, collection, doc_id, doc, partition_key = "", sort_key = "", schema_ver = 1, expires_at = None)` and `docs.put_many(key, collection, documents)` return `{"status": "ok", "documents": [{"doc_id": ..., "rev": ..., "changed": ...}]}`. Batch entries are maps with `doc_id`, `doc`, and the same optional metadata. Batches commit together (up to 128 documents, each a JSON object of at most 64 KiB). Writing identical content and metadata does not bump the revision. `expires_at` is an optional timezone-aware ISO 8601 timestamp.
- `docs.get(key, collection, doc_id)` returns `status = "ok"` and `document`, or `status = "not_found"` and `document = None`. `docs.query(key, collection, partition_key = None, sort_prefix = None, sort_gt = None, sort_gte = None, sort_lt = None, sort_lte = None, where = {}, limit = 256)` returns `status = "ok"` and `documents` ordered by descending sort key then ascending ID. A document includes `doc`, `doc_id`, `partition_key`, `sort_key`, `schema_ver`, `rev`, `run_id` (the last writer), and timestamps. Expired documents are absent from new reads.
- The `where` map ANDs predicates on dotted identifier paths, for example `{"meta.kind": "sample", "count": {"$gte": 2, "$lt": 5}}`. Use scalar equality or `$eq`, `$ne`, `$in`, `$nin`, `$gt`, `$gte`, `$lt`, `$lte`, `$exists`, or literal `$prefix`. `$exists` distinguishes a missing field from explicit `null`. `$ne` and `$nin` also match missing fields. Predicates, sort bounds, and IDs are bound data, not SQL fragments.
- `docs.patch(key, collection, doc_id, patch, expected_rev = None)` applies a JSON merge-patch (`null` removes an object member). It returns `ok` with `doc_id`, `rev`, and `changed`, `not_found` for a missing or expired document, or `conflict` with the current `rev` if the revision fence fails. Pass a previously returned `rev` as the fence; revisions are opaque within the storm, not per-document counters, and are never recycled when a document expires or is recreated. All document operations use the current storm's namespace. There is no scope override.
- `ctx.actions.embed(key, texts, profile = "default")` accepts up to 128 strings (1 MiB total). It returns `{"status": "ok", "embedding_space": ..., "vectors": [...]}` in input order, or `{"status": "unavailable", "embedding_space": None, "vectors": []}`. Treat unavailable results as a signal to use a deterministic local fallback. Endpoint, model, and credentials come only from the host's `FIRESTORM_EMBEDDING_URL`, `FIRESTORM_EMBEDDING_MODEL`, and `FIRESTORM_EMBEDDING_API_KEY`. If execution stops after reserving a request but before saving its result, replay settles it as unavailable rather than sending the HTTP request again.

## Retention of deferred reviews

`review_minion` and `review_panel` accept `review_retention = storm.graph_ref(label, symbol)`. The graph takes one dictionary provider and returns a dictionary. The policy comes from the bundle that admitted the critic or panel, not the latest applied bundle. On a draft, human label hold, or repair-circuit pause it receives `kind` (`critic`, `panel`, or `lens`) and the booleans `wip`, `human_hold`, and `circuit_paused`. It returns `{"action": "retain", "reason": "..."}` or `{"action": "retire", "reason": code}` for the observed deferral: `review_no_longer_eligible`, `publication_held`, or `review_repair_circuit_open`, respectively.

The default retires running critics and lenses on those deferrals, but keeps the panel itself live on drafts and human holds so it can replay settled lenses. Retention never grants publication or opts out of snapshot invalidation. `firestorm-bundle replay` compares decisions on the recorded facts without retiring or resuming any review.

## Matrix reviews (`review_panel`)

Drop in `review_panel` in place of `review_minion` (same target type, same pull triggers and `review_ref` bindings):

```python
load("@firestorm//defs:review_panel.star", "review_panel")
review = review_panel(name = "review", repo = REPO, identity = REVIEWER)
```

- **Default lenses:** Always runs `correctness_and_races` and `reward_hack_and_tests`; adds `sql_and_transactions` (`**/*.sql`, `**/store.py`, `**/cases.py`), `ui_and_live_state` (`**/*.html`, `**/*.js`, `**/*.css`), and `security_and_capabilities` (`**/*.star`, `**/sandbox*`, `**/activation.py`). Routing inspects both sides of renames across the full pinned PR patch and runs up to `slots` (default 5) lenses concurrently.
- **Custom lenses:** Load `review_lens` and `DEFAULT_LENSES` to extend or replace defaults (`review_lens(name, focus, actor, paths = [...], always = False, required = True, deadline = ..., retry = ...)`).
- **Finding aggregation & gating:** Findings at the same location or similar claims within 3 lines merge (highest severity kept, confirming lenses listed). Only P0/P1 findings backed by concrete `reproduction` evidence block; critic hints are not votes. If a required lens fails or expires, evidenced blockers still publish; otherwise the panel records `no_verdict` and publishes nothing.

## Fresh-eyes panel (opt-in v2)

Use `review_panel(..., version = 2)` to opt in; omitting `version` keeps the existing matrix. V2's defaults (`FRESH_EYES_LENSES`) always run correctness/invariants and tests/boundaries lenses, route lifecycle, SQL, security and UI lenses by path, and still offer `acceptance_lens()` as a separate requirement gate. Technical lenses receive the complete pinned PR patch (merge base to head), no earlier reviews, and a version-2 observation contract. Already-started panels get preference over fresh review offers within the same scheduler class and explicit-request tier.

When a technical lens routes, v2 first runs an eight-minute, reportless prewalk of the pinned patch. The prewalk and technical lenses see the same read-only `/workspace`; each lens starts with its own model and can inherit a private copy of the completed Pi context with a neutral opening message. A failed or expired prewalk, or a missing or unusable transcript, leaves the lenses to review the same full patch from scratch. Acceptance and P0 recheck never inherit prewalk context. Set `prewalk = False` to skip reconnaissance, or use `prewalk_actor = ...` to replace the default critic. Acceptance-only panels and pins without a prewalk actor launch directly.

The panel keeps observations and lineage state in the storm's document store. It joins corroborating observations with host embeddings where available and falls back to same-file lexical matching. Missing findings below P0 expire when required coverage is complete. A prior P0 that is missing or matched only by speculation gets a separate short recheck; only explicit current-head evidence can resolve it, and an incomplete recheck leaves the round unpublished. An unchanged span can suppress a speculative repeat of a resolved finding, but a current executed check or code trace can reopen the same finding even if its file did not change.

The graph stages a complete snapshot under the run ID. Only the watch advances the live baseline, in the same dispatch transaction that records successful settlement of a current, authorized Forgejo review. If dry-run is enabled while a live round is in flight, the staged snapshot stays out of live history unless the held round later publishes. Runs admitted in dry-run mode have a separate pointer and cannot promote to live history.

The v2 RuleGraph plans from the pinned event, target attributes, and settled receipts. It returns the full prefix of actor and host requests on each pass, with a publication only after all requests settle. The watch resolves handoffs at the evaluated node, validates their signatures, and owns actor scheduling, document and embedding receipts, and snapshot-checked publication. Current Stormfiles do not use the saved coroutine interface.

To override scoring, export a graph from a bundled module and bind it with `review_panel(..., version = 2, workflow = storm.graph_ref(":policy.star", "run"))`:

```python
load("@firestorm//defs:review_panel.star", "fresh_eyes_workflow", "panel_workflow_v2")
load("@firestorm//defs:findings.star", "default_scorer")

def project_scorer(composite, ctx):
    return struct(
        scorer_id = "project-v1", score = 0.4, policy_severity = "P2",
        blocking = False, factors = {}, rationale = "Project advisory policy.",
    )

def plan(event, attrs, settled):
    return panel_workflow_v2(event, attrs, settled, scorer = project_scorer, shadow_scorers = [default_scorer])

run = fresh_eyes_workflow(plan)
```

Shadow scores are retained with the findings for comparison but do not change the review verdict. This opt-in does not enable any production or shadow panel.

## Independent acceptance review (`firestorm/acceptance`)

Add `acceptance_lens()` from `@firestorm//defs:review_panel.star` to `lenses` (or run it as a standalone acceptance-only panel) for final delivery PRs:

- Evaluates acceptance criteria from the PR owner's **original captured assignment** before reading the PR body or patch (never later turns or implementer framing). PRs without registered ownership or an original assignment are `inconclusive`.
- Outcomes: `accepted` (passes acceptance; combined panel still requires clean technical coverage), `rejected` (requests changes with gaps), `inconclusive` (withholds verdict), or `needs_decision` (withholds verdict and opens a non-expiring owner consultation for that snapshot; retired if the snapshot changes or closes).
- Integration auto-merge on opted-in targets requires published `firestorm/acceptance` pass + native technical approval + green CI at the exact head and base. Acceptance never carries across base movement or host rebases.

## Visible Forgejo holds for mender follow-ups

Add `visible_follow_up_hold = True` (default `hold_label = "wip"`) on `mend_minion` to mirror follow-up leases onto a pre-existing writable Forgejo label:

- The host acquires the label before launching a follow-up (skipping if already present) and releases its own hold only after the runner stops, verifying via Forgejo's label timeline that its addition was not replaced.
- Applies to task follow-ups only (not initial repairs or rebase effects) and disables legacy unowned-label sweeps on opted-in primes.

## Retiring PRs on protected landing

After Forgejo acknowledges a [protected squash](watches.md#protected-landing), the landing identity attempts to comment on and close open same-repo PRs named by `Supersedes: #N` or `Closes: #N` in the landed PR body. It handles up to ten distinct targets, regardless of author or base branch. Cleanup failures do not change the merge result; branches and commits are kept.

## Auto-merge into integration branches

Set `auto_merge_bases = ["integration"]` (`auto_merge_method` defaults to `"squash"`) on a `review_minion` to merge approved, unheld, non-draft, mergeable PRs targeting named integration branches:

- `trunk` and `trusted_ref` are unconditionally rejected at validation (use [Protected landing](watches.md#protected-landing) for trusted-ref merges).
- Requires the watch identity's non-dismissed approval at the exact head (or verified host-rebase handoff below), green `firestorm/ready`, and green repository CI. Configure Forgejo branch permissions to restrict this identity from human-gated branches.
- When an owned PR merges, Firestorm closes its idle detached conversation if it has no other open PR in that repository.

## Host auto-rebase & approval handoff

Set `auto_rebase_bases = ["integration"]` (a subset of `auto_merge_bases`) to let Firestorm replay conflicting or fast-forward-required PRs from Git's unique merge base in a disposable worktree:

- Requires the review target's pinned `auto_rebase` decision (stock `review_minion` binds `auto_rebase_v1`). Never rewrites `trunk`, `trusted_ref`, protected branches, integration bases, or branches with active repairs, stacked children, or shared heads.
- Runs the selecting pin again on fresh observations before pushing (`classical_auto_rebase` events record outcomes; shadow replay uses the ordered receipt without Forgejo/Git I/O).
- **Approval handoff:** Skips redundant technical review only when the host's own push preserves identical nonempty net and ordered commit deltas (paths, modes, full pre/post blob IDs) and the native review has `stale=false` and is undismissed. Re-verifies approval and target ref immediately before merge. Neither CI nor acceptance carries.
- **Conflict prompts & repair arbitration:** On conflict, routes one verified rebase prompt to the owning conversation. `review_minion.repair_step` handles validation, queued offers, pickup (`wait` / `defer`), circuit-open behavior (`review_circuit` → `pause` or `review`), and budget checks; `review_minion.repair_arbitrator` selects among authorized cohort offers (default: earliest offered row).

When review observes a merge conflict it does not handle through replay (including PRs into `trunk`), Firestorm wakes the registered conversation owner at most once per conflicted head. Drafts, holds, and heads with queued or active review repairs do not get this fallback wake. Moving the base alone does not repeat it. Technical-review scope controls reviews and replay, not status notification for already registered owners of observed pulls.

## Closing obsolete PRs

`close_pull` works on open PRs, including PRs into the trusted ref, and requires both branches to be in the job's repository. It grants no merge authority. Without a consultation, the PR must have been opened by the job's forge login and owned by the job (Apex does not need to own it). A recorded PR owner takes precedence over branch or task evidence. If ownership has not been recorded yet, a prime needs an owned non-trusted target branch, a job task branch, or a matching open task. A conversation needs the head branch assigned to it.

For other PRs, ask for authorization in a consultation belonging to your job. Name the PR explicitly in the title, question, decision needed, or evidence refs using `#123`, `/pulls/123`, or the PR's Forgejo URL. Offer this exact immediate-close option (substitute the PR number and set `recommended` as appropriate) alongside a meaningful alternative such as keeping the PR open:

```json
{
  "id": "close-pr-123",
  "label": "Close PR #123",
  "consequence": "Authorize immediate closure. The branch and commits stay on Forgejo.",
  "who_acts": "agent",
  "recommended": true
}
```

The director (or Apex for same-login PRs) must select that option without a note on the current revision. The whole displayed choice must match, including the consequence; a conditional choice, free-text reply, or selection with a note does not grant closure. Keep conditional decisions conversational and request fresh approval once the condition has been met. Pass the approval's `consultation_id` to `close_pull`; selection does not queue closure on its own. P0 review dismissal and ledger exemptions still require the director.

On closure, Firestorm cites any consultation and its answerer in the forge comment, records the terminal PR state if ownership is tracked, and stops a matching open task and its rebase in the calling job. The branch and its commits stay on the forge.

## Supervised catch-up (`catch_up_v2`)

Opt specific prime jobs into `catch_up_jobs = ["job-id"]` alongside `rebase_ref` (and provision the reserved `firestorm:catch-up` label in Forgejo + reviewer `hold_labels`) to replay approved PRs with failing CI on an older base:

- `decisions["catch_up"]` pins the `catch_up_v2` rule graph. It keeps the same four phases as the older machine pin: `scope` (`observe`), `settled` (`rebase`), `publication` (`publish`), and `result` (`follow` / `next_sweep`).
- The host independently enforces `catch_up_jobs`, same-repo ownership, protected/shared-ref exclusions, holds, clean merge-tree equivalence, and head leases. Approval and CI never carry to the rebased head.
