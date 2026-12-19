# Watches

A watch is a job that keeps looking at one source of work and starts agents on what it finds. A review watch looks at a repository's open pull requests. A mend watch looks at flake spans, sinbin ledger entries, or a prime's tasks. Each pass is a *sweep*: the watch reads the source, decides whose turn every item is, and offers the items that are its own turn to the dispatcher's scheduler.

The forge is the source of truth. A watch stores only what the forge cannot tell it: when it first saw a head, which activations it started, and how they ended. Its decisions are Starlark decision machines pinned in the applied bundle, so `firestorm-bundle replay` can re-run them against recorded observations (see [replay-and-forks.md](replay-and-forks.md)).

Examples on this page use the repository `example/widget` on `forge.example.com` from [`storms/`](../storms/README.md).

## Kinds of watch

All rules load from `@firestorm//defs:minions.star`.

| Rule | Runs | Role | How it starts |
| --- | --- | --- | --- |
| `review_minion` | Reviews open pull requests and posts verdicts | `critic`, or a review workflow | Standing: a trigger with `source.forgejo_pulls` |
| `mend_minion` | Repairs an item in one pull request and follows that PR until it lands | `mender` | Standing: `source.midden_flakes` or `source.sinbin_entries`; or attached to a prime as its task runner |
| `rebase_minion` | Replays a PR onto its moved base; an agent resolves leftover conflicts | `resolver` | Referenced by `rebase_ref` from a mend minion or a prime |
| `watchdog_minion` | Scores a running storm and wakes an auditor on a new alarm | `auditor` | Referenced by a prime's `watchdog_ref` |
| `prime` | A head agent that splits a goal into tasks | `supervisor` | A template: an operator starts a storm from it |

A *standing* watch is a target with a trigger in an applied flowset. The dispatcher registers one job per standing target, named after the target, and stops it when the target leaves the project's trusted ref. Each job keeps a bare clone and fixed worktree slots under `<instance>/watch/<job>/`, so a slot's Bazel output base stays warm between activations.

### How a prime attaches watches

A prime is never swept on its own. Starting a storm from it (console, or `POST /api/supervisors` with `name`, `title`, `goal`, and optional `project`, `template`, `readable`) creates job `sv-<name>`, bound to the registered project. The storm then uses the prime's references:

- `minion_ref` (required): the `mend_minion` that runs the head's tasks. Always attached.
- `rebase_ref`: attached when the storm is listed in the prime's `catch_up_jobs`, or later with `POST /api/jobs/<job>/minions {"minion": "rebase"}` or the head's `attach_minion` action.
- `review_ref` (required): the standing review watch that reviews the storm's pull requests. It is shared, never attached.
- `watchdog_ref`: a watchdog that audits every storm started from this prime.

A task minion with an empty `branch_prefix` takes the prime's `branch_prefix`, with `{job}` replaced by the storm's job id. The head's actions (`spawn_task`, `open_pull`, `rebase_pull`, `request_review`, ...) are listed in [storms.md](storms.md).

## Turns

Every item is in exactly one turn. The turn says who must move next and whether the watch starts anything.

### Review turns

The pinned `turn` decision (`defs/review_turn.star`) checks these in order:

| Forge state | Turn | The watch |
| --- | --- | --- |
| The PR's review-repair circuit is open | director | stops until a human decides |
| Labelled with a `source.forgejo_pulls` `exclude_labels` label, or no activity within `active_within` | out_of_scope | ignores it |
| Draft, or title starts `WIP:` | author | waits |
| Carries a `hold_labels` label with activity within `hold_lease` | author | waits |
| Held by a running Firestorm activation (a follow-up or rebase) | author | waits |
| A rebase of this head is pending or Git found a conflict on a managed PR | author | waits for the rebase |
| Head branch is a storm branch or an `auto_merge_bases` branch with open same-repo child PRs | author | waits for the children, unless a review was explicitly requested |
| Another reviewer's outstanding change request at this head | author | waits |
| The watch's own verdict at the current head: approve / request changes | director / author | done until a push |
| The watch's approval carried from a patch-equivalent head | director | stops |
| `max_change_requests` change requests from the watch at distinct heads | director | stops: the loop diverged |
| A review is running for this head | reviewer | waits; one review per head |
| The last review ended `no_verdict`, or `held` by a dry run | director | stops until a push or a retry |
| The last review failed | reviewer | retries after 30 minutes, doubling to 6 hours; stops after 4 failures |
| Head and last activity both younger than `quiet` | settling | waits |
| Otherwise | reviewer | offers a review |

A verdict counts only at the commit it names, so a push puts the PR back in the reviewer's turn. When the PR's owner can receive automated repairs, the change-request count stops being the limit and the repair budget governs instead (see [Repair routing](#repair-routing)).

### Mend turns

The pinned `turn` decision (`defs/mend_turn.star`) for one item:

| What the source and forge show | Turn | The watch |
| --- | --- | --- |
| Midden cannot tell whether the span is in effect | out_of_scope | ignores it |
| An open repair PR exists | see below | follows it up |
| A repair PR merged less than `burnin` ago | burnin | waits for the item to close |
| A repair PR merged longer ago and the item is still open | director | stops |
| A repair is running | mender | waits |
| `max_pull_requests` repair PRs were closed unmerged | director | stops |
| The last mender reported nothing to repair | director | stops until a retry |
| The last repair failed | mender | backs off as for reviews; stops after 3 failures |
| Otherwise | mender | offers a repair |

For the open repair PR:

| The pull request | Turn | The watch |
| --- | --- | --- |
| A follow-up or rebase is running on it | mender | waits |
| Carries `hold_label` with activity within `hold_lease`, or held by an activation | author | waits |
| A restack is pending | mender | runs the rebase stages |
| CI failed and has not been triaged, or failed transiently and has not been rerun at this head | settling | inspects the failure, or reruns the failed Actions once per head |
| CI is the only need, and every failed target is outside the patch's packages and fails the same way at the merge base | director | names the targets; starts no mender |
| A task assigned to it has not started on its brief, it conflicts, it has a change request at its head from anyone but the minion's identity, or CI fails once a verdict exists or after `verdict_wait` | mender | starts a follow-up |
| The follow-up at this head pushed nothing | director | stops until the head moves |
| `max_follow_ups` follow-ups at earlier heads | director | stops: not converging |
| Approved at its head with CI `success` or `warning` | director | done: ready to merge |
| Otherwise | review | waits for CI or a reviewer |

A follow-up resumes the Pi session that opened the PR when that session still exists. It settles as `updated` only when the forge shows a new head; `no_fix` with an unchanged head settles as `no_change`. Mend watches only read midden: nothing here opens, closes or edits a span.

### Admission

A sweep offers; the scheduler admits. Requests from every job wait in one queue ordered by class (`unblock`, `review`, `follow_up`, `new`, in the instance policy's `priority()` order), then explicit requests first, then `priority` (lower first), then age. A job's next sweep replaces all its waiting requests, and each request re-checks its head when it starts. A worker needs one of its own job's slots and must fit under the instance policy's `capacity(compute = ...)` and optional `admit()` hook. The instance policy is edited at `/instance`; its first revision is the packaged default policy.

## Holds

| Hold | Where | Effect |
| --- | --- | --- |
| Draft or `WIP:` title | Forge | Never reviewed or landed |
| `hold_labels` on `review_minion` (default `["wip"]`) | Forge label | Blocks starting a review while the PR has activity within `hold_lease` (12 hours); a lapsed label is named in the next review's reason |
| Same labels at publication time | Forge label | A finished review is recorded `stale` instead of posted |
| `hold_label` on `mend_minion` (default `wip`) | Forge label | Someone else holds the PR while active within `hold_lease`; with `visible_follow_up_hold`, the label holds without lapsing and the minion adds it during its own follow-ups |
| Activation hold | Firestorm | A running follow-up or rebase holds its PR; reviews and auto-merges wait |
| Landing hold labels | Forge label | `do not merge`, `playtest`, `stale needs rework`, `wip`, plus the watch's hold and exclude labels, block protected landing at any age |

## What a review watch does on the forge

### A review

For each admitted PR the watch fetches the head, base and trusted ref, checks out the head in a free slot, and starts a `critic` with the trusted ref's instructions and the review packet. The critic gets the identity's token to read threads and CI logs; the watch does the posting. The critic ends by calling `firestorm_submit_review` with `approve`, `request_changes` or `no_verdict`. A critic that stops without a report is nudged twice, then failed; one that exceeds its budget or loses its runner is failed. `no_verdict` is final for that head.

With `workflow` instead of `critic`, the review is a Starlark pull flow (panels, lenses, acceptance); see [storms.md](storms.md#starlark-review-workflows).

### Publication

Before posting, the watch reads the PR again. The pinned `review_publication` function then picks one outcome:

- the head, base or patch changed: `stale`;
- WIP, a fresh hold label, an activation hold, or an open repair circuit: `stale` or `held`;
- `dry_run`: `held`. When `dry_run` is turned off, the next sweep posts each held verdict whose PR has not moved;
- a change request whose findings repeat an earlier review on the PR (when `FIRESTORM_EMBEDDING_URL` is set): an owner consultation instead of a new review;
- otherwise: a forge review with `commit_id` set to the reviewed head, signed with the job, activation, model and revision when `sign` is on.

A POST the forge refused can be attempted again. A POST whose outcome is unknown is never repeated: the watch looks for the review's hidden marker for 15 minutes, then records `publication_unresolved`.

### Commit statuses

| Context | Meaning |
| --- | --- |
| `firestorm/review` | Pending while reviewing; success on approval, failure on change request, error on no verdict. Another reviewer's outstanding change request turns it to failure and links to that request. Dismissal or that reviewer's approval clears it. |
| `firestorm/acceptance` | Published only when an acceptance review applies. |
| `firestorm/ready` | Success only for an open, non-draft, mergeable PR with a successful technical review, successful acceptance if present, and repository CI `success`. |

Repository CI ignores `firestorm/*` contexts and the `ci/forgiven` annotation; `warning` does not make `firestorm/ready` green. The `review_continuation` decision may name exact required contexts instead of the aggregate; see [review-decisions.md](review-decisions.md).

### Repair routing

Firestorm records each PR's owner by forge, repository and PR number: a PR opened with `open_pull`, registered with `register_pr`, or observed on a branch assigned to a job. Branch names and shared logins do not establish ownership.

After posting, the watch calls `on_verdict`. The default ignores approvals and unowned PRs and queues a repair prompt for the owner on a change request. Each owner has one active repair at a time, and queued parents go before stacked children. Before delivery the watch checks that the PR still has the reviewed head and a compatible base. The `repair_arbitrator` function picks among competing offers; `firestorm-bundle replay-repair <message-key> --instance <dir>` shows why one won.

Each PR has a repair budget of `max_repairs` (default: `max_change_requests`). When it is spent and the next review still requests changes, Firestorm opens one owner consultation and pauses repair prompts and, with the default `repair_step`, reviews of that PR. Choosing to extend the budget re-evaluates the blocked verdict. A push does not reset the budget.

PR outcomes from webhooks (`merged`, `closed`, `changes_requested`, `ci_failure`) wake the owner only after the watch verifies them on the forge; see [notifications.md](notifications.md).

The review target's pinned `owner_ci_wake` function receives `pr`, `head_sha`,
`annotations`, and the observed `checks` (`id`, `context`, `status`). Check IDs
are local to that observation. The function returns `action` (`notify` or
`skip`), `check_ids` (distinct observed IDs for `notify`, empty for `skip`), and
`reason`. The default selects failing or errored checks, excluding Firestorm
projections and CI annotations. Owner CI wakes are failure notices: every
selected check must have status `failure` or `error`. Otherwise the host
records `non_failing_selection` without consuming the once-per-head wake.
The host still verifies the live PR, ownership, and deduplication before
queueing. `firestorm-bundle replay` compares selections without reading the
forge or queuing anything. A recorded `queued` receipt is not a claim that the
runner accepted the notice, or that a candidate would have passed the live
fences.

### Merging into integration bases

`auto_merge_bases` lists branches the watch may merge into with `auto_merge_method`. It never merges into `trunk` or the trusted ref, and refuses them at validation. It merges an open, unheld, non-draft, mergeable PR into this repository by another author, with no active repair on its branch, at the exact head, with the watch identity's own approval, green `firestorm/ready` and CI `success`. It checks the base repository, not the head's: a fork PR that passes these gates is merged if Forgejo lets the identity merge it, so use Forgejo permissions to keep fork PRs manual. `auto_rebase_bases`, a subset, lets the watch replay a PR whose merge needs an updated base. When the watch's own replay keeps the approved patch identical, the approval can carry to the rebased head if it is still live and applicable: the merge then waits for fresh CI there, not a new review. Acceptance never carries. These checks are looser than [protected landing](#protected-landing)'s, which apply only to the trusted ref. Details: [auto-merge](storms.md#auto-merge-into-integration-branches) and [auto-rebase](storms.md#host-auto-rebase-into-integration-branches).

### Protected landing

A PR into the repository's trusted ref is the director's to merge unless all three of these line up. A PR into `trunk` when `trunk` is not the trusted ref stays director-only:

1. **A landing decision.** The review target's `landing` decision slot defaults to `director_landing`, which always answers `director`. Bind your own machine on the standing review target. It is called twice for each candidate PR on a sweep: on scope facts it must return `action = "observe"` to continue; on detailed facts it may return `action = "squash"` with `landing = squash_request(pr)`.
2. **Delegated delivery.** The PR's owner must be a storm whose task minion sets `merge = "review-watch"` and names this watch in `review_ref`, or the grant's `owner` is `"*"` and the PR has no owner or is owned by a conversation.
3. **An operator grant** in the dispatcher's environment, `FIRESTORM_LANDING_GRANT`: one JSON object, or a list of which exactly one must match.

```starlark
# .firestorm/_landing.star (a leading underscore keeps it from being an entrypoint)
load("@firestorm//defs:landing.star", "Landing", "landing_blocker", "squash_request")

def scope(pr):
    if pr.delivery != "review-watch" or not pr.head_ref.startswith("widget-bot/"):
        return step.done(turn = "director", action = "director", reason = "Not delegated")
    if not pr.detailed:
        return step.classical(turn = "landing", action = "observe", reason = "Read live evidence")
    return ready

def ready(pr):
    reason = landing_blocker(pr, ["CI / test (pull_request)"])
    if reason != None:
        return step.wait(turn = "landing", action = "wait", reason = reason)
    return step.classical(turn = "landing", action = "squash", landing = squash_request(pr), reason = "Ready")

widget_landing = storm.machine(name = "widget_landing", entry = scope, args = [Landing], decision = True)
```

Bind it with `decisions = {"landing": storm.machine_ref(":_landing.star", "widget_landing")}` in the `review_minion(...)` call. The grant:

```sh
FIRESTORM_LANDING_GRANT='{"repo":"https://forge.example.com/example/widget","job":"widget-review",
  "owner":"sv-ship","reviewer":"widget-reviewer","author":"widget-bot",
  "landing_login":"widget-lander","base":"main","head_prefixes":["widget-bot/sv-ship-"]}'
```

| Field | Meaning |
| --- | --- |
| `repo`, `job`, `base` | Forge URL plus `owner/name`, the review watch's job id, and the PR base. |
| `owner` | The owning job id, or `"*"` for unowned and conversation-owned PRs. |
| `reviewer`, `author` | The review watch's login and the PR author. The reviewer must differ from both `author` and `landing_login`. |
| `landing_login` | Who merges. Equal to `author`: the dispatcher's `FIRESTORM_AUTHOR_TOKEN`. Otherwise: `FIRESTORM_LANDING_TOKEN`, which must differ from the reviewer's and author's tokens and cannot be named by any identity. |
| `head_prefixes` | Literal head branch prefixes; each must contain a `/` and end in `-`. |

Whatever the chart says, the host merges only a same-repo, open, mergeable, non-WIP, unheld PR with no running repair or rebase, no shared or stacked ancestry, at most one `Stack parent:` declaration naming the base, no outstanding change request, the reviewer's live direct approval at the head, green required CI, `firestorm/review` and `firestorm/ready`, and passing acceptance when required. Before merging it re-reads the PR, the open-PR graph, both branch tips, the bound bundles and the grant, then sends a head-pinned squash. It never deletes a branch, queues, rebases or force-pushes. Keep Forgejo's own branch protection in force: its merge API pins the head, not the base. Every evaluation is journaled as a `landing_effect` transition, and `firestorm-bundle replay` replays the `landing` decisions without merging.

### Prime merges

A task minion's `merge` sets how a storm's PRs land. `auto` (the default) merges a PR into one of the storm's own branches when it is approved at its head, mergeable, unheld, not being restacked, and CI is `success` or `warning`; it never merges into the trusted ref. `director` leaves every merge to a human. `review-watch` delegates trusted-ref PRs to the review watch's protected landing.

## Rebase stages

A rebase runs in a disposable worktree on the identity of the minion that asked for it:

1. Git rebases the PR onto its base. Multi-commit conflicts and merge commits fall back to one commit of the PR's net change.
2. Conflicts in listed `sinbin_ledgers` take the lower count per entry. Mergiraf, from the repository's `bin/` or the host, resolves structured source files.
3. Remaining conflicts go to the `resolver` actor, bounded by `resolve_within`.
4. The host checks the live head and base again and pushes with `--force-with-lease` at the observed head. The new head goes through review and CI again.

## Watchdog

The watchdog samples a storm's scorecard every `every`, at no model cost. Alarms are `dry_spin`, `token_starvation`, `plan_thrash`, `fake_closure`, `zero_delta_drift`, `escalation_churn` and `premature_victory_stall`. Each new alarm wakes the `auditor` once, with a dossier; the same cause does not wake it again for two hours. `authority` limits what it may do: `advise` reports findings, `steer` also stops dead tasks and stuck child primes, `redrive` also restarts the prime on a fresh session with a compensating direction.

## Triggers

A watch sweeps when one of these happens. For a review watch, the `reactor` function chooses the reason.

| Reason | Cause |
| --- | --- |
| `startup` | The job has never swept. |
| `interval` | The shortest `storm.timer(every = ...)` in the trigger's `on` elapsed. With no timer the watch never sweeps on a schedule. |
| `trigger:<sources>` | A trigger request arrived (below). |
| `slot_freed` | A slot freed while reviews were waiting. |
| `flow_replay`, `scheduled_wake`, `allocation_changed`, `bundle_changed`, `offers_invalidated` | Pending workflow work, a due wake, a changed allocation or bundle, or withdrawn offers. |

**Per-watch endpoint.** `POST /api/watches/<job>/trigger` with `{"source", "reason", "retry"}`. Set `FIRESTORM_WATCH_SECRET` on the console to require `Authorization: Bearer <secret>` or an HMAC of the body (`X-Forgejo-Signature`, `X-Gitea-Signature` or `X-Hub-Signature-256`). A Forgejo delivery here becomes source `webhook:<event>`; a standing watch accepts only the events listed in `storm.webhook(repo, events = [...])` and drops the rest. Requests from one source coalesce until the sweep takes them. The console's "Sweep now" button sends no secret, so it is refused once `FIRESTORM_WATCH_SECRET` is set.

**Project webhooks.** `source.webhook(name, path, secret_ref, verify)` binds `/api/webhooks/<owner>/<repo>/<name>` to a completion-only flow with a concrete `repo`. The console verifies `hmac_sha256` (every supplied signature header must match) or `bearer`, stores bodies up to 1 MiB, and answers `202` with an `event_id`, or `503` while the secret is unprovisioned. The packaged `receive_forgejo` in `@firestorm//defs:forgejo_webhook.star` (wired up in `storms/full.Stormfile`) maps Forgejo PR, review, comment, status, Actions and push events to `ctx.actions.trigger_watch(watch, retry = [pr])` or `ctx.actions.wake_pr_owner(watch, kind, pr)`. PR numbers from a project webhook only scope the sweep's observation.

**Retry.** `retry` on the per-watch endpoint or MCP `trigger_sweep` names PRs (or span ids) whose attempts gave up: `no_verdict`, `failed`, `stale` and `held` reviews; `no_fix`, `failed` and `no_change` repairs. Those attempts are marked `retired` and stop counting. A posted verdict is not retried.

**Classical timers.** `source.timer(name, every, payload, policy, max_catch_up)` runs a completion-only flow on UTC-aligned ticks, with no watch involved. The first poll sets a checkpoint without firing. A backlog fires the newest tick (`coalesce`, default), nothing (`skip`), or up to `max_catch_up` (1-100, default 10) ticks in order (`catch_up`).

## Inspecting a watch

| Where | Shows |
| --- | --- |
| `/watches/<job>`, `GET /api/watches/<job>` | Last sweep and reason, each item's turn, reason and age, recent reviews or repairs, and a "Sweep now" button |
| `/jobs/<job>`, `/jobs/<job>/workflow` | The job's agent sessions; the applied workflow graph |
| `/events` | Lifecycle events such as `review_repair_circuit_open` and `classical_auto_rebase`; payloads in [pr-events.md](pr-events.md) |
| `/instance` | The admission queue and why each request waits |

The console serves MCP at `/mcp` (streamable HTTP, stateless). It adds no authorization of its own; put it behind your auth proxy.

| Tool | Answers |
| --- | --- |
| `overview` | Every job; per watch, its last sweep and items per turn; the admission queue |
| `watch` | One watch's turn table and recent reviews or repairs |
| `pull_request` | One PR's observed turn, Firestorm reviews, restack, and live forge state |
| `flake_span` | One mend item's turn, repairs, and follow-ups |
| `storm`, `conversations` | One storm; loose and attached conversations |
| `sessions`, `session`, `transcript` | Agent sessions and what they said and did |
| `consultations`, `consultation` | Owner questions and decisions |
| `efficacy`, `agent_audit` | A storm's scorecard; one agent's leases and ledger lines |
| `trigger_sweep` | Asks a watch to sweep, with optional `retry`; records the caller as `mcp:<X-Auth-Username>` or `mcp:lan`. The only write. |

## Configuration

Durations use `duration.minutes/hours/days`. Attributes marked tunable can be overridden at runtime (see [storms.md](storms.md#dynamic-parameters)).

### `review_minion`

| Attribute | Default | Meaning |
| --- | --- | --- |
| `repo`, `identity` | required for a standing watch | The repository and the account reviews post as. A credential that authenticates as another login stops the watch. |
| `critic` / `workflow` | one required | A single critic actor, or a Starlark review workflow with `workflow_options`. |
| `report_protocol` | `prompts/review_protocol.md.j2` | The report contract rendered into the critic's prompt. |
| `mounts` | `[]` | Read-only host paths for the critic. |
| `slots` | 3 (tunable) | Concurrent reviews and worktrees. |
| `quiet` | 5 minutes | How long head and activity must be still before a review. |
| `hold_labels`, `hold_lease` | `["wip"]`, 12 hours | See [Holds](#holds). |
| `max_change_requests` | 3 (tunable) | Change requests at distinct heads before the director's turn. |
| `max_repairs` | `max_change_requests` | Automated repair rounds per PR. |
| `sign`, `dry_run` | `True`, `False` (tunable) | Sign posted reviews; record verdicts without posting. |
| `auto_merge_bases`, `auto_rebase_bases`, `auto_merge_method` | `[]`, `[]`, `"squash"` | Integration merging; see above. |
| `on_verdict`, `repair_step`, `repair_arbitrator` | `defs/review_repair.star`, `defs/repair_arbitration.star` | Repair routing policy. |
| `reactor`, `review_publication` | `defs/review_reactor.star`, `defs/review_publication_v1.star` | Sweep scheduling; publication outcomes. |

Decision slots, overridable with `decisions = {...}` using the same kind of reference:

| Slot | Default | Decides |
| --- | --- | --- |
| `turn` | `review_turn.star` `review_turn` | [Review turns](#review-turns) |
| `review_sweep` | `review_sweep.star` `review_sweep` | Read-side effect order and review selection |
| `auto_rebase` | `auto_rebase.star` `auto_rebase_v1` | Integration replays |
| `review_continuation` | `review_continuation_v1.star` | Readiness, required checks, merge routing |
| `review_status`, `verdicts_at_head` | `review_turn.star` | Status projection; which verdicts count at a head |
| `landing` | `landing_turn.star` `director_landing` | [Protected landing](#protected-landing) |

`turn_baseline` and `turn_compat` are also slots; leave them at their defaults. The trigger is `source.forgejo_pulls(repo, identity, active_within = None, exclude_labels = [])` with the same repository and identity as the target.

### Custom review selection

`review_sweep` must be a `storm.machine` taking one record, with entries `review_sweep_turn` and `select_review`; the watch refuses to bind anything else. After each sweep has built its offers, the host calls `select_review(facts)` with `facts.candidates`, a list of `{key, requested}`. A `key` is opaque: `pr:<number>` for a plain review, `pr:<number>:<future>` for one reviewer of a panel, so return the keys you were given rather than building them. The result must be `step.classical(offers = [dict(key = ..., priority = ...), ...])`:

- each `key` must be a string naming an observed candidate, at most once;
- each `priority` must be an `int`; lower values start sooner within the request's class and explicit-request tier;
- a candidate left out is not offered this sweep.

The stock selector offers every candidate at priority 0. If the selector raises or returns anything else, the decision is journaled as refused, the scheduler withdraws every request this watch still has waiting from its previous sweep, and the sweep fails with that error. Nothing from the watch is admitted until a later sweep selects successfully. The selector can be called with an empty `candidates` list, on a sweep that recorded work but has nothing to offer; return `step.classical(offers = [])` then.

### `mend_minion`

| Attribute | Default | Meaning |
| --- | --- | --- |
| `repo`, `identity`, `mender` | required (`repo` comes from the storm under a prime) | Where repairs are committed and pushed, as whom, by which actor. |
| `review_ref` | required | The review watch that reviews its PRs. |
| `rebase_ref` | `None` | A `rebase_minion` for conflicts. |
| `branch_prefix` | `""` | Repair branches are `<prefix><item id>-<slug>`; that name claims the item. Empty: the prime's prefix, or `firestorm/flake-` / `firestorm/ledger-` for standing watches. |
| `slots` | 2 (tunable) | Concurrent repairs and follow-ups. |
| `max_open` | 0 (tunable) | Open repair PRs before new repairs wait; 0 is unlimited. |
| `max_pull_requests` | 2 (tunable) | Repair PRs closed unmerged before the director's turn. |
| `max_follow_ups` | 3 (tunable) | Follow-ups at distinct heads before the director's turn. |
| `verdict_wait` | 4 hours | How long failing CI waits for a review before a follow-up. |
| `hold_label`, `hold_lease`, `visible_follow_up_hold` | `"wip"`, 12 hours, `False` | See [Holds](#holds). |
| `burnin` | 3 days | How long a merged repair may wait for its item to close. |
| `merge` | inherit (`auto`) | `auto`, `director` or `review-watch`; see [Prime merges](#prime-merges). |

### `rebase_minion`

| Attribute | Default | Meaning |
| --- | --- | --- |
| `repo`, `identity` | `repo` optional, `identity` required | The rule's account. A managed rebase pushes with the forge account of the mender that requested it, so that account needs push access to the branch. |
| `sinbin_ledgers` | `[]` | Repository `.sinbin` files whose conflicts resolve to the lower count. |
| `resolver`, `resolve_within` | packaged `resolver` actor, 45 minutes | The conflict agent and its deadline. |

### `watchdog_minion`

| Attribute | Default | Meaning |
| --- | --- | --- |
| `auditor` | required | The auditor actor. |
| `every` | 15 minutes | Sampling interval. |
| `dry_spin_tasks`, `dry_spin_hours` | 5, 3 (tunable) | Tasks without a PR, or hours with nothing merged, before `dry_spin`. |
| `max_idle_token_hours` | 2 (tunable) | How long a token may sit idle. |
| `max_item_events` | 12 (tunable) | Plan events on one item before `plan_thrash`. |
| `authority` | `"advise"` | `advise`, `steer` or `redrive`. |
| `targets` | `[]` | Accepted, but the host runs a watchdog only through a prime's `watchdog_ref`. |

### `prime`

| Attribute | Default | Meaning |
| --- | --- | --- |
| `head` | required | The supervisor actor. |
| `minion_ref`, `review_ref` | required | Task minion and review watch. |
| `rebase_ref`, `watchdog_ref` | `None` | Optional rebase minion and watchdog. |
| `allocation` | required | `storm.allocation(tokens, implementer =, finisher =, prime =)`: open assignments and per-bucket limits. |
| `branch_prefix` | a fixed namespace in `minions.star` | Namespace of the storm's branches; `{job}` is replaced by the storm's job id. Always set it. |
| `catch_up_jobs` | `[]` | Storm ids that start with the rebase minion attached. |
| `repo`, `mounts` | `None`, `[]` | The repository (omit for a global template bound when a storm starts) and read-only host paths. |
| `investigator`, `investigator_abi`, `midden_resource` | `None`, `"v1"`, `""` | Optional CI investigator hook; see [investigators.md](investigators.md). |

### Running

The dispatcher runs every watch. Its environment needs each identity's token (the variable named by `storm.env_secret`, or a signed-in `op` for `storm.onepassword`) and `FIRESTORM_BRIDGE_URL` set to the console's URL. `FIRESTORM_RUNNER_BIN` names the runner binary; without it the dispatcher starts runners with `bazel run`. Landing grants and tokens belong only in the dispatcher's environment. Unit templates are in `systemd/`.
