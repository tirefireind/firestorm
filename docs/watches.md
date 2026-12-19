# Workflow sources and their watches

A campaign works a Tattle queue. A workflow may instead declare a **source**: where its work comes from. The dispatcher polls a source on its schedule, or sooner when something outside asks, and starts the agents that what it finds calls for. There are five kinds of watch. [Timers](#timers) run classical flows without creating a watch. `forgejo_pull_requests` gets every reviewable pull request reviewed, and most of this page is about it. `midden_flake_spans` gets every test that midden holds a flake span for repaired: see [Mending flake spans](#mending-flake-spans). `sinbin_ledger` works through a repository's [sinbin](https://git.tirefireind.us/arrdem/source/src/branch/trunk/projects/sinbin) ledger the same way: see [Burning down a ledger](#burning-down-a-ledger). `chit_frontier` reads chit's dispatch frontier and starts nothing: see [Reading chit's frontier](#reading-chits-frontier). `supervisor` starts a head agent the director talks to, which works toward a goal through implementers and supervisors under it: see [Supervisors](#supervisors).

The service that drives a source is its *watch*, which is the name its console page, API and MCP tools carry. For Stormfile jobs, the applied workflow names the minions and their actor settings. See [Configuration](#configuration).

Forgejo is the source of truth. A watch keeps only what the forge cannot tell it: when it first saw each head, which review activations it started, and how they ended. Delete its tables and the next sweep reaches the same decisions, less the debounce it had already waited out.

## Timers

A trusted Stormfile can run a classical flow on a timer. Give the rule a concrete `repo` and a Starlark implementation, then put this trigger in its flowset (omit `on`):

```python
storm.trigger(
    target = report,
    source = source.timer("daily-report", duration.days(1), {"topic": "usage"}),
)
```

The implementation receives `ctx.event` with `kind = "timer"`, the source name in `source`, the scheduled UTC Unix second as a string in `key`, the actual `observed_at` time, the JSON `payload`, and the pinned `manifest_id`. It must return a JSON result via `ctx.actions.done(result)`. Timer flows cannot start actors, publish, or request host resources.

Ticks align to multiples of the interval since the UTC epoch. The first poll establishes a checkpoint without firing retrospectively. When more than one tick is due, `policy = "coalesce"` (the default) emits the newest tick, `"skip"` drops them all, and `"catch_up"` emits the newest `max_catch_up` ticks in order (default 10, maximum 100). Checkpoints advance past dropped ticks as well. They are scoped to the forge, repository, target and source name. A cadence change starts at the current time without rewinding; a restart resumes the existing checkpoint. The dispatch database keeps the timer receipts and checkpoints together, so committed ticks are not emitted again.

## Review reactor

A `review_minion` pins a `reactor` function in its bundle. The host calls it as
`reactor(phase, facts)` to select the sweep reason and trigger receipts, order
collection and scheduled wake delivery, and select a collector effect for
reported, overdue, settled, or missing reviewers. It also decides whether to
attempt to release each held verdict on a sweep, including held workflow
verdicts. The `held` phase sees an `activation_id` for a single-review case
or a `workflow_run_id` for a workflow. The schedule receives the workflow
replay clock and pending repair facts separately and decides when those
facts warrant a sweep. A schedule can select trigger IDs for a sweep via
`triggers`, discard them via `drop_triggers`, or leave them pending by
omitting them from both. Triggers arriving during collection also remain
pending for the next tick. When rebinding withdraws queued review offers,
`offers_invalidated` stays true until a successful sweep. The default reactor
uses it to request a fresh sweep even on a webhook-only watch; a custom pin
can defer instead. Withdrawn offers cannot start under the new binding.

The host still fences the observed revision before collecting on a due sweep
or bundle change. It refuses effects that do not match an observed runner or
would exceed a runner budget or continuation limit. It retires reportless
runners at the budget ceiling even if the pin waits or is refused. If the
reviewer already submitted a report, the host can stop the exhausted runner
without consuming its report; the report and slot stay with the case until
it closes normally. A workflow report received before the actor deadline
remains pending if the reactor delays delivery past that deadline. Stop,
pause, lease release, and publication checks do not depend on the reactor.
Chart jobs and bundles built before the `reactor` field use the immutable v1
compatibility rule. Changing the stock export only affects newly built bundles;
a declared pin that errors does not fall back to v1.

The decision journal records validated reactor decisions, including no-sweep
plans and per-reviewer waits. Each entry keeps the function pin, the projected
facts and host safety ceiling, and the selected result, not report bodies or
runner payloads. `firestorm-bundle replay` compares a supplied Stormfile against
those observations without firing wakes, sweeping, or collecting reports. It
matches the original target and declared repository even after the live watch
rebinds. Each decision is replayed independently: a different schedule does
not synthesize downstream observations.

## Whose turn

Each sweep sorts every open pull request, in this order:

| Forge state | Turn | The watch |
| --- | --- | --- |
| Outside `scope`: below `min_pr`, off a non-empty `only_pulls` list, carries an `exclude_labels` label, opened more than `max_age_hours` ago, or untouched for `active_within_hours` | out of scope | ignores it without a further forge call |
| `WIP:` title or draft | author | waits |
| Carries a `hold.labels` label, and has had activity within `hold.expires_hours` | author | waits: someone is changing the branch |
| Head is a registered storm branch or a configured `auto_merge_bases` branch with open same-repo child PRs, and no explicit review request | author | waits for the children to merge or close |
| Verdict from `login` at the current head | author (changes requested) or director (approved) | is done until a push |
| `verdict.max_change_requests` change requests at distinct heads, none at this one | director | stops: the loop diverged |
| A review activation running for this head | reviewer | waits; one review per head at a time |
| The last review at this head ended `no_verdict`, or `held` by a dry run | director | stops until a push |
| The last review at this head failed | reviewer | retries after `retry.after_seconds`, doubling per attempt to `retry.cap_seconds`, and gives up at `retry.attempts` |
| Head first seen, and pull request last changed, less than `ready.quiet_seconds` ago | settling | waits |
| Otherwise | reviewer | starts a review if a slot is free |

### Holding reviewers off a branch in flux

A watch reviews any head it can as soon as it can, which is the point of it. Someone changing a branch needs a way to say "not yet" that costs one call and cannot be forgotten forever. That is a hold label (`hold.labels`, for example `wip`): while a pull request carries one, it is the author's turn and no review starts.

- **It gates starting a review, not landing one.** A review already running when the label appears is still posted if the head has not moved. It is bound to the commit it read, and it is what the author is about to want.
- **It is a lease.** The label holds while the forge has seen activity on the pull request within `hold.expires_hours` (12 by default). Working renews it: a push or a comment. A label left by a session that died lapses, and the pull request is reviewed again with the lapse named in the reason. Set `hold.expires_hours` to `None` for a hold that never lapses.
- **It is not `WIP:`.** A `WIP:` title makes the forge treat the pull request as a draft, and is for work that has never been ready. A hold label leaves the title, the reviews and the merge queue's view alone.

Umbrella review deferral does not apply to ordinary stacked feature branches: a parent in a linear stack can still be reviewed before its child. An explicit `request_review` bypasses only the open-child hold. A pinned review chart can disable deferral with `defer_with_open_children = False` in `ReviewPolicy`.

A verdict counts only at the commit it names. An approval of a superseded head authorizes nothing, so a push puts the pull request back in the reviewer's turn.

`/watches/{id}` shows this table with how long each pull request has been in its turn, and the reviews with links to their sessions and posted reviews. `/api/watches/{id}` is the same as JSON.

## A review

The watch owns a bare clone and `slots` fixed worktrees under `<instance_root>/watch/<id>/`. Nothing touches a person's checkout. For a pull request it fetches three commits (the head, the base, and the trusted branch), checks the head out in a free slot, and starts a `critic` activation there. A slot's path never changes, so Bazel's output base for it stays warm from one review to the next.

The critic is a Pi agent told to follow the repository's own review skill as a dry run, reading the skill and the rules it names with `git show <trusted commit>:<path>` so a pull request cannot rewrite the rules it is judged by. It runs in a bubblewrap namespace with:

- its checkout writable, and the watch's Bazel cache;
- the clone's Git store read-only apart from its own worktree's index, so it can read history and cannot move a ref;
- each `readable` path read-only;
- the reviewer account's forge token, as `FORGEJO_TOKEN` with `FORGEJO_HOST` and `FORGEJO_REPO`, so `fj` works unconfigured.

The token is there to read: pull request threads and CI logs, so the critic can see whether the change caused a failure. The critic is told not to write with it, and the watch still does the posting, but nothing technical stops a critic that holds the reviewer's token from posting as the reviewer. Set `agent_credential` to `False` to withhold it.

The watch writes the credential to a private file in the activation's directory for the runner to read once, and removes it when the review ends. It never appears on a command line or in the journal.

It finishes by calling `firestorm_submit_review` with `approve`, `request_changes` or `no_verdict`. Firestorm refuses a verdict that names another pull request or head than the one assigned.

### CI is not the critic's call

A review is of the change, and its verdict is posted whatever CI says. Whether the tests pass is CI's and the merge queue's to say, and what a red run means is automated forgiveness's to decide. The watch does not wait for CI to finish before it reviews, and does not hold a verdict for it. A critic may read a failing log, where there is one, for one purpose: to learn whether the change caused the failure, which is a blocking finding like any other. It lists the failing labels it could not tie to the change in `ci_unrelated`, which says nothing about the verdict and shows where forgiveness has a gap.

## Posting

The watch posts the review itself, with `commit_id` set to the reviewed head. It rechecks the pull request before posting; a failed POST leaves the verdict saved for retry without a second review.

When a PR disappears from a complete open-PR snapshot, gets a different head, is retargeted, or no longer has the pinned patch, the watch records the old review as `stale` before cancelling its runner. A technical review continues across a base-only move that leaves its patch unchanged. An acceptance panel certifies the exact head and base together, so a base change retires that whole run, including its old lenses. The case records the cancellation trigger, not an inference about what happened on the forge: for example, an absent PR is `pr_no_longer_observed`, not necessarily closed. The runner records a confirmed interruption as `cancelled`. An obsolete report cannot publish or spend a repair round, even if it was already held for publication when the patch changed.

The watch keeps the slot until shutdown is safe, then admits the latest eligible review normally. This does not block writers or recover tokens already spent. External changes are detected at the next watch observation; Firestorm's own merges also wake the affected repository's review watches.

A critic that ends its turn without a verdict is nudged up to `retry.nudges` times and then failed. One whose runner vanishes or whose budget runs out is failed. `no_verdict` is final for that head: it means the reviewer finished and could not decide, which a retry would not change.

### Forgejo commit statuses and integration auto-merge

The watch publishes `firestorm/review` on the exact head it reviews: pending on dispatch, success on approval, failure on requested changes, and error when it returns no verdict. The review minion’s pinned `review_status` function reconciles the technical verdict with independent native reviews. An outstanding change request from another reviewer fails both `firestorm/review` and `firestorm/ready`, names the reviewer, and links to their request. This projection is mandatory even when the project supplies its own status policy. Comments, new pushes and another reviewer’s approval do not clear it; dismissal or that reviewer’s subsequent approval does. Firestorm records the last acknowledged status so subsequent sweeps do not repost an unchanged live status. If a status differs at the forge, Firestorm must publish a correction rather than relying on its older acknowledgement. A status publication error does not prevent the watch from dispatching or posting the review itself.

`firestorm/ready` is green only for an open, non-draft PR with a successful technical review, successful `firestorm/acceptance` if that status is present, and explicit repository CI success. Repository CI ignores all `firestorm/*` contexts, so readiness never waits on itself. On branches configured with `auto_merge_bases`, the watch requires a successfully published green `firestorm/ready` as well as the existing exact-head and mergeability checks. Missing, pending, or warning CI never qualifies. Marge does not treat `firestorm/*` lifecycle statuses as repository CI; its native review gate remains independent.

### Operator-only trunk squash handoff

Protected PRs go to the director by default. To delegate delivery, bind a Starlark
`landing` decision on the **standing review target**. It can settle to `director`, `wait`,
or request a classical `squash`. The traced `landing` decision is separate from the
technical review's `turn`: an approval is not a merge request. The rule's default
landing chart always returns `director`. The existing `auto_merge_bases` and
`auto_rebase_bases` settings still reject `trunk` and the trusted ref.

#### Contact Light example

1. Copy [`contact_light_landing.star`](examples/contact_light_landing.star) to `.firestorm/_landing.star`
   on the Contact Light policy change. In `cl-review = review_minion(...)` (or `review_panel(...)`), add:

   ```starlark
   decisions = {"landing": storm.machine_ref(":_landing.star", "ktf_landing")},
   ```

   The example selects `contact-light/source`, `cl-review`, `sv-ktf`, `arrdem/sv-ktf-`,
   `claude` / `claude-reviewer`, and `trunk`. It requires the exact Forgejo context
   `Bazel Test / Test (pull_request)`. Additional campaign checks belong in this reviewed
   file, not in dispatcher JSON. Keep any prime catch-up policy on the prime, not here.
2. Set `merge = "review-watch"` instead of `merge = "director"` on the `cl-tasks`
   mend target used by `sv-ktf`. Keep `review_ref = cl_review`, and keep that task minion
   attached to the prime. If other primes must retain their explicit director workflow,
   use a separate task target and prime template for them or for KTF. `review-watch`
   delegates only to the linked standing reviewer in the same applied repo bundle; it
   does not enable the supervisor's `merge = "auto"` integration-branch path. The chart
   and grant still select `sv-ktf` specifically. Ownership is a recorded PR registration,
   not inferred from a name prefix or shared login. `open_pull`/`register_pr`, or a
   recognized mender publication, record it; a task ending `no_change` does not erase it.
3. Check and replay the candidate before letting it deliver:

   ```sh
   bazel run //projects/firestorm:firestorm-bundle -- check /path/to/contact-light/.firestorm
   bazel run //projects/firestorm:firestorm-bundle -- replay /path/to/contact-light/.firestorm \
       --instance /path/to/private/instance --since 24h --project contact-light/source
   ```

   Review and merge the policy through the normal GitOps path; the dispatcher reconciles
   from the registered trusted ref. With no grant, even an affirmative chart cannot
   land a PR. For new scope gates, replay can report that detailed inputs were not previously
   collected; running the trusted binding without a grant collects them safely. Inspect
   `landing` observations (scope and settled), plus the `landing_effect` outcome. Replay
   does not execute effects.
4. Only after verifying the intended decisions, the dispatcher operator can install a
   capability ceiling in a private, dispatcher-only `~/.config/firestorm/<instance>.landing.env`:

   ```ini
   FIRESTORM_LANDING_GRANT='{"repo":"https://git.tirefireind.us/contact-light/source","job":"cl-review","owner":"sv-ktf","reviewer":"claude-reviewer","author":"claude","landing_login":"claude","base":"trunk","head_prefixes":["arrdem/sv-ktf-"]}'
   ```

   Setting `landing_login` exactly equal to `author` explicitly selects the dispatcher's
   existing `FIRESTORM_AUTHOR_TOKEN`. No additional credential is needed. Forgejo grants
   merge permission per user: in this mode the topic author also has native merge rights.
   The dispatcher's evidence checks govern Firestorm, not other uses of that token.
   For isolation, deny the author native merge rights, name a separate landing account
   and provision its `FIRESTORM_LANDING_TOKEN` only in this file. Neither mode falls back
   to another credential. The reviewer must always be independent of both roles.

   On a staged systemd installation, protect `<instance>.landing.env` with mode `0600`
   and add the following to the instance-specific user-unit drop-in
   `~/.config/systemd/user/firestorm-dispatch@<instance>.service.d/landing.conf`:

   ```ini
   [Service]
   EnvironmentFile=-%h/.config/firestorm/%i.landing.env
   ```

   Do not put either value in the shared `<instance>.env` read by the web and tmux
   services or in the service manager's environment. Reload user units with
   `systemctl --user daemon-reload`, then restart only
   `firestorm-dispatch@<instance>.service` (see the [online restart contract](online-restart.md#user-services)).
   An absent or invalid grant denies the effect. The grant allows one exact
   repository/watch/owner/base and set of users, with literal topic prefixes; it cannot
   request a merge or choose which checks a campaign requires.

To roll back, remove the grant and landing token from `<instance>.landing.env` and restart
**only** the dispatcher using the same activation procedure. Revoke the dedicated credential
if needed, then restore `cl-tasks` to `merge = "director"` and remove the review target's
`landing` override on the trusted ref. The review watch can continue normal reviews without
the landing grant.

The host enforces a same-repository PR, a distinct reviewer with a live exact-head
approval, green repository CI, `firestorm/ready`, and applicable acceptance. A push, an
unrelated approval, or a comment cannot clear an undismissed change request. Drafts,
WIP, active or expired hold labels (including `do not merge` and `playtest`), repair and
rebase blockers, and shared or stacked PRs are ineligible. If a PR declares a `Stack parent:`,
use one declaration: the bare trusted branch (optionally in backticks), or a Markdown link
whose caption is the exact branch and whose URL is the exact branch page in the same forge
and repository. A link to another PR, another URL, or multiple declarations blocks landing;
the live Git stack check still applies. A warning in `ci/forgiven` is an annotation, not a
substitute for a green required check. On an affirmative decision,
the host refreshes the decision's evidence, checks both branch tips, and sends a head-pinned
squash only if the evidence and bound policy are unchanged. It never queues, deletes a
branch, rebases or force-pushes on rejection. Keep native Forgejo protections and required
reviews/checks in force. The reviewer should not have trunk merge rights. Forgejo pins the head, but not the base and all observed
facts in the same transaction as the merge; the rereads narrow but do not eliminate that race.

### Routing a posted review back to its owner

Firestorm records ownership by forge, repository and PR number. One job may own any number of PRs. `open_pull` registers the PR it creates. The watch also registers PRs it observes on an assigned branch, including PRs created or updated by shell commands. A writable chat starts with an assigned working branch and can reserve additional branches with `create_branch`; it can use `register_pr` to explicitly register a PR it authored from one of them. Branch naming, a shared Forgejo login, and local Git push reflogs do not establish ownership. For an existing unassigned branch, a trusted caller can explicitly register the PR owner in the store.

`review_minion` calls its `on_verdict` Starlark function after a review is posted. The default ignores unowned PRs and non-change verdicts and asks the owning writable chat to repair the reviewed branch. Supervised tasks keep their own minion lifecycle. A trusted `Stormfile` can override the function with `on_verdict = storm.function(":repair.star", "route")`. The function receives a record with the PR, reviewed head, owner, attempt counts and review text. See [`review_repair.star`](../starlark/firestorm_starlark/defs/review_repair.star) for the effect contract. The facts and decision are stored beside the queue.

For writable-chat PRs, a hard circuit breaker counts repair rounds across heads, watches, and runner sessions. The budget is `max_repairs` if set, otherwise `max_change_requests` (default 3). Older applied bundles may have materialized the previous implicit `max_repairs = 2`; rebuild and reapply those bundles to use the new fallback. A round is counted once when the recipient outbox claims the repair prompt, not when the watch merely queues it. The final allowed repair still gets reviewed. If the budget is exhausted and that review requests changes, Firestorm opens one owner consultation and pauses repair prompts for the PR. The default Starlark policy also pauses review; an applied policy can [continue reviewing while repair is paused](storms.md#host-auto-rebase-into-integration-branches). The `review_repair_circuit_open` event appears in `/events` under Lifecycle.

Choose **Allow 2 more automated repair rounds** to extend the PR's lifetime budget. The publishing watch re-evaluates the blocked verdict with the extended budget if it still matches the PR. The other options leave the repair circuit open and describe the manual Forgejo action. A push alone does not reset this breaker: Firestorm cannot safely distinguish a human push from a repair-agent push. Other PRs keep their own budgets.

To inspect why a repair won arbitration, run `firestorm-bundle replay-repair <effect-key> --instance <dir>`. Use the watch trigger ID for a wake or reopen, the message key for a queued prompt, or the consultation ID for an escalation. The receipt records the ordered offers, winning choice, arbitrator function and bundle revision, and host outcome. Replay runs that exact function with those inputs and never dispatches a repair.
`firestorm-bundle replay-repair-delivery <message-key> --instance <dir>` lists
preflight, pickup, and transport receipts in recorded order and re-evaluates
pinned pickup and delivery-result intents. A matching intent is not authority
to send: a host refusal remains a refusal in the report.

Each owner gets one active repair at a time. Queued parents go before children stacked on them. Only the watch that published a verdict can dispatch its repair, so another watch cannot bypass that watch's pending parent review. A repair published by a standing Stormfile target still requires that target; its saved legacy settings cannot authorize delivery after the target is removed. Any review watch for the repository can release the owner's slot after a push or settled turn, even if the publishing watch is disabled. If a receiver is archived or the publishing watch is disabled, paused, stopped, or archived before outbox pickup, the repair returns to the queue without spending an attempt. Independent repairs can advance, but a stacked child still waits for its queued parent. At outbox pickup it rechecks that the PR still has the last validated base and head. If the base moves, the review watch must verify that it advanced without changing the reviewed patch before allowing delivery. A base that absorbs commits from the PR invalidates the queued repair even if it fast-forwarded and the PR remains mergeable. The verdict remains posted at the same head and does not by itself trigger another review. A closed chat is reopened only for an eligible queued repair; it retains its worktree and launch configuration.

If the publishing watch cannot verify the snapshot after posting, it keeps the route pending and retries without reposting the verdict or spending a repair attempt. Acceptance verdicts require the exact reviewed base at publication and for repair; patch-equivalent base movement is not enough.

[Conflict-rebase prompts](storms.md#host-auto-rebase-into-integration-branches) use the same delivery slot, with one exception to stack ordering: a queued parent conflict prompt cannot run while a child is open, so it does not block that child's review repair.

### Closing finished conversations

After observing an owned PR merge or close, the review watch checks whether the owning implementer conversation can close. Every owned PR must be terminal (merged or closed without merging), and at least one terminal outcome must not have been acknowledged. If the conversation is busy or has pending input, a consultation, a wake, or repair work, the watch retries on later sweeps. Reopening acknowledges existing terminal outcomes; they won't close the conversation again on their own.

Ownership comes from an existing Firestorm PR registration or branch assignment. A conversation's checked-out branch is workspace metadata; checking out an unassigned PR does not grant ownership.

The transcript and worktree remain available, and `/events` records `conversation_auto_closed` with the merged and, when applicable, closed PR numbers. Workspace collection skips auto-closed conversations until explicitly archived: a terminal PR does not prove that later edits or local commits were published. Apex read-only sessions and bounded helpers are not closed by this PR policy.

An Apex can delegate a finite assignment with `start_conversation {mode, task, bounded: true}` (or MCP's `conversation_start` with `bounded=True`). Ad hoc chats remain the default. The helper explicitly calls `finish {summary}` when the assignment is complete. The dispatcher lets the turn settle and parks the runner through the normal hibernation protocol. It retires the conversation only after the exit is journaled and the pending-work checks pass: input and replies, consultations, wakes, actor mail, repairs, owned PRs, and open child jobs can keep it open. Later input or a new turn supersedes the old request; the helper must finish again. The durable `helper_finished` receipt includes the summary, the parent is notified if still running, and auto-close preserves the transcript and local workspace until explicit archive. Closing never changes a PR or remote branch.

For existing hibernated children without finish receipts, see the [separate backlog review plan](hibernated-helper-cleanup.md).

An Apex can use `close_conversation` to close a conversation it started. The action normally requires an idle runner and no pending input, including consultation replies that have not reached the runner. `force` skips those checks but does not allow closing the caller itself or someone else's conversation.

## PR watch briefings in Pi

Use `firestorm_watch_briefing` instead of subscribing to raw review or CI events
when you want a decision-ready notification. Each briefing comes entirely from
[recorded event payloads](pr-events.md); the watcher does not fetch the PR,
run CI queries, or infer a merge from an approval, a closed PR, or a new branch
tip.

**Default: wake for confirmed merges and explicit blockers on an integration branch**:

```json
{"name":"source-review-progress","project":"arrdem/source","repo":"arrdem/source","base_ref":"arrdem/firestorm-review","forge":"https://git.tirefireind.us"}
```

The default `pr_progress` mode requires exact `project`, `repo`, and `base_ref`;
add `pr` to further restrict it to one PR. A merge alert requires a `pr_merged`
record with the actual merge commit SHA. A blocker alert requires an explicit
operator intervention record, not a review result for that revision. The watch
stays armed unless you set `once: true` to stop after its first alert.

To also wake for **Change pushed**, add `"pr":1139,"include_pushes":true`
to that call. Only use this on a PR whose new revisions you need to follow. It
reports the full new head SHA when a later trusted Forgejo snapshot shows that
the same PR branch changed. The first observation establishes a baseline. An
ordinary push qualifies; a stale review, rebase attempt or no-op does not.

**Wake once for a verified merge**, for example when waiting for #1139 before a
separate deploy decision:

```json
{"name":"release-1139","mode":"outcome_only","project":"arrdem/source","repo":"arrdem/source","base_ref":"arrdem/firestorm-review","pr":1139}
```

All four filters are required and exact. Add `forge` (the forge URL) if you need
to distinguish identical repository names on different forges. A briefing
contains the actual merge commit SHA (which may differ from the PR head on a
squash), the target branch, and a PR link. It closes the watch after the first
matching verified merge. Merely seeing a closed PR, or a merge without its
verified SHA, does not satisfy the watch. This reports the outcome; it doesn't
deploy anything.

**Wake only when intervention is required**:

```json
{"name":"source-blockers","mode":"action_required","project":"arrdem/source","repo":"arrdem/source","base_ref":"arrdem/firestorm-review"}
```

This wakes for an open review/repair circuit breaker, a missing or ineligible
owner when automation needs one, or a stack that needs a coordinated restack.
The briefing gives the reason and the affected PR revision. Approvals, CI waits,
obsolete reviews, successful owner handoffs and automatic rebases aren't alerts.
The watch stays armed until stopped.

**Opt in to quiet routine updates**:

```json
{"name":"source-routine","mode":"routine_digest","project":"arrdem/source","interval_seconds":300}
```

At most one passive message per poll summarizes recorded routine review and
rebase outcomes. It shows the last persisted result for each PR, including its
revision and any posted review verdict. Results are ordered by writes, not by
sweep timestamps. A noisy PR still occupies one line; at most 12 PRs are shown,
with an omission notice if needed. The digest does not start a turn or
interrupt an active one, and empty intervals
produce nothing. It is a summary, not a complete audit log. Digest intervals
are clamped to 60–3600 seconds (default 300); wake watches poll every 5–60
seconds (default 15).

Briefings are session-local. Arming starts from a server cursor without
replaying existing confirmed history. Use `firestorm_unwatch_events` with
`{"names":["source-blockers"]}` to stop a watch; ending the Pi session stops all
its watches. `firestorm_watch_events` and `/api/events` remain available with
unchanged raw subscription semantics, including `kinds`, `sources`, `prs`,
`job_id`, `project`, and `once` (for example
`{"name":"review-debug","sources":["review_result"],"project":"arrdem/source"}`).
Raw matches can still wake Pi and are best reserved for diagnostics.

Clients other than Pi can use `GET /api/watch-briefings` with the same mode and
scope filters. Omit `cursor` to arm, then pass the returned opaque `cursor` and
keep the same filters on each poll. Honor `interval_seconds`, read the formatted
`briefing.content` and structured `briefing.items` when non-null, and stop if
`done` is true. `briefing.wake` distinguishes a turn-triggering alert from a
passive digest.

### Migrate the director's `source-review-progress` subscription

The installed `~/.pi/agent/extensions/firestorm-watch.ts` and Firestorm r207
are not sufficient. The named watch is in the running Pi process, not stored
on the server. After landing, perform these steps on the director host:

1. Stage and activate a release containing this change on **both web and
   dispatch**, including both SQLite migrations, using the
   [release cutover runbook](online-restart.md). The web serves the briefing;
   the dispatcher's trusted PR snapshots supply head changes. Preflight using
   the same Firestorm URL the Pi session uses (below uses the default):

   ```sh
   curl -fsSG http://127.0.0.1:8766/api/watch-briefings \
     --data-urlencode mode=pr_progress \
     --data-urlencode project=arrdem/source --data-urlencode repo=arrdem/source \
     --data-urlencode base_ref=arrdem/firestorm-review --data-urlencode forge=https://git.tirefireind.us
   ```

   Expect a nonempty `cursor`, `briefing: null`, `done: false`, and a positive
   `interval_seconds`. Poll again with the same filters plus the returned
   `cursor`; existing events must not replay. A 404 or an unknown-mode response
   means the server isn't ready. Check the release identity for both services;
   the HTTP probe alone doesn't establish what dispatcher is running.
2. In the director's existing Pi session, call `firestorm_unwatch_events` with
   `{"names":["source-review-progress"]}` to retire the raw watcher. Back up
   and replace its loose extension file with `projects/firestorm/pi/extensions/firestorm-watch.ts`
   from the verified release source. If installing the Pi package instead,
   remove the loose copy from extension discovery (don't load both copies).
   At idle, run `/reload` or restart/resume Pi; either clears in-memory watches.
3. In that same session, arm `firestorm_watch_briefing` with the default JSON
   above. It should reply `Armed pr_progress briefing` without delivering old
   history. Do not re-arm the raw `firestorm_watch_events` subscription under
   this name. If the former watch covered other target branches, explicitly
   arm a separate briefing for each branch still needed. Add `pr` only if the
   director wants to narrow to one PR. Arm a separate `routine_digest` for
   passive review and rebase progress, if desired.
4. Verify with the next ordinary review and confirmed landing in that scope:
   the review (including stale or posted approval) can still appear in
   `/api/events`, but only the confirmed landing should wake Pi, with the
   exact merge SHA. An explicit blocker should also wake once per recorded
   blocker; do not manufacture a blocker in production to test this. Arming
   uses a fresh cursor: check the audit feed for anything that happened during
   the cutover gap.

## Triggering

```sh
curl -X POST http://<console>/api/watches/<id>/trigger -d '{"source":"cli","reason":"marge merged #1201"}'
```

A successful trigger wakes the dispatcher immediately. Requests that arrive before the sweep are handled together. Existing hooks pointed at a single watch still work; use the repository-level endpoint below for new Forgejo hooks.

Set `FIRESTORM_WATCH_SECRET` in the web console's environment to require either `Authorization: Bearer <secret>` or a webhook HMAC (`X-Forgejo-Signature` / `X-Gitea-Signature`). The console's "Sweep now" button sends neither, so it stops working once a secret is set.

To have the watch try again on pull requests it has given up on (`no_verdict`, exhausted failures, a stale or held verdict), name them:

```sh
curl -X POST http://<console>/api/watches/<id>/trigger -d '{"source":"cli","retry":[1211,1215]}'
```

The given-up attempts stay on record as `retired` and stop counting against the head. A posted verdict is never retried, and a webhook delivery cannot carry `retry`.

### Native Forgejo hooks

For `arrdem/source`, `.firestorm/Stormfile` binds `POST /api/webhooks/arrdem/source/forgejo` to the packaged Forgejo Starlark flow. Set `FIRESTORM_WEBHOOK_SECRET_ARRDEM_SOURCE` in the web console's environment (for the review instance, `~/.config/firestorm/firestorm-review.env`). Deploy the console and reload the proxy; this exact POST uses HMAC rather than browser SSO. In Forgejo, configure a **Forgejo** JSON repository hook at `https://firestorm.tirefireind.us/api/webhooks/arrdem/source/forgejo` with the same secret. Select pull requests, PR reviews and comments, commit statuses, Actions job/run events where offered, and pushes.

The Starlark flow matches the signed repository (under `run` for native Forgejo Actions deliveries) to the bound project and requests a review sweep. A PR number scopes the request without retiring a review case. The review watch verifies CI, review and terminal status against Forgejo before waking an owner; repeated deliveries do not repeat a wake. The scheduled sweep remains a fallback for missed deliveries.

### Project webhook sources

To receive a delivery as an event, declare a webhook trigger on a completion-only Starlark target with a concrete `repo`:

```starlark
hook = source.webhook(
    name = "notice",
    path = "/api/webhooks/acme/widget/notice",
    secret_ref = storm.env_secret("WIDGET_WEBHOOK_SECRET"),
    verify = "hmac_sha256",
)
# In the flowset that contains the target:
# triggers = [storm.trigger(target = receive_notice, source = hook)],
```

The path must name the target's repository and the source. Only the registered project's trusted, reconciled Stormfile can bind this endpoint. If the project's origin changes, the new origin's trusted ref must be fetched and reconciled before the endpoint accepts deliveries again. `stormfile_path = ""` binds no webhooks. Provision the declared secret in the `firestorm-web` environment (or use `storm.onepassword(...)`); `FIRESTORM_WATCH_SECRET` does not apply. The POST supports one declared verifier:

- `hmac_sha256`: send `X-Hub-Signature-256: sha256=<hex>` or the raw hex in `X-Forgejo-Signature` / `X-Gitea-Signature`. Sign the exact request bytes. Native Forgejo deliveries can send all three headers together; every supplied alias must verify.
- `bearer`: send `Authorization: Bearer <secret>`.

Webhook-only secrets are resolved by the console on receipt, not at reconciliation. An unset secret does not block installation; the endpoint returns `503` until provisioned.

`202` returns an `event_id` only after the raw body (at most 1 MiB) is committed. Dispatch evaluates the receipt using the bundle pinned at acceptance. In Starlark, `ctx.event` includes `kind = "webhook"`, `project`, `forge`, `source`, `key` (the event ID as a string), `observed_at`, `manifest_id`, `payload`, and `headers` (bounded event-type headers only, not credentials). `payload_encoding` is `json` for decoded JSON or `base64` for other bodies.

An ingress flow calls `ctx.actions.done` once and cannot start actors or publish. It can request `ctx.actions.trigger_watch(watch, retry=[])` for a watch in its project, or `ctx.actions.wake_pr_owner(watch, event_kind, pr=None)` through a review watch in its project. The latter asks the watch to verify the PR outcome, not to deliver a message from webhook data. Scoped requests are committed together with the completion; owner notices are deduplicated after live verification. A new authenticated POST, including a caller retry, is a new receipt.

### From another agent

The console serves the same things as MCP tools at `/mcp` (streamable HTTP, stateless), so an agent working on a pull request can find out where it stands without a person relaying it:

| Tool | Answers |
| --- | --- |
| `overview` | What jobs exist, and for each watch: last sweep, pull requests or flake spans per turn, reviews or repairs running. |
| `watch` | Whose turn every in-scope pull request is and why, and recent reviews; for a mending watch, the same for flake spans and repairs. |
| `pull_request` | Why one pull request has or has not been reviewed: its turn, and every review run on it. |
| `flake_span` | Where one flake span stands: its turn, every repair attempted on it with the pull request each became, and every follow-up on that pull request. |
| `sessions`, `session`, `transcript` | Which agents are running; what one produced and spent; what it was told, said and did. |
| `trigger_sweep` | Asks a watch to sweep now, optionally retrying given-up pull requests or flake spans. The only tool that writes. |

```sh
claude mcp add --transport http firestorm http://127.0.0.1:8766/mcp          # on the LAN
claude mcp add --transport http firestorm https://firestorm.tirefireind.us/mcp \
  --header "Authorization: Bearer $ARSTOTZKA_TOKEN"                            # anywhere else
```

The endpoint adds no authorization of its own. Through the public host every call has passed arstotzka, and a trigger records the caller as `mcp:<user>`; on the LAN it is as open as the rest of the console and records `mcp:lan`. Nothing in it messages an agent, changes a verdict or touches a branch. Firestorm's own agents are started with MCP off and cannot call it.

A sweep also starts by itself when a review finishes and the last sweep left reviewable pull requests waiting for a slot.

## Mending flake spans

Midden holds a `ci/flake` span for every test known to fail on trunk: opened by a hunter, or absorbed by the suite's judge when the test first failed there. CI forgives that failure on every branch until the span closes, which is what keeps a yellow trunk from turning every branch red and also what lets the failure sit there. A `midden_flake_spans` source is the other half: each sweep reads midden's worklist of spans still in effect at the trusted branch's head and starts a `mender` on each that is its turn.

| What midden and the forge show | Turn | The watch |
| --- | --- | --- |
| Outside `scope`: off a non-empty `only_spans` list, a label no `labels` glob matches, or one an `exclude_labels` glob does | out of scope | ignores it |
| Midden cannot tell whether the span is in effect (the walk reached history it has not read) | out of scope | ignores it: nothing is repaired on an unknown, as nothing is forgiven on one |
| An open pull request by `login`, against the trusted branch, on the span's branch | see [Following a repair up](#following-a-repair-up) | follows it until it is ready to merge |
| A repair pull request merged less than `repair.burnin_days` ago | burnin | waits for burn-in on trunk to close the span |
| A repair pull request merged longer ago than that, and the span is still open | director | stops: the repair did not hold, or burn-in is not running |
| A repair activation running for this span | mender | waits; one repair per span at a time |
| The span opened less than `scope.min_age_hours` ago | settling | waits: burn-in may close it by itself |
| `repair.max_pull_requests` repair pull requests closed unmerged | director | stops |
| The last mender found nothing to repair | director | stops until an operator retries the span |
| The last repair failed | mender | retries after `retry.after_seconds`, doubling per failure to `retry.cap_seconds`, and gives up at `retry.attempts` |
| Otherwise | mender | starts a repair if a slot is free, oldest span first |

A span's branch is `repair.branch_prefix`, the span's id and the test's name: `arrdem/flake-14-repository-wall-clock-gate`. That name is the claim. An open pull request on it is the span's repair whether this dispatcher started it, an earlier one did, or a person opened it under the same account, so losing the watch's tables costs nothing but the memory of merged repairs.

### A repair

The watch owns a bare clone and `slots` fixed checkouts, as a review watch does, but its own: under `<instance_root>/watch/<job>/`. For a span it fetches the trusted branch's head, puts a free slot there, and starts a `mender`.

The mender is a Pi agent told to follow the repository's own rules and its test repair skill, read with `git show <trusted commit>:<path>`. Its packet is what midden knows: the label, the span and why it was opened, the CI run that an absorbed span came from, the flake detector's last `ci/flake-signal` for the label, and what earlier attempts on the span came to. It is told to find the cause, repair it without retries, quarantine tags or longer waits, prove it the way the skill says, and open one pull request, ready for review, from the span's branch.

It runs in a bubblewrap namespace like a critic's, with two differences. Its clone is writable, because a commit and a branch are objects and refs in it. And it holds the author account's forge token: Git commits as `repair.author_name` and pushes to the forge over HTTPS as `login`, and `fj` is authenticated, all from its process environment. It holds no midden credential.

It finishes by calling `firestorm_submit_repair` with `pull_request` and the number, or `no_fix` and what it found. The watch then asks the forge. A pull request counts when it is open, by `login` and against the trusted branch; anything else fails the attempt. A mender that stops without an outcome is treated the same way: if a pull request stands on its branch the repair is recorded as opened, and otherwise as failed.

From there the pull request is an ordinary one: a review watch on the same repository reviews it, and the merge queue lands it once CI passes or is forgiven. Nothing here closes it. A repair pull request someone else closes unmerged puts the span back in the mender's turn, up to `repair.max_pull_requests`.

### Following a repair up

Until a repair pull request merges, each sweep reads it in full: every reviewer's latest verdict, CI at its head, and whether it merges cleanly into its base.

| The pull request | Turn | The watch |
| --- | --- | --- |
| A follow-up is running on it | mender | waits |
| It carries `follow_up.hold_label`, and has had activity within `follow_up.hold_hours` | author | waits: someone is changing it |
| Retryable transient CI failure at the head, with no rerun used there yet | settling | reruns Actions classically, once per head |
| CI is the only follow-up need and every failed target is outside the patch's package scope and has independent negative evidence | director | names the failed targets without starting a mender |
| A change request at its head from anyone but `login`; or a conflict with its base; or other CI failing at its head, once a reviewer has given a verdict there or the head has waited `follow_up.verdict_wait_hours` | mender | starts a follow-up |
| The follow-up at this head pushed nothing | director | stops until the head moves |
| Follow-ups at this head keep failing | mender | retries with the backoff, and gives up at `retry.attempts` |
| `follow_up.max_rounds` follow-ups at earlier heads | director | stops: it is not converging |
| Approved at its head, CI `success` or `warning` | director | is done: it is ready for the merge queue |
| Otherwise | review | waits for CI or a reviewer |

The unrelated-CI decision uses failed job logs at the observed head and packages from the pinned merge-base-to-head diff. Package distance alone never rules out transitive dependencies. Each outside-scope target also needs a matching fresh failure on the merge base: the same outcome, configuration, Bazel impact fingerprint and repository-source fingerprint. The head sample must come from the invocation that failed CI, not another run on the same head. Midden keeps the failure, impact hash and source fingerprint together from that invocation's upload; Firestorm does not use the mutable commit-wide impact projection. The source fingerprint comes from the Git blobs of declared inputs in Bazel's dependency graph, including data leaves that need not appear in BEP outputs. Old `toss` producers and older Midden deployments do not supply that evidence and keep the normal mender path. A measured input change rebuts the match. Exact-head `ci_unrelated` notes are shown as corroboration only: a critic finding no link is not evidence of unchanged inputs. Missing evidence, compiler errors, unclassified logs, shared build changes, and targets in the changed package scope still take the normal follow-up path. A supervisor reads samples only through its existing operator-authorized Midden resource; the decision never writes to Midden or turns CI green. Existing bundles keep their pinned decision until they take the updated chart.

A follow-up continues the Pi session of the repair that opened the pull request, so the mender comes back with everything it learned; when that session is gone it starts afresh with the pull request and the records. It runs in a slot put at the pull request's head, told what is outstanding: the reviews, the failing CI checks, the conflict. It answers each blocking finding by changing it or by saying with evidence why not, pushes to the same branch (with `--force-with-lease` after a rebase), replies once on the pull request, and reports `pull_request` or `no_fix`.

The applied `mend_turn` pin chooses what follows a CI rerun, whether to restack or start a mender, whether the follow-up needs a visible hold label, and when to settle it. Older pins without these entries use a frozen compatibility chart. `firestorm-bundle replay` compares those choices against recorded pull and head observations without rerunning CI, claiming holds, or starting actors.

Every follow-up takes an internal pull lease. When policy also selects a visible hold, the watch adds `follow_up.hold_label` (`wip`) so a review watch can wait, and releases the hold when the follow-up ends. Firestorm requires a new, open forge head to settle as `updated`; a report alone is not evidence of a push. By default an unchanged head with `no_fix` settles as `no_change`, and an unchanged head with a claimed push fails.

A follow-up runs ahead of new repairs: finishing a repair that is already in review is worth more than starting another. Queueing an approved repair for merge stays with the director.

### It never writes to midden

The watch reads the worklist and the detector's signals and nothing else, and its client has no call that opens, closes or edits a span. A span closes when trunk's burn-in sees the test hold up under the repaired inputs. That is the only evidence a repair worked, and a watch or a mender that closed a span would be attributing failures by hand.

### Options of a `midden_flake_spans` source

`forge`, `repo`, `clone`, `login`, `credential`, `every_seconds`, `slots` (default `1`), `trusted_ref`, `skill` (default `.claude/skills/test-repair/SKILL.md`), `readable`, `enabled` and the `retry` group mean what they do for a review source, with `login` and `credential` naming the account repairs are committed, pushed and opened as. `agent_credential` cannot be turned off: the mender opens its own pull request.

| Option | Default | Meaning |
| --- | --- | --- |
| `midden` | required | The midden's URL. |
| `midden_credential` | required | Where its token is: `env:NAME` or an `op://` reference. Only the dispatcher reads it. |
| `midden_forge` | `tirefire` | Midden's name for the forge the repository is on. |
| `role` | required | `mender`. |
| `scope.labels`, `scope.exclude_labels` | none | Globs over the Bazel label. With `labels`, only matching spans are mended. |
| `scope.only_spans` | none | Span ids to confine the source to. For trying a prompt or a model on one span. |
| `scope.min_age_hours` | `0` | Leave a span alone until it is this old. |
| `repair.branch_prefix` | `arrdem/flake-` | Start of every repair branch; ends in `/` or `-`. |
| `repair.author_name`, `repair.author_email` | `login`, `login@claude.ai` | The commit author. |
| `repair.max_pull_requests` | `2` | Repair pull requests closed unmerged before the span is the director's. |
| `repair.burnin_days` | `3` | How long a merged repair may wait for the span to close. |
| `repair.max_open` | `6` | Repair pull requests open at once before new repairs wait. |
| `retry.attempts` | `3` | Failed repairs, or failed follow-ups at one head, before the span is the director's. |
| `follow_up.max_rounds` | `3` | Follow-ups on one pull request, each at a different head, before it is the director's. |
| `follow_up.hold_label` | `wip` | The label held on a pull request while a follow-up works on it. |
| `follow_up.hold_hours` | `12` | How long someone else's hold label holds without activity. |
| `follow_up.verdict_wait_hours` | `4` | How long a head with failing CI waits for a review before it is followed up anyway. |

The packaged workflow is `charts/mend.star`, which makes the job `cl-mend`. Its dispatcher needs `FIRESTORM_MIDDEN_TOKEN` and `FIRESTORM_AUTHOR_TOKEN` in its environment.

## Burning down a ledger

A sinbin ledger is a remove-only list of the violations a repository still tolerates. A `sinbin_ledger` source reads it at the trusted branch's head, from its own clone, and treats each entry as one item: a mender repairs it in one pull request, the follow-up loop above carries that pull request to merge, and the item is done when the entry is gone from the ledger at trunk. Nothing here edits a ledger; the repair's own pull request lowers it, as the repository's CI requires.

Everything else is a `midden_flake_spans` source's: the turns, the branch claim, the work-in-progress limit, follow-ups. An entry has no number of its own, so Firestorm gives it one from a hash of its key; that number names its branch and its rows, and `only_spans` confines a source to a few.

The packaged `charts/isolated.star` (job `cl-isolated`) works through contact-light's `tools/ci/isolated/isolated-tests.sinbin`, the tests still allowed an isolated CI worker. Its mender is told to find why each test needed a worker to itself, repair that, prove it under contention on shared workers, and lower the ledger. That is a different job from repairing a flake, so the workflow names its own starting prompt:

```python
persona_template("mender", "prompts/isolated.md.j2")
```

A `persona_template(role, template)` declaration picks the packaged prompt a role's persona starts from when the job is made; after that, the persona's own revisions are what run.

Options are a `midden_flake_spans` source's, without `midden`, `midden_credential`, `midden_forge` and `scope.min_age_hours`, and with:

| Option | Default | Meaning |
| --- | --- | --- |
| `ledger` | required | The ledger's path in the repository, read at `trusted_ref`. |
| `repair.branch_prefix` | `arrdem/ledger-` | Start of every repair branch. |

## Reading chit's frontier

chit keeps a repository's tickets in a shared tree, and beside it its operational record, the sqlite database its frontier is served from. A `chit_frontier` source asks chit itself, through the installed `chit` with `--root` on that shared tree, which tickets are ready (`chit ready --json`), which an operator holds (`--held`) and which a charter that is not yet locked withholds (`--blocked`). What the frontier is and its order are chit's: the furthest-along ticket first, then what each would set free. So is keeping the tree and the record current: Firestorm keeps no clone or copy of either. It keeps the reading, ranked in chit's order, with the tree's head commit and when each ticket last changed turn or status.

It is read only: nothing here claims, edits or publishes a ticket. A read chit fails, or answers with something other than a list of tickets, is the sweep's error; the last good reading stands.

The source starts no agent, so its workflow names no role, binds no persona and declares no input manifest, workspace or tool timeouts. The packaged `charts/deliver.star` (job `cl-deliver`) reads contact-light's tickets. The watch page lists the frontier; MCP's `overview` counts it by turn and `watch` returns it in full.

| Option | Default | Meaning |
| --- | --- | --- |
| `repo` | required | The repository the tickets are for; it names the job's tracker. |
| `root` | required | The shared chit tree's path (`~` allowed). |
| `every_seconds` | 300 | How often to read it. |
| `scope.milestones` | `[]` | Milestones to read, each asked of chit with `-m`. None: chit's own focus, its active milestones. |
| `enabled` | `True` | Whether it is read at all. |

A `role`, `slots`, a credential or any option a dispatching source takes is refused.

## Supervisors

A supervisor is a head agent working toward one goal: the director's, or one a supervisor above it wrote. It orchestrates and never implements. It has no shell and no editor; it reads a checkout of trunk and its readable paths, sees what Firestorm sees, and asks Firestorm for things. Firestorm carries every ask out with credentials the head never holds and tells it what came of it. There is no automatic dispatch: what runs, runs because a head asked.

Start one from the jobs page ("Start a supervisor": a name, a title, the goal, readable paths), or `POST /api/supervisors {"name", "title", "goal", "readable"}`. It becomes job `sv-<name>` with its own goal, readable paths, and branch namespace (`arrdem/sv-<name>-`). Its watch page links the head's session; talk to it there.

The head has two tools. `firestorm_look` reads what the MCP endpoint serves (`overview`, `watch`, `pull_request`, `flake_span`, `sessions`, `session`, `transcript`). `firestorm_supervise` asks for one thing:

| Action | What Firestorm does |
| --- | --- |
| `spawn_task {title, brief, base}` | Queues a task. An implementer (a mender with `prompts/implementer.md.j2`) cuts `arrdem/sv-<name>-<task>-<slug>` from `base`, does what the brief says, and opens one pull request into `base`. A change request, a conflict or red CI at its head brings the same session back, as for a flake repair. |
| `spawn_supervisor {name, title, goal, readable?}` | Starts `sv-<name>` under this one; it reads what this one reads by default. This one hears when it finishes. |
| `stop_supervisor {name, reason}` | Stops a supervisor this head started. Its token is free at once, and its head ends on its next sweep and is not restarted. |
| `stop_task {task, reason}` | Stops a running implementer and closes its task. A head cannot message a running implementer: the goal, the brief (at most 400 characters) and the forge are what it works from. |
| `create_branch {branch, start?}` | Makes a branch under `arrdem/` at the forge's current head of `start` (trunk by default). It becomes one of the head's own branches. |
| `adopt_branch {branch}` | Makes an existing branch under `arrdem/` one of the head's own, to resume work begun before it: pull requests into it then merge here. |
| `spawn_task {title, brief, base, pr}` | With `pr`, the task takes over that open pull request into `base`, opened by `login`, instead of opening its own: its implementer works the pull request's branch once on the brief (need `brief`), and after that it is followed up like any task's. Its merge closes the task. |
| `open_pull {head, base, title, body}` / `edit_pull {pr, title?, body?}` | Opens a pull request from one of its branches, into any base; edits one `login` opened. |
| `finish {summary}` | Stops the head. The supervisor above it hears the summary. A finished head is not restarted. |

Firestorm checks each request before queueing it. Assignment requests reserve a token while queued or being applied. If the requested bucket is full, the head receives an immediate refusal and can still message or stop an existing task. The dispatcher checks capacity again when it processes a reservation and reports any refusal to the head.

Each sweep also follows every pull request the supervisor has a stake in: one into or from its branches, or on a task branch. The head hears each change: a push, a verdict at the head, CI, a conflict, a merge. A pull request into one of the head's own branches is **merged by the loop**, at exactly the head that was judged, when a reviewer other than its author has approved that head, nobody's latest verdict there asks for changes, it merges cleanly, and CI is `success` or `warning` (every failure forgiven). Never one into the trusted branch: a pull request into trunk is the director's to merge, whoever approved it. `cl-review` reviews every open pull request, whatever its base, so a task's pull request is reviewed with nothing more.

The head is one long session. It is never nudged when it settles: settled is waiting. When something has happened and it is settled, the loop batches the changes into a Firestorm update. The console shows updates as expandable notices and Pi records them as automated context. If its runner is lost, the next sweep starts another that continues the same session.

Options are a `sinbin_ledger` source's without `ledger` and `scope`, and with `goal` (required, at most 32768 characters), `title` and `parent` (the job of the supervisor it answers to). `slots` is how many of its implementers run at once; the instance policy bounds every supervisor together, and the head holds one instance slot while it lives.

Set `allocation = {"tokens": 4, "implementer": 3, "finisher": 2, "supervisor": 1}` in the job's workflow to limit its open assignments. The three buckets share the token total. A new task takes an implementer token, an assignment to an existing pull request takes a finisher token, and a child supervisor takes a supervisor token. When the pool has at least two tokens and the finisher bucket is enabled, one token is reserved for a finisher until that bucket is in use.

A task holds its token while queued, running, waiting for review or CI, or waiting for a follow-up. Follow-ups reuse the task's token and the default scheduler puts them ahead of new work. A merge or `stop_task` releases the token. Child supervisors release theirs on `finish`. Close report-only tasks once their reports are in.

Edit and save the job's workflow to change the caps while the head is running. The dispatcher applies the current limits to new assignments and sends the head its allocation when it settles. Raising the limit makes room immediately. Lowering it lets open assignments finish while holding new ones that would exceed the caps. `tokens = 0` pauses new assignments. If omitted, the total defaults to `slots`, the implementer and finisher ceilings default to the total, and the child supervisor ceiling defaults to one or the total, whichever is lower.

On a host that provides `OP_SERVICE_ACCOUNT_TOKEN` through `~/.zshenv`, set
`FIRESTORM_INHERIT_OP_SESSION=1` in the dispatcher environment. Firestorm starts implementer
runners through zsh and passes that variable into their sandboxes. Contact Light implementers
use it to resolve `op://vault/item/field` as `EMB_TOKEN`
when running the repository's `cohesion homes` command in their own checkout.

## Rebase workflow

The prime and standalone mender share a pinned `follow` function in `defs/supervision.star`.
It governs pull follow-up,
restack intake, the choice between Git, a resolver, and an ordinary mend, and landing
on the working branch. Intake refusal does not create a pending restack. The host
still checks ownership, the live head and base, holds, and publication leases; orphan
restacks must also preserve the whole patch. A moved head or base invalidates any
unstarted offer for the old pair, not the approval or CI requirements for the new pair.
An applied bundle without `follow` uses the packaged `supervisor_follow_v1` contract
with its existing attachment grant and legacy merge, hold, and conflict hooks. A host
restart does not change the applied pin. A stacked pull is retargeted only after a
confirmed parent merge. After the host confirms its own merge, it reconciles the
assignment regardless of the pin or notice history. The stock pin also asks the
host to reconcile an external close or merge independently of notices.

`firestorm-bundle replay <Stormfile-or-bundle-dir> --instance <dir> --since 24h`
compares the candidate against recorded follow observations, including the exact
policy layers, requested effects, and refusals. It does not access the forge, run
Git, take a lease, or install the candidate. A changed request is not a claim that
the host would authorize it or that later observations would be the same.

Add `rebase = rebase_workflow(sinbin_ledgers = ["tools/godot/stepping/stepping.sinbin"])`
to a mending, ledger, or supervisor source to attach the Git, Terra, and publication stages.
The source offers conflicts through its usual follow-up queue. A supervisor can call
`rebase_pull {pr}` for a PR assigned to one of its open tasks, including a mergeable PR
whose base advanced. Set `automatic = False` inside the fragment to use only explicit calls.
Both paths use the existing assignment and share a durable record keyed by PR, head, and base.

Firestorm tries an isolated Git rebase and resolves conflicts in allowlisted remove-only
sinbin ledgers by taking the lower count for each entry. Changed comments, additions,
increases, and other conflicts require a fresh, bounded Terra handoff. Terra prepares a
local candidate. Firestorm checks the candidate's base, commit count, changed paths,
and whitespace, rechecks the live PR, and publishes with an exact-head lease. The
updated PR goes through the usual review and CI. A failed or declined rebase leaves the
standard follow-up eligible under its existing policy.

## Admission: one queue for every source

A source's sweep does not start what it finds. It offers each item as a request, classed by how near it is to trunk, and one scheduler in the dispatcher admits requests from every job:

| Class | What it is |
| --- | --- |
| `unblock` | answer a reviewer: a follow-up on a pull request with a change request at its head |
| `review` | review a pull request that is the reviewer's turn |
| `follow_up` | repair a conflict or red CI on an open pull request |
| `new` | start new work: a repair, a burndown |

Every tick the scheduler considers worker requests in the instance policy's class order, then by priority and age. Jobs enforce their own checkout slots and assignment allocations. Idle or paused sessions do not count toward active compute, but they retain their checkout leases and assignment reservations until released. Detached chats and storm heads have dedicated checkouts and bypass worker backpressure; detached chats are considered first. A job's requests are replaced by its next sweep, and a request re-checks what it needs when it starts.

The **instance policy** is one Starlark file, versioned and edited at `/instance` like a job's graph; its first revision is the packaged `charts/instance.star`:

```python
capacity(compute = 8)                 # active worker budget; capacity() disables the ceiling
cost("critic", compute = 1)            # what one active worker holds; unnamed roles cost 1
cost("mender", compute = 2)
priority(["unblock", "review", "follow_up", "new"])

def admit(request, usage):             # optional: None admits, a string is why it waits
    return None
```

The compute ceiling and `admit()` apply to storm minions and standing watch workers, not chats or heads. Legacy `capacity(slots = ..., compute = ...)` revisions still load. The `slots` value remains available to existing hooks, but the scheduler no longer enforces it as an instance cap.

`request` has `job`, `key`, `class`, `role`, `compute`, `priority` and `waited_seconds`; `usage` has `slots` (legacy setting), `compute` (budget), `slots_used` (active workers), `compute_used` and `running` (active workers per class). A revision that does not load is refused when it is saved; the dispatcher keeps the last usable revision and reports the fault. `/instance`, `/api/instance`, and MCP `overview` show the admission queue, active and idle session counts, and per-job checkout and allocation usage separately.

A source may also cap its own work in progress. A `midden_flake_spans` source starts no new repair while `repair.max_open` of its pull requests are open; following them up is not limited.

### Advisory slot tuning

The dispatcher can call the optional `tune(sample)` hook in `instance.star` every 60 seconds, after admission. It costs no model calls and cannot launch work or change an override, the instance compute ceiling, or admission order. Existing instance policy revisions without the hook remain unchanged; an operator can opt in by saving a revision with the packaged hook.

The advisor only samples enabled jobs bound to a successfully reconciled trusted Stormfile. A job needs an integer `storm.param` with explicit `min` and `max` bound solely to its worker `slots`; literals, shared bindings that change other fields or targets, legacy manifests without declaration metadata, and temporary or clamped overrides aren't candidates. An empty `stormfile_path` supplies no candidates. A legacy manifest gains the bounds metadata the next time its Stormfile is compiled.

The packaged hook recommends a one-slot increase after two consecutive samples with at least 80% of worker slots active and queued work held by local slots alone. Both samples must have no recent provider retries, known pricing, and at most 40 credits spent. It recommends one fewer slot after two pressured samples (80 or more credits, at least two retries, or at least 10 seconds of provider backoff) only when neither `unblock` nor `review` work is waiting. Credit spend and provider pressure are per job over five minutes; active ratios and queued priority classes are from the current admission cycle. Unknown worker state suppresses either recommendation.

Recommendations are held to the Stormfile bounds, recorded with the policy revision, both input samples and a reason in `tuner_proposal`, and subject to a ten-minute cooldown per job parameter. Identical advice isn't repeated for an unchanged setting. If an operator's later override matches a recommendation and the signals favor reversing it within 30 minutes of the proposal, the advisor can record a linked rollback recommendation for the previous effective value. It does not apply or reset that value. The latest sample is durable so a dispatcher restart does not discard cooldown or count stale cycles as consecutive.

## Configuration

The storm's workflow page shows its graph and links to the applied bundle. The bundle declares the minions, actor prompts and models, resource contracts, and worker capacity. A review minion uses its `slots`. A task minion uses `slots` and `max_open`. A prime also has its assignment token allocation.

Use `GET /api/bundles` to retrieve the current manifest ID. Use `POST /api/bundles/capacity` to revise capacity for one registered target. Send `flowset`, `target`, `expected_manifest_id`, `slots`, and a revision `note`. A task minion or a prime can also take `max_open`, where zero allows any number of open pull requests. A prime can take an `allocation` with `tokens`, `implementer`, `finisher`, and `prime` limits. A prime's change applies to its own invocation.

### Runner secrets

A source can select provisioned credentials by role and environment variable. For example, the Contact Light supervisor workflow grants its `mender` role the service-account credential it uses with `op read`:

```python
runner_secrets = {
    "mender": {"OP_SERVICE_ACCOUNT_TOKEN": "op-service-account"},
},
```

Provision the named secret on the dispatcher user unit with
`LoadCredentialEncrypted=runner-op-service-account:/path/to/encrypted-credential`
in its `[Service]` section. Use `systemd-creds --user --name=runner-op-service-account encrypt`
to provision or replace it, then restart the dispatcher to load the new credential.
Use the `runner-` prefix for credentials intended for workflow runners. Firestorm reads
the selected entries from the dispatcher's systemd credential directory and supplies
them to the new runner's sandbox. Workflow revisions store names only. An unavailable
credential prevents the requesting role's launch and reports the missing name.

### Changing it

Apply a Stormfile with `firestorm-bundle apply`. Use `POST /api/bundles/actor` to revise an applied actor's prompt, model, or limits. The dispatcher picks up an applied revision on its next tick. Running activations retain their original actor settings and prompt.

### Making the job

A job is made from a packaged workflow once, on request: the jobs page offers each packaged workflow that declares a source and is not yet a job, or

```sh
curl -X POST http://<console>/api/jobs -d '{"chart":"review"}'   # or "mend"
```

The job takes its name from the workflow. Applying a bundle with a target of that name supplies its actor settings and capacity.

The dispatcher makes no job and is told about none. Each tick it drives every job in web state whose tracker is a forge, so a job made in the console starts being swept without a restart, and an instance reviews nothing it was not asked to. Its JSON for an instance that only reviews is two keys, and a `watches` key in it is refused:

```json
{"instance_root": "~/.cache/firestorm-review", "web_state": "~/.cache/firestorm-review/state.sqlite3"}
```

Reviewing or mending a second repository today means packaging another chart, since the job takes the workflow's name.

### Options of a `forgejo_pull_requests` source

| Option | Default | Meaning |
| --- | --- | --- |
| `forge`, `repo` | required | The Forgejo instance and `owner/name`. |
| `clone` | required | Where the watch's own clone fetches from. The dispatcher's environment must be able to authenticate to it. |
| `login` | required | The account reviews post as. A revision whose credential authenticates as anyone else does not run: a review under another login is one neither the watch nor a merge queue will ever see. |
| `credential` | required | Where that account's token is, never the token: `env:NAME` for a variable in the dispatcher's environment, or an `op://` reference the dispatcher reads with `op read`. The workflow is stored in web state and shown in the console, so it only ever names the secret. |
| `role` | required | The persona started for each item. `critic` is the one a source may feed. |
| `every_seconds` | `300` | Sweep cadence; at least 30. |
| `slots` | `2` | Concurrent reviews, and review worktrees. |
| `trusted_ref` | `trunk` | Branch whose tip supplies the review rules. |
| `skill` | `.claude/skills/pr-review/SKILL.md` | The review skill's path in the repository. |
| `scope.active_within_hours` | none | Only pull requests the forge has seen activity on within this many hours: a push, a comment, a review or a label change. The usual scope for a repository with a backlog, since a pull request someone returns to comes back into scope by itself. The watch's own review counts as activity, which only delays the pull request leaving scope. |
| `scope.max_age_hours`, `scope.min_pr`, `scope.exclude_labels` | none, `0`, none | Other limits on scope, all applied together. |
| `scope.only_pulls` | none | Pull request numbers to confine the watch to. For trying a model or a prompt on one pull request before the rest. |
| `hold.labels` | none | Labels that hold reviewers off while fresh. |
| `hold.expires_hours` | `12` | How long a hold survives without activity on the pull request; `None` for never. |
| `ready.quiet_seconds` | `300` | How long a head must sit still before it is reviewed. CI is not waited for. |
| `verdict.max_change_requests` | `3` | Rounds before the loop is handed to the director. |
| `verdict.sign` | `True` | End each posted review with the job, activation, model and workflow revision. |
| `verdict.dry_run` | `False` | Record verdicts and post nothing. Saving a revision with it off posts every held verdict whose pull request has not moved since, at the next sweep. |
| `retry.attempts`, `retry.nudges`, `retry.after_seconds`, `retry.cap_seconds` | `4`, `2`, `1800`, `21600` | Failure handling. |
| `readable` | none | Paths, absolute or starting `~`, mounted read-only for the critic. |
| `agent_credential` | `True` | Give each critic the reviewer's forge token to read with. |
| `enabled` | `True` | A disabled source is neither swept nor collected. |

## Running one

A watch needs three processes: the web console, the runner tmux server and the dispatcher. `systemd/` has templates for each.

Start the tmux server from its own unit, before the dispatcher, as `firestorm-tmux@.service` does. libtmux will otherwise start one from inside the dispatcher on first launch, and that server hands every runner the dispatcher's own launcher environment. The runner then exits before it writes a journal, and the watch reports `launch failed: runner did not become ready`.

The dispatcher's environment needs whatever the source's `credential` names (the variable, or a signed-in `op`), `FIRESTORM_RUNNER_BIN`, `FIRESTORM_BRIDGE_URL` pointing at the console, and whatever `clone` authenticates with (for SSH, `SSH_AUTH_SOCK`). The first review of a repository clones it and checks out a slot, Git LFS objects included, before the agent starts.

A watch reads verdicts and triggers from web state directly and calls the forge from the dispatcher. A dispatcher whose config sets `web_state_socket`, `landlock` or `tmux_broker_socket` therefore runs no source, and says so when it starts; run sources in their own instance until those boundaries learn about them.
