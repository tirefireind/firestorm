# Pull request events

`GET /api/events` is a bounded, newest-first timeline. PR notifications can use the event payload directly; consumers do not need to look up the PR or review to identify the revision or interpret the outcome. Existing event IDs, envelope fields, source names, and legacy `detail` fields remain available. There is no global insertion cursor across the dispatch and web stores; use the event `id` to deduplicate a recent window.

Use the envelope's `source`, `project`, `pr`, `pr_url`, and `review_url`, and `detail.head_sha`, `detail.base_ref`, and `detail.base_sha` for the input revision. `detail.repo` and `detail.forge` are its repository slug and Forgejo origin. The older `review_repair_circuit_open.detail.repo` retains its forge-qualified value; use `detail.project` for the slug. Historical rows can lack the new fields. A field whose evidence is missing can be null or absent; `base_sha` is not reconstructed from the branch's current tip.

| `source` | How to read `detail` |
| --- | --- |
| `review_result` | `verdict` is the reported decision, if any. `verdict_source` is `firestorm_reviewer` for a direct activation or `firestorm_workflow` for a settled pull flow. `outcome` distinguishes `posted` from a result that was not published (e.g. `held`, `stale`, `dry_run`, or `no_verdict`). Even `approve` + `posted` is not evidence of a merge. |
| `pr_merged` | `outcome: merged` and `merge_commit_sha` identify the actual merge. Host merges include the base SHA checked before the merge and `merge_method`. For an externally observed merge, Forgejo's closed snapshot does not prove the pre-merge base; `base_sha` is null. Forgejo's merge endpoint returns no commit, so the producer records the acknowledgement and completes the existing project topic when the merged PR snapshot supplies the commit. Only the completed topic enters the feed; a branch tip is never substituted. |
| `classical_auto_rebase`, `classical_rebase`, `repair_result` | `outcome: rebased` and `new_head_sha` mean a new head was published. The input head and pinned target base are separate from the output. For `repair_result`, these fields are present only for a confirmed rebase publication. A conflict, failure, or no-op is not a publication. |
| `pr_head_changed` | `outcome: head_changed` records a later complete Forgejo observation of the same PR source and target refs with a different full `new_head_sha`. `previous_head_sha` is the previous observed head. This covers ordinary pushes and confirmed rebase publications without asserting what pushed them. The first observation is a silent baseline; `action_required` is false. |
| `pr_owner_wake` | `outcome: owner_woken` means the runner accepted the prompt or notice, not just that a message was queued. `owner_job_id`, `session_id`, and `delivery_id` identify delivery. Status notices include `event_kind` (`ci_failure`, `merged`, or `closed`) and the observed head. Review and conflict repairs instead identify the publication or rebase task in `task_ref`, the checked base in `base_sha`, and the original base in `reviewed_base_sha`. |
| `pr_action_required`, `review_repair_circuit_open` | `outcome: blocked` and `action_required: true` mean intervention is needed. `reason` has a stable `code` and a human-readable `message`. `stack_guard` includes `blocking_prs`; `no_recorded_owner` means no owner was available for automatic conflict repair, and `no_eligible_owner` identifies a recorded owner who cannot receive it. `circuit_open` keeps the existing consultation and round fields. The stack and owner blockers are deduplicated on revision and reason; the circuit emits when it opens. |

For a stale result, `previous_revision` and `current_revision` contain `head_sha`, `base_ref`, and `base_sha`. The current revision can be unknown. A stale `reason.code` of `head_rewritten` requires local evidence that the old head is not an ancestor of the current one. `base_advanced` requires ancestry evidence that the base only advanced. `patch_changed` requires different pinned Git patches. `base_retargeted` and `pr_closed` are observed PR changes; otherwise `unknown` means that the producer could not prove the cause. A changed SHA alone does not imply a change in the patch, a rewrite, or a forward move.

Only explicit `action_required: true` should page an operator. Waiting for CI, a running review or rebase, an eligible supervisor restack (even before it is queued), and an unconfirmed runner delivery are not intervention events. The absence of a later outcome in a bounded window does not establish what happened.

## Watch briefings

`GET /api/watch-briefings` turns the same recorded payloads into decision-ready notifications. It never fetches a PR or infers a merge from an approval, a closed PR or a branch tip. Omit `cursor` to arm: the reply has an opaque `cursor`, `briefing: null`, and `interval_seconds`, and existing history is not replayed. Poll again with the same filters and the returned `cursor`. A non-null `briefing` has formatted `content`, structured `items`, and `wake` (false for a passive digest). Stop when `done` is true.

| `mode` | Required filters | Briefs on |
| --- | --- | --- |
| `pr_progress` (default) | `project`, `repo`, `base_ref` | A `pr_merged` record with its merge commit, and explicit `action_required` blockers. Add `pr` and `include_pushes=true` to also brief on `pr_head_changed`. |
| `outcome_only` | `project`, `repo`, `base_ref`, `pr` | The first verified merge of that PR; then `done` is true. |
| `action_required` | none | Only explicit blockers: an open circuit, a missing or ineligible owner, a stack that needs a coordinated restack. |
| `routine_digest` | none | A passive summary of the latest routine review and rebase outcome per PR, at most 12 PRs per interval. |

Filters are exact; add `forge` to tell apart identically named repositories on different forges. `interval_seconds` is clamped to 5-60 seconds (default 15), or 60-3600 (default 300) for `routine_digest`.

In Pi, `firestorm_watch_briefing` takes a `name`, the same `mode` and filters, and `once` (stop after the first briefing; always true for `outcome_only`). `firestorm_unwatch_events {"names": [...]}` stops named watches; ending the Pi session stops all of them. `firestorm_watch_events` remains the raw event subscription.
