# Review discovery and admission

`watch/review.py` runs pinned scope first. For a target with `review_sweep`, it then gives the chart cheap PR identity, exact-pair restack queue state, and known candidate tips. The chart orders `before_review` (the existing fenced approval/conflict and integration-replay adapter), `probe_restack`, optional `probe_git`, and `observe_turn`. Only requested probes may touch Git on this read path. The turn still decides whether it needs reviews and commit checks. A rewrite stops work on the replaced head; write reauthorization and the exact-snapshot compare are host fences, not choices the sweep chart can override.

The `select_review` entry decides which prepared queue offers to submit and their priority. The host only accepts distinct observed offer keys with integer priorities. A selector error withdraws that watch's previous queue, even at an unchanged head. A panel future's deadline starts when its offer is first selected, not when the flow proposes it or when scheduler capacity is granted. Selected offers still expire while waiting for capacity; subsequent offers and retries keep the journaled deadline. The stock policy keeps every offer at equal priority; the scheduler still controls explicit-request precedence, capacity, FIFO ties, and leases.

A queued request can be granted without a new sweep. A native critic grant verifies live scope and the queued head/base pair, runs the read-only sweep path and evaluates a fresh turn from current reviews, exact-head checks and activation history before `admit_offer`. Same-head objections and transient read failures can defer without starting an attempt. A flow future keeps its pinned turn and replay inputs, with scope and current exact-head CI rechecked before admission. Grants cannot ask the sweep interpreter to replay a branch. Workflows can still replay settled futures and deliver an existing verdict when admission for new actors is closed.

The strict two-argument v1 turn still receives its original schema. Bundles now pin `turn_compat` separately; bundles that predate it use the frozen `review_intake_compat.star` adapter, independent of the current native turn implementation. A v2 offer-only turn keeps its separately pinned `turn_baseline` for the other entries. Existing applied bundles without `review_sweep` keep their original sweep order until reapplied.

The journal records the chart, entry, snapshot, effect inputs and outcome for scope, sweep, selection and admission. In addition to the individual decisions, the selection receipt links offers to their PRs and the sweep reads that led to them. Shadow replay runs the candidate sweep in candidate order on those receipts, drops offers from stopped paths, and runs the selector on the remaining offers. A `before_review` receipt credits only reads the adapter requested, even when Git served the read from an earlier probe's exact-pair cache. Shadow reuses downstream offer construction only if the candidate passes the same restack, Git and preloaded CI observations to `observe_review`; an observed empty check list is not an unread list. Legacy queue rows without read provenance, unrecorded probes, and changed downstream inputs are unavailable rather than filled in from the original queue. Asking for a second Git probe is a host refusal in both live execution and shadow replay, not missing evidence. No replay executes effects.

## Verdict publication

Review actors and flows settle under the publication policy pinned at launch; legacy runs use a digest-checked compatibility policy. The policy selects publication, recovery, and the order of settlement effects. The host still verifies the pull and reviewed patch, enforces holds and dry-run, records a write intent before posting, and confirms the reviewer, event and head before settlement. A lost acknowledgement does not authorize a second POST. A dismissed or superseded receipt cannot trigger status or repair delivery.

Shadow replay compares publication plans and ordered settlement effects against the recorded facts. Write intents and refusals are execution receipts, not policy turns that shadow replay can repeat. Readiness, landing authority and acceptance-dependent queue replay remain outside this slice.

## Proposed Contact Light #1961 delta (not applied)

Leave `campaign.bzl`, `_landing.star`, and the current `review_minion` settings alone. Copy the exercised [`_turn.star`](../tests/fixtures/stormfile/review_admission/_turn.star) to `.firestorm/_turn.star` and replace the `decisions` line in `.firestorm/Stormfile` with:

```starlark
    decisions = {
        "landing": storm.machine_ref(":_landing.star", "ktf_landing"),
        "turn": storm.machine_ref(":_turn.star", "ktf_turn"),
    },
```

The new turn uses `REQUIRED_CHECKS` from #1961's existing `campaign.bzl`: exactly `Bazel Test / Test (pull_request)`. Missing and pending checks defer a new review; terminal red and green both allow it (the reviewer can use failure evidence). An unrelated green or a result from another head does not count. A pending check does not prevent recovery of an already reported verdict. The landing chart continues to require its own successful checks. The harness compiles and installs these actual machine references, including the retained #1961 landing module, against a local fake forge.
