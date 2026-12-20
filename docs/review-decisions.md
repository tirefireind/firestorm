# Readiness and landing continuation

The sweep and verdict publisher feed different origins into the same
`review_continuation` decision slot. `watch/review.py` keeps status publication
separate from landing: a green decision is not a write acknowledgment, and a
written status is not a merge grant. A base-only conflict can revoke
`firestorm/ready` on the same head without dismissing its technical review.
When acceptance is configured, only a settled acceptance result for the exact
base counts; the status has to be acknowledged before readiness can turn green.
The publication pin still chooses whether an unresolved acceptance report asks
the recorded owner for a decision.

The stock continuation offers protected landing only from the sweep; verdict
settlement can immediately consider integration landing. Integration rechecks
live approval, CI, base and holds before a write. The protected chart receives
its existing `Landing` evidence and cannot extend the host grant, impersonate
another actor, or waive exact live refs, independent approval, objections,
required acceptance or the branch graph checks. Both effect adapters return
separate typed receipts. Only sweep integration can pass a native needs-update
or rebase-conflict receipt to the existing rebase and conflict-routing paths. Neither a
refusal nor an unconfirmed write is a recorded merge.

Readiness binds the digest-checked `defs/review_status.star` baseline
together with any applied `review_status` override. Updating the
running turn chart cannot change an existing pin's readiness behavior. A native
objection still takes precedence over the override. Recorded replay uses the
saved baseline and override pins, including the serialized turn chart in legacy
status receipts.

### Strict and named CI

`defs/review_continuation.star` selects strict aggregate CI by default.
A project may choose named, non-Firestorm checks for readiness and both landing
routes. Each named context must actually be green at the head: integration
rechecks the selection from fresh CI observations under the same applied pin.
This does not change review intake or waive the forge's native branch protection.
`landing_blocker(pr)` remains strict;
`landing_blocker(pr, REQUIRED_CHECKS)` uses the named checks instead. A campaign
such as the proposed Contact Light KTF policy can keep its `_landing.star`
call and add a continuation pin alongside its landing chart:

```python
load("@firestorm//defs:review_continuation.star", stock = "review_continuation")
load(":campaign.bzl", "REQUIRED_CHECKS")

def ktf_continuation(phase, facts):
    if phase == "checks":
        return REQUIRED_CHECKS
    return stock(phase, facts)
```

Bind `storm.function(":_continuation.star", "ktf_continuation")` under
`decisions["review_continuation"]`. Check selection should follow the campaign's
actual scope if the same minion watches PRs outside it. This is an example
policy delta, not a change to an installed or historical Stormfile.

### Read-only delivery replay

Run `firestorm-bundle replay-review-continuation WATCH ENTITY --instance DIR`,
where `ENTITY` is `pr:<number>` for sweeps or `publication:<activation or flow
run ID>` for verdict settlement. Optionally give `--candidate BUNDLE_DIR`
(and `--target` when the candidate target name differs). Replay reports what
each reachable decision would request. Candidate replay feeds the selected CI,
acceptance and status projections forward, reusing a status acknowledgment or
merge receipt only for the matching effect. When a candidate requests a different
write or probe, downstream rows report `unavailable` with `matches: null` rather
than borrowing live green evidence. Output-only legacy readiness rows also lack
enough inputs for candidate replay. Both this command and `firestorm-bundle replay`
are read-only; the latter also covers sweep observations and offer selection.

A posted approval is not itself permission to publish green readiness: verdict
settlement reads the native reviews and runs the publication's pinned selector
before projecting success or permitting landing.

General replay checks the full recorded continuation before reusing an offer
admission, from verdict selection and acceptance turn through readiness and the
landing receipt. If a reached decision changes or is refused, selection is
unavailable: the live offer is not evidence that the candidate would have
queued the same work. Replay never starts an actor to find out.

## Owner CI wake selection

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

## Standalone review refinement

Before saving a standalone verdict for publication, the pinned `on_review_draft` decision can ask the same Pi session to make a focused pass. It uses the pinned Git diff, this activation’s recorded `read` calls, and the paths cited in the draft’s blocking findings. The default skips patches of at most 40 production lines in at most one production file. On larger changes it checks uncited files or unexamined paths after a change request, and revisits approvals at 120 changed production lines or two unread production files. The P0/P1 bar does not change.

`refinement_max_passes` defaults to one; set it to zero to turn refinement off, or two to permit a second pass on a change request. Structured reports and `no_verdict` bypass refinement. Drafts are private and retries return the same response; only the final verdict can be posted. If coverage or policy evaluation fails, verdict intake proceeds normally.
