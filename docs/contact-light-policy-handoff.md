# Contact Light review policy audit and operator handoff

This is a source audit and an operator handoff, not an installation or delivery
record. The [working-branch handoff][original] (#1258, `36f96ca7ca`) described
`df008f66d7`. Its [decision inventory and blob-match receipt][inventory] record
the historical inputs. The policy/host map below was checked separately against
`arrdem/source` trunk at `2b5c3fb25b`; the scratch receipt was not rerun there.
The [trunk reconciliation](review-trunk-reconciliation.md) tracks which #1202 and
#1259 changes, including integration replay and museum tests, actually landed.

- **Trusted Contact Light trunk [`ac70896bb`](https://git.tirefireind.us/contact-light/source/src/commit/ac70896bb165e2028d8e835a06d188db17415e5e):** no `.firestorm`. Its trusted review instructions wait for finished CI; its Bazel job runs Midden toss/sift. `ci/forgiven` is an annotation, not the test result or approval.
- **[Installed Contact Light snapshot](../storms/contact-light.Stormfile#L47-L82), preserved in `7ce4d5f8`:** critic adapter, timer and PR/review webhooks; director delivery, no catch-up or investigator opt-in. The [installed source-review example](../storms/source-review.Stormfile#L25-L52) uses working-branch integration, not protected-trunk authority. These are snapshots, not observations of present live configuration.
- **[Contact Light #1961 at `df97c9199`](https://git.tirefireind.us/contact-light/source/src/commit/df97c9199e631019e5ac1f79ab0f6a3f93e02958/.firestorm):** proposal, not the installed snapshot. `Stormfile` already declares landing, review-watch delivery, holds, the rebase references and `catch_up_jobs = ["sv-ktf"]`, and the investigator action/resource. It has no panel or acceptance lens. The original `_investigator.star` is v1; its `"stop"` is not a valid v1 action.

The earlier audit copied seven proposal files to scratch. The [blob-match
receipt][inventory] is the provenance for those copies, not a new Forgejo or
runtime lookup. Nothing here changes Contact Light, live grants, or Midden.

## Policy and host boundaries on trunk (`2b5c3fb25b`)

| Path | Pinned Starlark judgment on trunk | Host mechanics, fences, and remaining judgment |
| --- | --- | --- |
| Discovery → observation → offer (#1275) | [Bundle binding](../src/firestorm/watch/service.py#L380-L548), [reactor](../src/firestorm/watch/review_reactor.py), and [sweep and admission](../src/firestorm/watch/review.py#L741) drive wake/collect, scope, managed evidence, observation order, and offer selection. `turn_baseline` separates scope from an offer-only override; `admit_offer` can run again at grant. | The host supplies authenticated triggers and complete snapshots, withdraws offers on policy/observation failure and enforces leases and capacity. Legacy bindings retain compatibility paths; the stock offer does **not** wait for the named Contact Light test job. |
| Actor, verdict, stale/duplicate, and recovery (#1275) | [Review workflow](../src/firestorm/watch/review_workflow.py) runs the applied flow when configured. The critic and workflow publishers use [publication policy](../starlark/firestorm_starlark/defs/review_publication_v1.star) to choose evidence disposition, withholding, recovery and subsequent effects. #1961 uses the critic, not a panel. | Python checks live head/base/actor/hold, looks up equivalence, [prefilters reviews](../src/firestorm/watch/review.py#L2000), calculates similarity and records authorized effects. Deadlines and nudge ceilings are host bounds. The journal does not provide complete raw-input replay or exactly-once delivery. |
| Owner repair and mender (#1286, #1273) | [Repair routing, offers and pickup](../src/firestorm/watch/review_repair.py) use pinned rules for owned verdicts, conflict consent, budgets and delivery arbitration. [Mender execution policy](../starlark/firestorm_starlark/defs/mend_execution_v1.star) selects CI and follow-up effects, including retry and hold intent. | Durable owner/topic identity, leases, hold ownership, attempt accounting and idempotent pickup are host-enforced. [The mender](../src/firestorm/watch/mend.py#L189-L303) still selects candidate associations and attributes CI (including diff-unrelated evidence) before policy runs. |
| Integration replay → supervised catch-up and restack (#1280, #1269, #1286) | [Integration replay and topic restack](../src/firestorm/watch/rebase.py#L533) and [prime follow/catch-up](../src/firestorm/watch/supervise.py#L1445) use pinned policy for selection, next action and receipt disposition, including retry on known pre-write read failures. | Python observes ancestry and recorded forks, checks live ownership, review and CI, fences shared/protected refs and publishes only to an authorized topic under exact lease and a host-owned marker. #1267 improves the exact-pair Git input; generalized Forgejo/Git disagreement is still open (case 15). A named rebase minion is not proof of an effective attachment. |
| Investigator → Midden (#1268) | [Host action](../src/firestorm/watch/supervise.py#L2372) hands `incidents.investigate` to [investigator](../src/firestorm/watch/investigator.py). The v2 function chooses admission, next measurement, packet ordinal, explicit retry and pre-POST withdrawal. Existing v1 pins keep their ABI and reconciliation: the host gates on red/non-draft, ends on inconclusive and chooses the first failing packet. | Python verifies ownership, current trusted same-repo base, exact label, resource and evidence; one slot, at most five serial probes and one report attempt per investigation. [Midden adapter](../src/firestorm/watch/midden_report.py) looks up effective evidence and revalidates authority before POST. No PR writes, CI forgiveness or span closure. |
| Status → acceptance → landing → reconcile (#1285, #1280) | The [continuation](../starlark/firestorm_starlark/defs/review_continuation_v1.star) selects required checks, status/acknowledgment handling, acceptance and landing disposition. [Protected landing](../src/firestorm/watch/landing.py) asks first for detailed evidence, then for an exact squash request. [Supervisor follow](../src/firestorm/watch/supervise.py#L1711) selects notices, cleanup and child retarget from terminal observations. | Python retains the complete-snapshot barrier and status write sequencing; [status validation](../src/firestorm/watch/policy.py) cannot invent approval or suppress a mandatory objection. The protected executor requires exact grant, current pins, confirmed readiness, independent approval, no live veto, no stack/hold and a host-authorized principal. Native squash pins the head, **not** the base; no fallback/force/delete. The [separate working-branch merge](../src/firestorm/watch/supervise.py#L2110) still checks live verdicts rather than consuming the review continuation gate. A requested squash neither proves a merge nor frees a slot. |

These are production call sites, not just charts. The landed [Starlark test
runner](../starlark/testing/README.md), [scenario importer](../starlark/testing/log/README.md)
and hermetic host tests are verification machinery, not the reactor. The
[read-only continuation replay](review-decisions.md#read-only-delivery-replay)
reuses a write acknowledgment or merge receipt only for a matching effect;
otherwise dependent results are unavailable. This PR changes documentation only.

## Required PR-state matrix

These are the 24 `pr-state-NN-*` requirements in the `plan` burndown, not a
report on live PRs or a claim that all historical scenarios were mined to trunk.
**Replay** points to retained working-branch evidence from `review-log-cases`,
`review-log-effects` or `delivery-log-cases`. A requested effect is intent;
a replayed receipt is recorded or injected input, not a new host action.
**Host** marks a separately verified trunk adapter witness. **Open** means the
listed partial evidence does not meet the requirement. `R` = [historical review log][review-log],
`D` = [historical delivery log][delivery-log], and `H` = a hermetic host test
(historical unless explicitly linked to trunk). The [historical scenario map][coverage]
indexes the selectors and [independent host refusal checks][host-checks].

| # | Required observation | Receipt or remaining gap |
| --- | --- | --- |
| 01 | External bot approval only | **Replay** R `test_01_external_bot_approval_is_not_technical_review` and #1253 recorded projection; pending/pending, not technical approval. |
| 02 | External approval + current critic change request | **Replay** R `test_external_approval_does_not_clear_the_critics_objection[02-external-bot-approval]`; failure/failure, author turn. |
| 03 | Human veto after Firestorm approval (#1182) | **Replay** D `test_museum_1182_continuation_owner_veto_and_merge_receipt`; push/comment/new bot approval do not clear it. H [one squash and reused slot][historical-supervise] (#1254) after the objector approves. |
| 04 | Human approval after critic change request | **Replay** R same parametrized test `[04-owner-approval]`; stock policy retains both records and waits for the critic objection. |
| 05 | Comment vs dismissal vs stale request | **Replay** R `test_05_comment_dismissal_and_stale_critic_request_are_distinct`; old critic request is not current, older native objection survives comment, dismissal releases it. |
| 06 | Human vs agent author authority | **Replay** D `test_06_author_and_owner_boundaries`; H exact grant, owned topic and no approval transfer on rebase. |
| 07 | Green/ready then external trunk conflict | **Replay** D `test_07_base_only_trunk_advance_revokes_ready`; H [trunk regression](../tests/test_trunk_squash.py#L446) withdraws readiness without merging, retaining the technical review. |
| 08 | Behind-clean vs behind-conflicting | **Host** [#1267][git-witness] (`plan#581`): real Git objects distinguish the two exact pairs. The pinned sweep offers no repair for behind-clean and one durable repair for conflict, with no push or merge. |
| 09 | Forced base rewrite under a child | **Replay** D `test_09_rewritten_base_restarts_restack_once`; H recorded fork/actual Git net-change replay. |
| 10 | Force-pushed head during review or CI | **Replay** R `test_10_head_moves_while_review_is_in_flight` and #1253 publication refusal; H exact live head/base fence and stale offers superseded. |
| 11 | External merge or plain close, including parent | **Replay** D `test_11_external_parent_merge_and_plain_close_are_distinct`; #1254 host closes terminal task without retargeting on mere close. |
| 12 | Conflict plus change request | **Replay** D `test_12_conflict_plus_change_request_orders_follow_up`; same input can choose restack first or combined repair, with H real dispatch precedence. |
| 13 | Transient HTTP/read failure with no budget burn | **Open**, `ops-deterministic-faults`: #1224/#1232 cover individual catch-up/replay pre-push reads and retry, not the whole sweep/read/effect fault matrix. |
| 14 | Null/missing CI | **Replay** R `test_14_missing_ci_and_pending_ci_cannot_clear_readiness`; H [`test_replay_periodic_sweep_keeps_unobserved_or_pending_ci_non_green`][historical-ci] ingests `statuses: null` and replays `none` vs `pending`, neither green. |
| 15 | Unknown or contradictory mergeability | **Open**, `ops-git-observation`: #1267 returns indeterminate for unusable exact-pair Git evidence and can retry observation on the same pair; that does not establish a general `clean \| conflict \| indeterminate` contract across Forgejo/Git disagreement, missing objects, and all consumers. Unknown in continuation is not ready. |
| 16 | Pending projection despite authoritative objection | **Replay** R `test_16_authoritative_change_request_does_not_depend_on_pending_projection` and #1253 status effects; #1256 replays readiness from upstream policy results. |
| 17 | Legacy/third-party CI contexts | **Replay** R `test_17_unrelated_context_is_not_a_named_required_check`; H #1256 `test_named_ci_pin_on_identical_evidence_cannot_enlarge_grant`. Stock aggregate remains stricter; `ci/forgiven` is already ignored. |
| 18 | Ambiguous POST/push/merge success | **Open**, `ops-effect-journal`: review marker recovery, lane-specific reconciliation and investigator ambiguous POST handling exist, not a shared before/after-write history across publication, pushes, PR creation and squash. |
| 19 | Wedged pending CI or missed webhook | **Open** (`plan#641`): R `test_19_missed_webhook_still_requests_periodic_sweep` and the #1253 [timer-sweep receipt][historical-ci] show timer fallback with missing/pending CI staying non-green. Trunk's [interval test](../tests/test_watch_service.py#L165) confirms a sweep without a new trigger, not that a wedged CI run is retriggered within a budget or reaches a terminal disposition. |
| 20 | Draft/WIP transition mid-review or after approval | **Replay** R `test_20_draft_wip_mid_review_and_after_approval` and #1253 withheld publication/status projection. |
| 21 | Active activation lease | **Replay** D `test_21_activation_lease_suppresses_offer_until_release`; H current activation excludes competing topic update. |
| 22 | Human hold while effect is in flight | **Replay** D `test_22_midflight_human_hold_defers_publication`; H late push, post and merge fences preserve the unowned hold. |
| 23 | 24h inactivity expiry and re-entry | **Open** (`plan#641`): R `test_23_scope_24h_boundary_and_reentry` exercises the boundary; #1253 [host replay][historical-scope] covers exit and same-head re-entry with one fresh activity observation. Trunk still [collects an in-flight review after it ages out](../tests/test_watch_service.py#L4440); that is not evidence of lease/slot cleanup on expiry, stale `firestorm/*` status invalidation, or correct refresh and re-entry for all activity sources. |
| 24 | Trusted vs managed working vs unmanaged bases | **Replay** D `test_24_trunk_working_and_unmanaged_targets_choose_different_lanes`; H distinct merge modes and refusal outside owned base. |

**Museum and operational carry-over.** The #1192 [history][delivery-log]
uses a recorded conflict, unavailable resolver, escalation on that exact pair,
and a *different* pair after a synthetic base advance to reach replay and fresh
review/CI. #1254 witnesses a real host follow-up and slot reuse with fake forge
IO; neither demonstrates reattachment/recovery on the same pair or live
resolution. `effective-minion-attachment`, `audit-storm-rebase` and
`capability-introspection` remain `ops-resolver-capability` gaps. The recorded
Git 2.56.1 conflict between `ad4788000` (base) and `fc35c159b` (head) returned 0
with `--quiet`, 1 with `--write-tree` or `--no-messages`. On trunk, #1267 changes
[`merges_cleanly`](../src/firestorm/watch/checkout.py#L222) to use
`merge-tree --write-tree --no-messages` and to cache only determinate exact-pair
results. Its [real-Git adapter test](../tests/test_auto_rebase.py#L685) uses
synthetic divergent histories, not a rerun of the incident objects. It closes
case 08, not case 15. #1182 includes a separate host witness as described in
row 03; #1186 retains the bad readiness override refusal.

The historical 183s/300s [boundary witness][boundary-witness]
asserts silence until +117s and immediate offer at 183s on the alternate pin.
It does not close `wind-tunnel-mandate` or `review-test-migration`. Keep
`ops-deterministic-faults` (retained incident inputs, bounded fault composition,
actor liveness/late or duplicate replies, dispatcher responsiveness),
`ops-effect-journal`, `ops-delivery-evidence` (delivery observations, review event
truth, authorized operational verification), and `ops-attention-incidents`
(attention correctness, notification consolidation, discussion vs notification)
open. A replay compares decision and ordered-effect prefixes on recorded inputs;
after a changed effect, stop or fork the simulated world. A host witness can
prove a refusal or confirm a mock/local effect within its fixture. Neither it,
a replay, nor a green status certifies live delivery or deployment.

## Proposed edits against #1961 (not applied)

Add a repository-wide reviewer-offer gate for the exact Contact Light test
job, not a check for green aggregate CI. Missing/pending waits; terminal
pass/fail/error may be reviewed. This does not grant approval, block unrelated
repair/landing decisions, or change the review timer. Preserve the stock
scope/observation pin. Also make the KTF investigator's five-measurement and
Midden disposition explicit in v2. An inconclusive attempt makes no k/5 claim;
`retry` permits a new *explicit* request, never an unattended loop. Publication
can withdraw if the current check is no longer failing, and a grant revocation
is still a host refusal. Already-applied v1 requests must stay on their original
pin or reconcile before any new v2 intake.

Keep #1961's `campaign.bzl`, `_landing.star`, review-watch delivery and
`catch_up_jobs` as-is. Named-check readiness from [#1256](https://git.tirefireind.us/arrdem/source/pulls/1256)
is available on trunk through [the pinned continuation](review-decisions.md#strict-and-named-ci)
(#1285), but `checks` is a standing-watch policy, not just the KTF
protected-landing scope. Do not silently substitute
named-only readiness for all Contact Light PRs. `ci/forgiven` already does not
count toward stock aggregate CI. No acceptance lens is required for this cut;
adding a panel or acceptance would change the campaign and needs separate policy.

**Historical scratch receipt (`df008f66d7`).** The #1258 audit built the proposal directory before and after this exact
patch with `bazel run //projects/firestorm:firestorm-bundle -- build <scratch-dir>`.
Bundle IDs: `sha256:ec024f596f067e97a80110b53f5984cd5b3fc4ecbceb2cafb81a3fa1f6ba5315`
and `sha256:b514d51fe3c2d04f0f39f89c041fea3973a2aa96f55e87473e5efa0a8ae28966`.
Installed only into temporary test stores using the existing `test_watch_service`
`Rig` and `test_investigator` rig with fake credentials and IO:

- With four PRs (named check missing, pending, failure, success), the stock
  applied `cl-review` offered all four; the patch offered only failure/success.
  After a queued success changed to pending, live grant started nothing; a
  later terminal failure started one fake reviewer without a new sweep.
- Exercised `cl-prime`'s compiled `investigate_failure` through `Supervising._carry_out`
  and the real `Investigators` request/advance path. Both pins ran five fake
  measurements (failure at ordinal 2), issued one mock report with 1/5, and
  deduplicated the second request. On the v2 pin, the named check turning green
  during report preparation withdrew the report; revoking the fake resource
  also stopped publication. Both cases produced zero mock writes. No Bazel
  probes, live credentials, merge, or Midden access in this scratch exercise.

**Before any separately authorized adoption:** confirm effective minion
bindings (including existing `sv-ktf` attachment, not just the name in state),
reserved `firestorm:catch-up` label/holds, and the named investigator resource.
[#1194](https://git.tirefireind.us/arrdem/source/pulls/1194) tested opt-in with
fresh probes, scoped grants and pre-POST revalidation; see the [ABI and legacy
receipts](investigators.md). Keep protected-trunk delivery director-only absent
an exact operator grant and native branch protection; review, CI, readiness,
merge receipt and slot reuse are separate checks. Resolve or explicitly account
for the open Git/attachment and matrix gaps above before claiming unattended
recovery. No installation or provisioning is part of this handoff.

<details>
<summary>Exact scratch patch, for `git apply --unidiff-zero` from the Contact Light repository root</summary>

```diff
diff --git a/.firestorm/Stormfile b/.firestorm/Stormfile
index 83a766ae..56e6ca8a 100644
--- a/.firestorm/Stormfile
+++ b/.firestorm/Stormfile
@@ -49 +49,4 @@ review = review_minion(
-    decisions = {"landing": storm.machine_ref(":_landing.star", "ktf_landing")},
+    decisions = {
+        "landing": storm.machine_ref(":_landing.star", "ktf_landing"),
+        "turn": storm.machine_ref(":_review_offer.star", "contact_light_offer"),
+    },
@@ -71,0 +75 @@ ktf = prime(
+    investigator_abi = "v2",
diff --git a/.firestorm/_investigator.star b/.firestorm/_investigator.star
index 453f568a..e1475f8c 100644
--- a/.firestorm/_investigator.star
+++ b/.firestorm/_investigator.star
@@ -2,0 +3,2 @@
+load(":campaign.bzl", "REQUIRED_CHECKS")
+
@@ -8,3 +10,13 @@ def decide(obs):
-        obs.repo != "https://git.tirefireind.us/contact-light/source" or
-        "Bazel Test / Test (pull_request)" not in obs.failures):
-        return "stop"
+        obs.repo != "https://git.tirefireind.us/contact-light/source"):
+        return {"action": "finish", "reason": "Outside the KTF investigation scope"}
+    if obs.report != None:
+        if obs.report["status"] in ("unconfirmed", "interrupted"):
+            return {"action": "retry", "reason": "Midden did not confirm a span; retry only on explicit request"}
+        return {"action": "finish", "reason": "Midden confirmed an effective span"}
+    failed = [c["context"] for c in obs.checks if c["status"] == "failure"]
+    if obs.wip or not all([name in failed for name in REQUIRED_CHECKS]):
+        return {"action": "finish", "reason": "KTF test failure is no longer eligible"}
+    if obs.phase == "publication":
+        return obs.proposed_report
+    if any([packet["status"] == "inconclusive" for packet in obs.attempts]):
+        return {"action": "retry", "reason": "Inconclusive measurement; no k/5 result"}
@@ -12,4 +24,5 @@ def decide(obs):
-        return "run"
-    if len(obs.attempts) == 5 and "failed" in obs.attempts:
-        return "report"
-    return "finish"
+        return {"action": "run", "reason": "Measure the pinned trunk up to five times"}
+    failures = [i + 1 for i, packet in enumerate(obs.attempts) if packet["status"] == "failed"]
+    if failures:
+        return {"action": "report", "evidence": failures[0], "reason": "KTF on pinned trunk: %d/5 failures" % len(failures)}
+    return {"action": "finish", "reason": "No failures reproduced: 0/5 on pinned trunk"}
diff --git a/.firestorm/_review_offer.star b/.firestorm/_review_offer.star
new file mode 100644
index 00000000..3a97ddee
--- /dev/null
+++ b/.firestorm/_review_offer.star
@@ -0,0 +1,20 @@
+load("@firestorm//defs:review_turn.star", "PullObservation", "ReviewIntake", "ReviewPolicy")
+load(":campaign.bzl", "REQUIRED_CHECKS")
+
+def admit_offer(pr, policy, intake):
+    previous = intake.previous
+    if previous.turn == "reviewer" and (previous.dispatch or intake.recovering):
+        checks = {row.context: row.status for row in (intake.checks or [])}
+        if not all([checks.get(name) in ("success", "failure", "error") for name in REQUIRED_CHECKS]):
+            return step.wait(turn = "reviewer", reason = "Waiting for the Contact Light test job to finish", sha = previous.sha)
+    if previous.dispatch or intake.recovering:
+        return step.dispatch(turn = previous.turn, reason = previous.reason, sha = previous.sha)
+    return step.wait(turn = previous.turn, reason = previous.reason, sha = previous.sha)
+
+contact_light_offer = storm.machine(
+    name = "contact_light_offer",
+    entry = admit_offer,
+    entries = [admit_offer],
+    args = [PullObservation, ReviewPolicy, ReviewIntake],
+    decision = True,
+)
```

</details>

[original]: https://git.tirefireind.us/arrdem/source/pulls/1258
[inventory]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/docs/review-decisions.md#inputs-and-actual-entry-paths
[review-log]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/starlark/testing/scenarios/test_review_log.py
[delivery-log]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/starlark/testing/scenarios/test_delivery_log.py
[coverage]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/starlark/testing/coverage.md
[host-checks]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/starlark/testing/coverage.md#independent-host-refusal-checks
[historical-supervise]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/tests/test_supervise.py
[historical-ci]: https://git.tirefireind.us/arrdem/source/src/commit/bc428dc6d87c869942489cfdc7be3a3c46da4ff4/projects/firestorm/tests/test_trunk_squash.py#L417-L439
[historical-scope]: https://git.tirefireind.us/arrdem/source/src/commit/bc428dc6d87c869942489cfdc7be3a3c46da4ff4/projects/firestorm/tests/test_watch_service.py#L3486
[boundary-witness]: https://git.tirefireind.us/arrdem/source/src/commit/df008f66d7cc7bdf3e198a191904853a33cfa73a/projects/firestorm/starlark/testing/scenarios/test_review_log.py#L75-L125
[git-witness]: https://git.tirefireind.us/arrdem/source/pulls/1267
