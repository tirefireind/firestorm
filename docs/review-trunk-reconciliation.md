# Firestorm review migration: #1202 and #1259 on trunk

This records what was mined into `arrdem/source` trunk and what was not. It does **not** certify #1202 as mergeable, retire the umbrella, approve a policy change, or record a deployment. See the [Contact Light handoff](contact-light-policy-handoff.md) for the policy pins, exact proposed #1961 patch, and 24-case operational matrix.

## Scope and method

- Compared the historical heads against trunk at `d1b6d302055cefb8a926e26c53af722a00342fc7`. The common ancestor is `2e810af26f82743c47f4ca182dbd194757badf8a`. Fetched the Forgejo PR head refs into local refs from a trunk checkout, without checking out either source or writing to the forge. This replaces the missing code comparison from `plan#652` (Scout 19 could not prepare its checkout).
- [#1202](https://git.tirefireind.us/arrdem/source/pulls/1202) at `417424034fc0cbaf944103ce230c1539606f6fc3` contains 43 commits above that ancestor. [#1259](https://git.tirefireind.us/arrdem/source/pulls/1259) at `0d0b9557c8e2f8bd2e14830db532b926037c91b8` adds three linear commits on top of that exact #1202 head. The inventories below count each commit once, including test-only increments and compatibility fixes.
- Compared the source range and net tree with the trunk slices and their current call sites and tests. As a completeness check, #1202 changes 175 paths; the combined range changes 176. On trunk, 90 of the combined paths have identical blobs at the same path, one has the identical blob at another path (`record_only.star`), 69 differ on both sides, 13 are new only on the source, two remain at the common-ancestor blob, and one source deletion is retained on trunk (the original host flow harness). Counts use same-path tree entries, not rename detection. Byte matches are not evidence that a runtime path executes; differing files are not automatically gaps.
- The historical PRs supply provenance, not protected-trunk approval. #1202 is open, with both Bazel jobs green ([6797](https://git.tirefireind.us/arrdem/source/actions/runs/6797)) but a non-dismissed exact-head [change request](https://git.tirefireind.us/arrdem/source/pulls/1202#issuecomment-50822). #1259 is closed unmerged; both jobs were green at `0d0b9557` ([6813](https://git.tirefireind.us/arrdem/source/actions/runs/6813)), but no exact-head independent approval was found in its reviews. Its last [change request](https://git.tirefireind.us/arrdem/source/pulls/1259#issuecomment-50855) was on `921d615f`, not the successor. Neither source head is a trunk ancestor.

## Protected-trunk receipts

The IDs below join the lineage to the reviewed and tested changes. Each PR is merged into trunk, its landed commit is an ancestor of the audited trunk, and Forgejo records an official, non-dismissed, non-stale `claude-reviewer` approval whose `commit_id` matches the PR head. At that same head, `Bazel Test / test (pull_request)` **and** `Bazel Test / workspace (pull_request)` were successful before merge. These are the final heads, including #1275 and #1286 requested by `plan#652`, not approvals of similar earlier patches.

| ID | Landed PR / trunk commit | Exact reviewed and tested head | Approval | CI run |
| --- | --- | --- | --- | --- |
| T | [#1264](https://git.tirefireind.us/arrdem/source/pulls/1264) / `ce6261dc4d` | `934daa71b59006959941dbb3364336d5bbe39f14` | [50929](https://git.tirefireind.us/arrdem/source/pulls/1264#issuecomment-50929) | [6833](https://git.tirefireind.us/arrdem/source/actions/runs/6833) |
| G | [#1267](https://git.tirefireind.us/arrdem/source/pulls/1267) / `31ac893d91` | `9d0463d253caa8963125329f9a4f9ed7a2b47547` | [50918](https://git.tirefireind.us/arrdem/source/pulls/1267#issuecomment-50918) | [6824](https://git.tirefireind.us/arrdem/source/actions/runs/6824) |
| I | [#1268](https://git.tirefireind.us/arrdem/source/pulls/1268) / `f46fbce59a` | `9b3cc1641f746f9e9a534d38eca58af97587ea01` | [50957](https://git.tirefireind.us/arrdem/source/pulls/1268#issuecomment-50957) | [6839](https://git.tirefireind.us/arrdem/source/actions/runs/6839) |
| C | [#1269](https://git.tirefireind.us/arrdem/source/pulls/1269) / `5f112ab37c` | `665a773d260d668559cd9d9541f92624530f3bbe` | [50966](https://git.tirefireind.us/arrdem/source/pulls/1269#issuecomment-50966) | [6840](https://git.tirefireind.us/arrdem/source/actions/runs/6840) |
| M | [#1273](https://git.tirefireind.us/arrdem/source/pulls/1273) / `99c922b8ac` | `4c389e36f73047ba9aac099bcb98915b7d8878b2` | [51050](https://git.tirefireind.us/arrdem/source/pulls/1273#issuecomment-51050) | [6857](https://git.tirefireind.us/arrdem/source/actions/runs/6857) |
| R | [#1275](https://git.tirefireind.us/arrdem/source/pulls/1275) / `29a8d03e93` | `565890b1cd991fb4aa3adcde83035dc336727e65` | [51262](https://git.tirefireind.us/arrdem/source/pulls/1275#issuecomment-51262) | [6915](https://git.tirefireind.us/arrdem/source/actions/runs/6915) |
| F | [#1280](https://git.tirefireind.us/arrdem/source/pulls/1280) / `49271927f8` | `eb21c95db1acfcd5b08bc9ce111ea3cc5b9bb68e` | [51227](https://git.tirefireind.us/arrdem/source/pulls/1280#issuecomment-51227) | [6908](https://git.tirefireind.us/arrdem/source/actions/runs/6908) |
| L | [#1285](https://git.tirefireind.us/arrdem/source/pulls/1285) / `11b80ad4bf` | `c81764d9f5147343c578cfde640ea5ac8049be0f` | [51361](https://git.tirefireind.us/arrdem/source/pulls/1285#issuecomment-51361) | [6944](https://git.tirefireind.us/arrdem/source/actions/runs/6944) |
| O | [#1286](https://git.tirefireind.us/arrdem/source/pulls/1286) / `a91b5a1621` | `c2bb4f748a1b5c55b03c74af5ee1a5841fb51159` | [51404](https://git.tirefireind.us/arrdem/source/pulls/1286#issuecomment-51404) | [6951](https://git.tirefireind.us/arrdem/source/actions/runs/6951) |
| D | [#1292](https://git.tirefireind.us/arrdem/source/pulls/1292) / `67d1eb5225` | `79bfb4cfa2f9287849c8e591fc8702809f5fddc3` | [51450](https://git.tirefireind.us/arrdem/source/pulls/1292#issuecomment-51450) | [6970](https://git.tirefireind.us/arrdem/source/actions/runs/6970) |

For each row, merging its reviewed head into the landed commit's first parent with `git merge-tree --write-tree` produced the **exact** landed tree. The stable patch IDs match as well (each diff starts at its own base). This matters for #1269, #1273, #1280 and #1286: their reviewed head and landed commit have different full trees because trunk advanced, not because the squash silently changed the reviewed patch.

## #1202 lineage, in source order

A receipt ID means that slice carries the named behavior, not that the historical commit was cherry-picked verbatim. **Partial** marks a missing behavior or witness. **Not landed** does not imply that related coverage is absent.

| Source commit / PR | Substantive delta | Trunk disposition |
| --- | --- | --- |
| `9e0d667c` #1183 | Package the shipped Starlark once for Bazel and the wheel. | T: relocated sources and unchanged load labels; imports use the shipped tree. |
| `3ab833a3` #1185 | Ordered scenario log, replay and effect assertions. | T: `testing/log` uses the production resolver and pinned `FlowHost`. |
| `f9a165b9` #1189 | Map migration cases to tests and independent host refusals. | **Not landed** as `starlark/testing/coverage.md`; D preserves the required 24-case matrix, not the full selector catalog. |
| `6dc20728` #1188 | Audit decision ownership and calls skipped by Python. | R/L/D: [decision audit](review-decisions.md) and production boundary map, updated for mined paths. |
| `2dde24c3` #1190 | Replay bound panel from ordered actor reports. | T: parallel/later actor reports through a persisted binding in the original host flow harness. |
| `2ca6b459` #1191 | Save and replay pinned review/mend inputs across clock boundaries. | **Partial**, T/M/R: real charts and host harnesses exist; the exact time-boundary differential log was not ported. |
| `c73561e2` #1193 | Discover host harnesses recursively from the Starlark package. | T: recursive Starlark targets include all three original host harnesses. |
| `d4f76d4d` #1194 | Pin investigation admission, probe/retry, evidence and report disposition. | I: opt-in v2, with host write and attempt fences. |
| `bfc7fe3d` #1195 | Pin supervised catch-up selection, publication and outcome. | C: phased `catch_up_v2` covers the owned topic, not direct review-side replay. |
| `f06d959c` #1196 | Pin selection, evidence and routing for direct review-side integration replay. | **Partial**, G/R/F/O: exact-pair observation, outer sweep, managed restack and owner pickup landed, but the inner `ReplaySweep` policy did not (R1 below). |
| `57e1b185` #1182 | Production-backed pytest Starlark importer and `storm_test`. | T: production load labels, isolated imports and ordered effect tests. This PR ID is provenance for the test platform, not a transplant of the operational #1182 veto witness. |
| `52a9d243` #1198 | Replay the same log via imported and applied flows. | T: both paths in the retained host flow harness; identical `record_only.star` fixture under the host test tree. |
| `33d09a32` #1199 | Discover shipped panel replay in the recursive Starlark tree. | T: host flow harness remains at its original label and is included recursively; historical `testing/scenarios` package is absent. |
| `27dcde7f` #1203 | Recovery log for catch-up, conflict, CI/mend and probe/report counterfactuals. | **Partial**, I/C/M/O: individual host tests cover decisions; the shared recovery timeline, `test_recovery_log.py`, and its fixtures were not ported. |
| `402d0608` #1192 | Host replay for expiry/re-entry and pinned working-branch landing override. | **Partial**, L/F: `test_applied_merge_mode_controls_landing_into_the_working_branch` holds the same head and CI while rebinding director → auto. The historical expiry/re-entry extensions of the held-CI test are absent. |
| `09a27cfa` #1204 | Reauthorize prepared review replay with the selecting pin; retain old opt-in on upgrade. | **Not landed** for direct replay (R1). C has a separately pinned supervised publication path; existing host replay opt-in is not proof of the #1204 protocol. |
| `aeea3117` #1208 | Preserve v1 investigator ABI and upgrade receipts. | I: v1 `failures`/action contract and receipt compatibility retained alongside v2. |
| `65b4a881` #1205 | Pin supervisor follow and managed restack judgment. | F: effective follow/managed-restack bindings, exact fork checks, observed outcome routing and replay. |
| `6e6db059` #1210 | Fence prepared direct replay against change to the review/CI evidence that chose it. | **Not landed** as a direct replay policy/evidence fence (R1). C covers the analogous supervised path only. |
| `23fbaff0` #1219 | Preserve typed supervisor catch-up pins across upgrade. | C: legacy typed inputs and independent approval checks retained, including custom exports. |
| `63853dfc` #1221 | Freeze legacy follow and record live decisions for replay. | F: compatibility pin in `bundles/follow.py`, recorded follow/restack receipts and read-only replay. |
| `edbaccda` #1222 | Recheck supervised catch-up authority after final evidence reads. | C: publication phase and final fences; unchanged pins cannot waive host ownership or exact refs. |
| `0e9bdf0e` #1223 | Reconcile uncertain legacy Midden reports on request. | I: exact commit/label read for uncertain v1 receipt before probing or another POST. |
| `a6ac31b5` #1224 | Retry known pre-push read failures in supervised catch-up. | C: retry on known read deferral, not ambiguous publication. |
| `a9d18577` #1212 | Move review scheduling and collection to the reactor pin. | R: pinned wake, scheduling, collection and held-result choices. |
| `9202e5b5` #1232 | Retry transient pre-push reads in direct integration replay. | **Not landed** on that path: trunk `HostAutoRebase._replay_read` is a pass-through. C's `TaskCatchUp` retry and G's uncached indeterminate Git are separate. |
| `69c7c60e` #1227 | Pin post-rerun and mender follow-up effects and replay. | M: three execution entries, frozen fallback, attributed CI/one-rerun reservation remain host constraints. |
| `bd5f4aca` #1207 | Pin owner repair lifecycle, routing, arbitration and circuit behavior. | O: mixed-pin arbitration, leases, circuit/pickup behavior, ordered effect replay. |
| `aea9ddba` #1235 | Bind mender effects to observed pull and head. | M: exact-head execution and host proof of changed open head before recording an update. |
| `90415f1b` #1234 | Record/replay reactor decisions with frozen legacy behavior. | R: receipt phases and compatibility projector for old applied pins. |
| `01e44e85` #1236 | Preserve queued repair delivery through upgrades and replay pickup. | O: legacy route fallback, effectless `pending_validation` recovery, wait/refusal and send intent vs host outcome. |
| `aa25ee15` #1237 | Pin review observations and admission. | R: scope, observe, admission and ordered sweep evidence; old turn schemas kept separately. |
| `f5820258` #1238 | Shipped review log and quiet-period counterfactual. | **Partial**, T/R/D: host quiet-period tests and individual policy witnesses; `test_review_log.py`, quiet-period counterfactual and scenario fixtures remain historical. |
| `bb6a4fac` #1239 | Journal reactor refusals and check fresh consent from conflict pickup's selecting pin. | **Partial**, R/O: refusal and owner-repair pickup replay landed; exact `ReplaySweep` selecting-pin consent and pickup trace did not (R1). |
| `55bceab7` #1241 | Pin sweep read/effect order and reauthorize queued native grants. | R: bounded sweep effects, fresh grant checks, replay of ordered probes; the `_before_review` callback retains Python replay judgment. |
| `01bef4c5` #1240 | Pin critic/panel publication and ambiguous verdict recovery. | R: publication plan, live identity/finding checks and recovery from exact-head write receipt; L handles causal continuation. |
| `b434ef19` #1242 | Start panel deadline only for selected offer and use receipt time. | R: `test_unselected_required_lens_has_no_deadline_until_selected` and deferred delivery case. |
| `20193fc4` #1247 | Pin acceptance, readiness and both review-driven landing paths. | L: working/protected continuation with named-check selection, exact-head/CI/hold/grant fences and status acknowledgment. Supervisor follow's separate working-branch merge is not this continuation. |
| `bc428dc6` #1253 | Replay publication and conflict pickup, plus native reviews, draft/scope/clock and absent CI. | **Partial**, R/L/O: causal replay, recorded grant scope and owner pickup landed. Exact historical expiry/re-entry, null/pending-CI timer and selection-pin conflict histories were not ported in full (R2/R3). |
| `30453591` #1254 | Terminal cleanup after reopen/reassign; full #1192/#1182 slot-reuse witnesses. | **Partial**, F: external-merge-after-close/reassign and independent-owner cleanup tests; the combined museum histories and one-squash/slot-reuse assertions are historical (R2). |
| `e5352272` #1251 | Delivery log covering stacking, conflict, veto and hold histories. | **Partial**, F/L/O/D: component host and replay witnesses, plus historical matrix references; `test_delivery_log.py` and its counterfactual fixture are not installed tests. |
| `df008f66` #1256 | Honor applied readiness at landing, and stop replay after a changed publication/evidence prefix. | L: applied check selection and frozen selector, effect allowlist and no candidate access to findings after it stops publication. |
| `41742403` #1258 | Contact Light audit, proposal patch and operational matrix. | D: original pins, 24 cases, and byte-identical fenced scratch diff; separate trunk call sites and residuals. |

## #1259 lineage

All three revisions have behavior-level equivalents in **L**; this does not assert identical receipt schema or a merge of #1259. Current entry points are [continuation binding](../src/firestorm/watch/review_continuation.py), [selection replay](../src/firestorm/bundles/replay.py), and [delivery replay](../src/firestorm/bundles/continuation_replay.py).

| Source commit | Substantive delta | Trunk proof within L |
| --- | --- | --- |
| `a1cfa246` | Reuse the bound verdict selector in readiness and fresh working-branch landing; use frozen `review_verdicts_v1.star` for old pins. Apply candidate admission to witnessed offers. | Digest-checked fallback and selector receipt; `test_shipped_readiness_does_not_read_the_running_turn_definition` covers current and legacy bindings, and `test_integration_obeys_applied_check_selection` covers fresh named checks. `test_shadow_selection_uses_candidate_offers` witnesses admission-only removal, not creation of offers. |
| `921d615f` | Do not reuse recorded admission inputs after a different upstream scope, observation, turn, or handoff policy. | `_check_selection_turns` and `_review_selection` require compatible witnessed sweep/turns and handoff; the multi-PR candidate-offer test varies scope, observation and turn. A changed or refused prefix reports unavailable, not a replayed admission or a write. |
| `0d0b9557` | Close the acceptance override hole: the ordinary turn can remain identical while verdict selection suppresses the acceptance turn that produced `intake.previous`. | `_check_selection_continuation` checks verdict selection, `acceptance_turn`, readiness and landing before admission; `test_shadow_queue_cannot_reuse_acceptance_after_changed_policy` covers changed/refused decisions. `test_verdict_origin_landing_requires_the_pinned_selector` and `test_post_verdict_failed_status_does_not_authorize_merge` keep native approval and status acknowledgments distinct. |

## Residuals and limits of the receipts

1. **R1 — direct review-side integration replay, not supervised catch-up.** On trunk the pinned sweep may request the `before_review` effect, but [`Reviewing._before_review`](../src/firestorm/watch/review.py) still selects the direct replay via `HostAutoRebase`, decides when to look up approval, and selects conflict/blocker routing. There is no `watch/review_replay.py` or bound `defs/auto_rebase.star`. [`HostAutoRebase`](../src/firestorm/watch/rebase.py) retains Git, ref, patch-proof, hold and lease safeguards; that does not provide the old prepare/reauthorize/route pin, final selected CI/review evidence recheck, selecting-pin receipt at pickup, or retry semantics of #1204/#1210/#1239/#1232. The older `ApprovalHandoff`/projection and alternate-pin direct replay tests are not trunk evidence. The successful evidence is narrower: **G** answers the exact-pair Git finding from review 50822 (behind-clean zero offers, conflict one, indeterminate retries); **F/C** cover managed restack and prime-owned catch-up; **O** checks fresh conflict consent on owner pickup. None establishes equivalence for the missing direct replay policy.
2. **R2 — combined history and slot witnesses.** T delivers the production-backed wind tunnel, not the full historical museum. The `testing/scenarios` review, recovery and delivery logs, fixtures and time/quiet-boundary counterfactuals are not compiled on trunk. F verifies external close/reassignment/merge cleanup, G/O verify individual conflict/refusal/offer cases, and L proves readiness refusals. No protected-trunk receipt was found for the two intact #1254 end-to-end fixtures (`test_museum_1192_conflict_recovery_reuses_the_host_slot` and `test_museum_1182_veto_allows_one_squash_then_reuses_the_host_slot`) or for `test_external_terminal_receipt_releases_only_its_task_and_activation` as written. Historical review [50724](https://git.tirefireind.us/arrdem/source/pulls/1202#issuecomment-50724) also reported the delivery log's terminal effect expectation; F's host case is not a rerun of that log. The equivalent host working-branch override test still exists; it does not cover scope aging.
3. **R3 — partial operational matrix.** The historical #1253 tests for the exact null/pending-CI timer sweep and 24-hour expiry/same-head re-entry are not in the audited tree. R/L have individual pending-CI, grant and scope checks, not the combined histories. Keep cases 19 and 23 partial (`plan#641`); G covers case 08, not the full three-valued Forgejo/Git disagreement of case 15. The [24-case handoff](contact-light-policy-handoff.md#required-pr-state-matrix) separates historic replay from landed evidence and retains the follow-ups for deterministic faults, effective minion attachment, actor liveness, boundary witnesses, effect journal, delivery observations and attention. No live Contact Light or Midden evidence was collected here. No deployment, actual attachment, complete journal, exactly-once delivery, or live closure is implied by static comparison, a test double, or repository CI.

## Reproduce the comparison

Use a trunk checkout containing `d1b6d30205`; no historical worktree is required:

```sh
repo=https://git.tirefireind.us/arrdem/source.git
trunk=d1b6d302055cefb8a926e26c53af722a00342fc7
git fetch --no-tags "$repo" \
  refs/pull/1202/head:refs/reconcile/1202 \
  refs/pull/1259/head:refs/reconcile/1259
git rev-parse refs/reconcile/1202 refs/reconcile/1259  # compare to pinned SHAs above
base=$(git merge-base "$trunk" refs/reconcile/1202)
git log --reverse --oneline "$base"..refs/reconcile/1202
git log --reverse --oneline refs/reconcile/1202..refs/reconcile/1259
git diff --name-status "$base" refs/reconcile/1259
```

For each receipt, read `fj api repos/arrdem/source/pulls/<pr>`, `/pulls/<pr>/reviews`, and `/commits/<exact-head>/status` under that repository API path. Fetch that PR's `refs/pull/<pr>/head` the same way (check the pinned SHA), then verify `git merge-base --is-ancestor "$landed" "$trunk"` and `test "$(git merge-tree --write-tree "$landed^" "$head")" = "$(git rev-parse "$landed^{tree}")"`. Use the external review ID and the two repository CI contexts, not the mutable `firestorm/ready` or `firestorm/review` projections. This audit makes no changes to either historical PR or its branch.
