# One-time review of the r207 hibernated helper backlog

This is a separate operator task, not a migration or a deployment step. The read-only snapshot at 2026-12-17 03:42 UTC had 27 hibernated session rows, but only 20 open conversations with a hibernated head. Eighteen of those were Barbatos children. Those 18 had `agent_settled` events and no pending agent wake, open consultation, or registered PR ownership in the snapshot. That narrows the inventory, not the list to close: ordinary turns settle, and helpers can push branches or open PRs without registering them.

1. **Refresh a dry-run list.** Select open conversations by their current head, not historical hibernated rows. Record the conversation, parent, current session ID, and assignment. Leave unrelated chats out. Do not write completion receipts for old sessions.
2. **Review each assignment and its transcript.** Record the specific completion evidence (for example, the delivered audit or validation result) and who verified it. Look for follow-ups, handoffs, later user input, and work left in progress. Search the forge by actual branch and PR, not only Firestorm ownership. Check the workspace for staged, unstaged, untracked or ignored work, detached/conflicted Git state, and unpublished commits or refs. Leave any ambiguous conversation open. Save or publish work with its owner before considering it for close.
3. **Retire only explicitly selected IDs, one at a time, from the starting Apex.** Use `firestorm_supervise` with `action=retire_legacy_helper` and only `job`, or the repository-scoped external Apex MCP tool `retire_legacy_helper` with only `conversation_id` for a read-only dry run. It shows the assignment, current `head`, `event` cursor and any blockers; an empty blocker list is **not** proof of completion. Review the transcript through that cursor. Only after independently verifying the deliverable and checking the forge and workspace, pass the same ID with `expected_head`, `expected_event` and `evidence`. In the evidence, cite the reviewed artifact or independently validated result and record the forge and workspace checks. Do not cite settling, elapsed time, the helper's own assertion, or the absence of registered PRs as completion evidence.

   The guarded path requires a fully replayed hibernation exit, or a live runner that can verify it is idle and fully replayed. It rechecks the selected head, transcript and pending work under the admission locks. It records `conversation_legacy_retired` and marks the conversation `done`; it never writes a finish receipt, changes the job to `stopped` or `archived`, resets Git, or prunes the workspace. `Reopen` remains available. As with an auto-closed workspace, a later explicit archive is a separate action that can enable GC. The command checks Firestorm's recorded PRs and repairs, not unregistered forge work or unpublished Git refs: if those checks cannot be completed, keep the helper open. See the [read-only follow-up inventory](legacy-helper-inventory.md).

4. **Verify and record the outcome.** Confirm the conversation is done, its transcript is still readable, and its workspace, branches and PRs are retained. Record skipped IDs and why; if new input or a different head appeared, let the conversation continue.

No live closures or other cleanup were performed as part of the bounded-helper change.

## An open consultation does not need a resident runner

An idle conversation can park while a question awaits the director, or after a free-text reply has
started a discussion. Parking does not change the consultation's state or close the conversation.
An answer queued during or after parking wakes that conversation's head, which reopens the same Pi
session. Once a runner has claimed the reply, an in-flight or ambiguous send stays bound to that
runner; it cannot be replayed to a replacement. Close still checks pending work across the whole job.

Dismissing the bell notification only marks it read. Ignoring a question is an owner response and
is delivered to the agent. If a question no longer needs a decision, the asker can use
`firestorm_withdraw_consultation`; the director can use `conversation_steer` with
`action=consultation_withdraw` (put the reason in `message`). Both require the question ID, the
observed revision, and a reason. Withdrawal records `superseded` without sending a reply or waking
the conversation. It can cancel a queued reply, but it refuses to discard a send in flight.
