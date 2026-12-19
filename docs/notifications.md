# Owner notifications

Firestorm stores one in-app notification for each agent question revision before returning the consultation ID to Pi. A substantive agent follow-up creates a new revision and notification. The visible inbox includes only the current revision while it awaits the owner; earlier unread records remain in SQLite for audit but stop asking for attention after a reply or decision. The dispatcher also stores one incident per observed Pi assistant error journal sequence, and one when a previously running or waiting runner is confirmed absent or dead in tmux. Each incident links to the owner's session view. Every console page subscribes to `/ws/notifications` and receives the current inbox from SQLite. The browser reconnects after a web restart; the tab title shows the current attention count. Marking an item read changes only its owner read state, not the consultation decision, incident, or delivery history. Pi error text stays in the full owner journal and never enters the bounded dispatcher summary or notification payload.

An agent can also call `firestorm_notify(title, body, severity="info")` using `info`, `warning`, or `error`. It records an inbox item and an `agent_notification` event and returns the notification ID without parking the agent or creating a consultation. These messages are in-app only; use `firestorm_consult` for a decision.

## Pull request wakes

Once a conversation opens or registers its PR with Firestorm, it can settle without setting a polling timer. The review watch observes failing checks on the current head, review findings, verified merge conflicts, and terminal PR status. A CI failure or terminal notice is queued at most once per repository, PR, head and event kind. Under the default review policy, passing checks do not wake the owner. When all of an ordinary implementer's PRs are terminal, Firestorm closes the idle conversation with a durable completion record; bounded helpers receive a terminal notice and finish their assignment explicitly. Timers for unrelated work are unchanged.

## Scheduled wakes

`firestorm_wake_in(seconds, reason, key?)` records a self-wake in SQLite and returns its ID, key, and UTC due time. Delays are clamped to 10 seconds–24 hours. Reusing a key in the same job replaces the pending wake; `firestorm_cancel_wake(key)` accepts either the key or the returned ID. A replacement has its own ID, so cancelling an old ID does not cancel the replacement.

On or after the due time, dispatch queues `[Scheduled wake] <reason>` through the runner's durable message outbox and records an `agent_wake_fired` event in the same transaction. A settled head gets a new turn; if the head needs a runner, it goes through normal scheduler admission. A paused job retains its timers; End chat, Stop, and Archive cancel them. Timers do not resurrect completed worker assignments. The runner uses the same command ID on retries. After the old runner stops accepting commands, a queued wake or a claim with no command intent in its journal can follow the agent to a replacement runner. If the journal cannot show whether Pi received a claimed wake, Firestorm does not replay it; it posts a warning in the bell and `/events` instead. Scheduled notices are never treated as director instructions.

The conversation's **Waiting on…** panel shows pending timers, live child work, unanswered consultations, and registered watches such as review repair. The same snapshot is available at `GET /api/conversations/{id}/wakes`. The panel hides when there are no waits. Child work uses the same parent link as the sidebar, falling back to the recorded starter for older conversations without a parent link.

## External webhook

An optional external JSON webhook is delivered by the dispatcher. To enable it, add this top-level field to the dispatch JSON and restart only the dispatch service:

```json
"notification_webhook": {
  "url": "https://your-notification-receiver.example/firestorm",
  "console_url": "http://127.0.0.1:8765"
}
```

`web_state` must also be configured. The destination is an operator choice; no external request is made without it. The dispatcher considers current `awaiting_owner` question revisions and recorded owner incidents from its configured campaigns. A question body contains `type: agent_question`, `notification_id`, `consultation_id`, `revision`, `job_id`, `title`, `question`, and the absolute consultation `url`. An incident body contains `type: agent_incident`, `notification_id`, `incident_id`, `kind`, `job_id`, `session_id`, a short title, and the absolute session `url`; it never includes raw model error or transcript text. The `Idempotency-Key` header equals `notification_id`. Redirects are refused so a receiver cannot forward a payload to another endpoint.

The payload is saved before HTTP delivery. A 2xx response marks it delivered; a network error or non-2xx response schedules an exponential retry, beginning at 30 seconds and capped at one hour. At most four requests run concurrently per dispatch tick, each with a five-second timeout. A dispatcher restart resumes the saved payload and ID. If the receiver accepted a request but Firestorm stopped before recording that acknowledgment, the receiver may see the same ID again; it should deduplicate on `Idempotency-Key`. A superseded question revision is not sent on a later retry. Changing the destination creates a new channel identity for currently open questions; old pending rows remain in the history but are not sent to the new destination.

External delivery is distinct from owner read state and consultation decisions. A successful webhook call does not mark an item read, and an owner reply is still required to resolve a question. A substantive agent follow-up that calls `consult` is a new question revision and receives its own webhook payload; an earlier unsent retry is superseded. Model errors, confirmed runner loss, and an initial Pi prompt that did not start each produce a deduplicated incident payload. Reading an incident in the console does not cancel external delivery. The destination is still opt-in, and the live prototype has no configured webhook.

The incident regression fails its first delivery, reopens web SQLite as a restarted dispatcher, and verifies the retry has the same payload and idempotency key while owner read state stays independent. All 16 Firestorm test targets passed. The code was staged as `pilot-20261111-0845` and reloaded through the online restart verifier: web/dispatch PIDs 1628116/1628134 became 1653095/1653112 while runner/Pi PIDs 516052/517854, six sessions, PR1089 cursor 2727, HTTP, both SQLite checks, and the paused ledger hash remained stable. No webhook destination was configured in the live instance.
