# Directed actor mailboxes

Firestorm's dispatch host owns durable, directed messages in `dispatch.sqlite3`.
Sending is a deterministic host operation, not a runner RPC and not an LLM turn.
There is no broadcast delivery. The console and Lookout are read-only consumers of
this state; the dispatch process remains its sole writer.

## Delivery contract

`send_storm_message` now produces an `actor_message`, rather than a transient
supervisor event or a console `session_message`. The addressed stream is the target
job's primary actor; an explicit `session_id` pins a particular runner in that job.
An unqualified target with several eligible runners is never broadcast to.

The host result includes `id`, `correlation_id`, `status`, and `duplicate`:

- `queued`: target active depth is below `max_queue_depth` (default **16**).
- `backpressured`: accepted durably, parked in the host until target headroom is
  available. This does **not** hold a Pi turn open or wait on the recipient.
- Only exhausting the sender's `max_outbound_parked` allowance (default **16**)
  refuses a send for capacity. Validation and capability violations still refuse
  invalid envelopes. Sending to a different target with available headroom remains
  possible even when the sender's parked allowance is full.

Both caps are positive integers. Active depth includes queued, delivered, and
acknowledged messages until settlement. FIFO uses original `queued_at`, with
SQLite insertion order as the tie breaker; fresh sends cannot bypass parked work.
Promotion preserves the original TTL and writes `backpressure_wait_s` onto the
message itself. Expiration and rejection also close the recorded parked interval.

The lifecycle is:

```
backpressured -> queued -> delivered -> acknowledged -> settled
       |           |           |             |
       +-----------+-----------+             +-> rejected
                   |           +-> rejected
                   +-> rejected
                   |
                   +-> dead_lettered (any unacknowledged state)
```

`delivered` means the host durably bound the message to a runner and attempted its
RPC. A durable, **accepted `command_result`** from the runner journal acknowledges
it; an input-intent record alone or an uncertain RPC does not. A subsequent
non-aborted settled turn closes inputs observed before that turn ended. A turn
that finishes before its RPC acceptance is journaled is also reconciled correctly.

Retries use the same message ID as the runner command ID, including after a host
restart. An uncertain delivery is never rebound to a replacement runner: an input that
might have been admitted must not execute twice. A definitive unsupported-operation
refusal is different: it proves that no input was admitted. The host records that
proof, removes only the tentative binding, and leaves the original message queued
with its unchanged TTL. An unqualified message can then reach a compatible
replacement; an explicit caller-supplied session address is never rewritten.
Known-incompatible resident incarnations are not repeatedly retried. The host reads runner journals directly (even while the console is down) and
replays acknowledgements **before** applying current-time expiration, so an
on-time ack survives a dispatcher outage. Durable byte cursors resume at complete
records; partial journal lines are retried rather than skipped.

`ttl_seconds` defaults to **3600**, measured from the original send, including
parked time. The absolute deadline also travels to the runner: it is checked after
compaction and again under the Pi writer lock before new work is admitted. A
socket timeout cannot leave a handler that later starts expired work. Already
accepted command IDs replay their durable result even after the deadline. Older
resident runners fail closed on the deadline-aware mailbox operation rather than
silently falling back to unbounded delivery. Suspension remains retryable on the
same incarnation, not a terminal rejection.

Unacknowledged messages expire into `dead_lettered`, with a reason.
Acknowledged messages do not expire while processing. A definitive runner exit
or archived delivery session rejects unfinished acknowledged inputs and releases
headroom without resending them. Terminal rows are retained for inspection and
correlation history.

## Mixed-version rollout: durable waiting

The rollout contract permits existing resident runners to remain on their original
binaries. Mailbox activation does **not** require live-runner rotation, a session
fork, or immediate delivery to an incompatible resident. An accepted send is a
durable queueing acknowledgement, not a promise that the current binary can
receive it immediately.

If a resident definitively refuses the deadline-aware operation, the host records
the refusal and leaves the message queued with its **original deadline and normal
capacity limits**. An unqualified message may reach a compatible replacement that
appears through the normal actor lifecycle before that deadline. The host neither
rotates the live resident nor rewrites a caller-pinned session address. If no
compatible recipient becomes available, normal TTL dead-lettering and sender-first
failure recovery apply; the TTL is never extended by retries or protocol refusal.

There is no fallback to legacy delivery that drops the deadline. A genuinely
uncertain attempt remains pinned to its original incarnation, because it may
already have admitted the input; only definitive non-admission proof releases a
tentative binding. Refusal evidence remains persisted and inspectable.

## Failure recovery

The host first enqueues one idempotent `escalation` message to a live sender,
including the failed message's ID and reason. A paused sender still receives a
durable recovery notice rather than an immediate human question. Host-generated
failure notices have narrowly scoped authority to return across a one-way edge
and are not charged to an actor's outbound allowance.

If the sender is absent/failed, or its recovery notice is itself rejected or
expires, the host creates an idempotent human consultation for the original
message. The consultation remains possible without a live runner. It records the
message as evidence and raises the existing owner notification. The standalone
incident page accepts an owner acknowledgement, free-text answer, or dismissal;
these are host-owned decisions that release the incident's hold without a runner
reply outbox or an automatic resend. Failure notices never recursively generate
more failure notices. Notice creation and the original handled marker commit
atomically, and recovery reuses any already-persisted notice envelope.

## Declaring directed topology

Actor bundles optionally declare explicit peer names and queue limits:

```python
planner = actor_bundle(
    name = "planner", role = "supervisor", model = ModelRef("provider/model"),
    template = PromptRef("planner.md.j2"),
    accepts = [], send_to = ["worker"],
    max_queue_depth = 16, max_outbound_parked = 16,
)
worker = actor_bundle(
    name = "worker", role = "implementer", model = ModelRef("provider/model"),
    template = PromptRef("worker.md.j2"),
    accepts = ["planner"], send_to = [],
)
```

Both actors must be present in applied flow attributes. Bundle compilation checks
unknown names, duplicate/wildcard edges, conflicting declarations, and reciprocal
consent: each `send_to` needs matching `accepts`, and vice versa. Reusing an identical
actor bundle in several flows is valid. Explicitly empty lists deny that direction.
Declared edges and the primary actor's caps are resolved from trusted authority
before send acceptance, even for create-then-send within one sweep, and checked
again by the host before delivery. Missing policy is distinct from a bound legacy
actor: unbound mail remains parked until both endpoints have authority. Unqualified
mail is only delivered to the bound primary role, never to an unrelated lone worker. Existing Apex cross-storm authority is retained for
legacy declarations that omit topology; this does not grant new tools or authority
to other actors. Structural declarations still come only from trusted bundles.

`send_storm_message` accepts optional `message_id`, `kind` (`request`, `notice`,
`reply`, `escalation`), `correlation_id`, `parent_msg_id`, and `ttl_seconds`.
Normally the host derives a stable, bounded message ID from the durable action ID.
Explicit IDs are limited to the runner protocol's 128 characters; recovery notice
IDs are stable hashes so even a maximum-length original ID remains deliverable. A child
inherits its parent's correlation and must originate from that parent's recipient.
Reusing an ID with different content is refused. Delivery includes a structured
envelope in the actor's input, so it can name the message when replying.

## Bottleneck observability

`firestorm_look`'s `storm` and `overview` results include `mailbox`. The job page
(`/jobs/<id>`) shows queue/parked depths, actor cycle breakdowns, and correlation
critical paths. The same read-only data is available at
`/api/jobs/<id>/mailbox`. Older dispatch databases without mailbox tables yield no
snapshot rather than causing the console to migrate or fail. Protocol refusals
are persisted and exposed in snapshots; queued recipients waiting on incompatible
residents are attributed to the `runner_protocol` bottleneck.

Cycle times partition observed actor wall time into **active_s**,
**waiting_provider_s**, **waiting_mailbox_s**, and **idle_s**. Runner events mark
provider waits and active work; parked outbound intervals count as mailbox wait
only when the actor is otherwise idle. Concurrent sessions and overlapping parked
messages do not double-count cycle time. Raw summed message backpressure time is
reported separately. Unobserved provider latency is not guessed from transcript
prose. Repeated activity events are compressed into durable phase transitions.

Critical paths follow persisted `parent_msg_id` edges within a `correlation_id`.
They report a message-ID sequence, its non-overlapping causal wall time, and the
recipient responsible for the most pre-acknowledgement wait. Overlapping parent
and child execution is not counted twice; unrelated gaps between sends are not
attributed to message processing.

All mailbox SQL, including schema and transactions, lives in `sql/mailbox.sql`
and is loaded with `aiosql`. No Python or Starlark constructs SQL strings.

## Validation

`//projects/firestorm:test_mailbox` exercises real dispatch SQLite with a controlled
clock and fake runner, including persistence/replay, ack/settle ordering, FIFO,
parked caps, TTL, sender-first recovery, consultation fallback, directed topology,
and cycle/critical-path projection. Console, Lookout, and existing cross-storm
integration tests cover the public host path. Run the full suite with:

```sh
bazel test //projects/firestorm/...
```
