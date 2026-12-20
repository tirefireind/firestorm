# Shadow replay and safe forks

## $0 policy replay

Firestorm keeps the deterministic `facts` and `prior_state` inputs to recorded
Starlark turn decisions in `dispatch.sqlite3`, beside the decision-chart trace.
Dispatcher maintenance expires inputs 30 days after their last observation.
Consecutive equal inputs and outcomes in a decision stream count as one replay
sample; `--since` includes the run if its last observation is in the window.
Timestamped review delivery receipts remain separate. See
[dispatch maintenance](dispatch-maintenance.md) for offline retention and compaction.
Mapping insertion order is part of the Starlark input and is preserved in
version-2 snapshots, including nested mappings. Older traces without snapshots
cannot be reconstructed or replayed. Version-1 snapshots sorted mapping keys and
cannot faithfully recover that order; replay counts them as `unavailable`, with
sample reasons, rather than reporting potentially false behavioral differences.

Before applying a policy change, compile and replay a candidate Stormfile:

```sh
firestorm-bundle replay ./Stormfile --instance /path/to/instance --since 24h
```

Replay restores packed review clocks to their exact values at observation time. A
clock-only change is a distinct replay sample, even if the recorded outcome did
not change; a candidate may make a different decision at the later age.

For a project Stormfile using `storm.current_repo()`, select its registered project:

```sh
firestorm-bundle replay ./Stormfile --instance /path/to/instance --project owner/repo --since 24h
```

This uses the same repository binding as reconciliation, read from the registered
checkout without fetching, installing a bundle, resolving secrets, or writing either
database. Unknown/unreadable projects are errors, not a fallback to another repo.
The default project registry is `<instance>/state.sqlite3`, matching the standard
Firestorm setup. `--web-state` selects a non-default project registry database if
needed; the HTTP endpoint uses its configured database path.

`72h` and other supported duration windows select a different history interval.
The candidate is compiled in memory; it is **not** installed or applied. Replay
runs the candidate turn machines on recorded observations, not on current forge
state. It does not call a model, contact a forge, or execute emitted actions.
Inputs include the recorded effective policy and prior state: replay compares
candidate machine code on those exact inputs, without substituting candidate
attribute tunables or evolving a counterfactual state between observations.
It is a policy comparison, not a simulation of the consequences of those actions. An older copy of `dispatch.sqlite3` with recorded inputs can be replayed read-only without upgrading it; pre-run copies count individual observations instead of retained runs.

Observations record their originating target and decision slot (normally `turn`).
For template-instantiated storms, they also record `invoked_from`: the declared
prime template name, independent of the runtime job ID. Replay binds to that
template's slot, and reports both runtime `watch_id` and structural `target`.
Observations also record `target_scope`: the declared `[forge, repository]` pair,
with trailing forge slashes normalized, or explicit `null` for a global template.
This is captured before project binding fills a global template's effective repo.
Replay requires an exact scope, target and slot match: another repository's
same-named template is `unmatched`, never evaluated using the candidate's policy.
Global scope is not a wildcard for repo-scoped observations, nor vice versa.
Older snapshots lacking declared scope are `unavailable` because scope cannot be
recovered safely from current bindings. With known scope but missing template
provenance, a job ID absent from the candidate remains `unmatched`, not guessed.
Replay selects the candidate slot even if its machine symbol was renamed;
prime turn slots resolve through the same task-minion reference as the live adapter.
In the `catch_up` slot, the export `catch_up_v2` selects the phased `Topic`
protocol whether pinned as a rule graph or an older machine. An observation
whose protocol differs from the candidate's (phased vs. pre-phased) is
`unavailable`, not a policy outcome. Replay leaves that history intact and keeps
evaluating compatible observations in the same window.
It never borrows a same-named machine from a different target. If a binding cannot
be established, the observation is `unmatched`, not `unchanged`. Candidate turn
results must satisfy the shared live-adapter contract: string `turn` and `reason`,
and boolean `dispatch`. A generic `step.reject` is an error, not a suppression.

Live review and mend sweeps record pre-dispatch scope checks with `phase="scope"`,
including checks that pass with `action="observe"`. Replay evaluates those exact
gate inputs separately from downstream turn inputs. A candidate closing a previously
passing gate reports `newly_suppressed`, even if the downstream turn is unchanged.
A candidate opening a previously closed gate is `unavailable`, with a reason that
downstream inputs were never collected; replay does not infer a dispatch or contact
the forge to fill them in. Older turn-only history cannot reconstruct missing scope
checks, and an unchanged turn alone is not proof that an unrecorded gate is unchanged.

The JSON report groups decisions into `unchanged`, `newly_dispatched`,
`newly_suppressed`, and `outcome_changed`, with counts and representative entity
keys and reasons. Behavioral differences are review evidence, not an automatic
pass/fail judgement: they do not cause a nonzero CLI exit. Invalid candidates or
inputs do.

The director-facing HTTP equivalent is:

```http
POST /api/bundles/replay
Content-Type: application/json

{"stormfile":"/path/to/candidate/Stormfile","since":"24h","project":"owner/repo"}
```

The path is local to the Firestorm server, like other director-managed project
paths. Omit `project` for a standalone/global Stormfile. Successful requests return `{"ok":true,"report":{...}}`; invalid
requests/candidates return HTTP 400. No live bundle pointers are changed.

## Fork into chat

Conversation and storm pages provide **Fork into chat**, with an optional event
sequence cutoff. The API accepts an empty body or a JSON object:

```http
POST /api/conversations/{id}/fork
POST /api/jobs/{id}/fork
Content-Type: application/json

{"at_seq":123}
```

A successful response is HTTP 201 and includes `conversation_id`, `job_id`, and
`url`. The fork is always a new, detached interactive **implementer** chat. It is
never a running autonomous storm, never attached to the parent's storm, and does
not inherit permission to race the parent's PR workflow. The parent continues
unchanged. HTTP fork workers own separate SQLite connections, so concurrent live
journal ingestion cannot commit, roll back, or observe a partially published fork.

**Text-only conversations cannot be forked** (HTTP 409). Their saved transcripts
can contain untrusted review text, and forks resume transcripts in a tool-enabled
chat. The console disables the action for these conversations.

**Nested forks are currently unavailable** (HTTP 409). A fork's Git configuration
and object store are agent-writable; even object resolution can trigger a configured
fetch on the host. Forking a fork is rejected before any Git or artifact staging,
including for forks promoted by an older version. The console disables that action.
Fork controls and notices use persisted fork metadata, not ordinary `parent_job_id`
spawn relationships: spawned chats retain promotion and fork controls, and spawned
storms can still be forked.
It can be re-enabled only once Git snapshot operations have an isolated boundary
without host credentials.

Forks default to **non-Apex** authority and cannot inspect the parent's live session
or revise another flowset. They are **local-only writers**: they can edit, build,
test, and commit on their independent branch, but receive no shared author token,
runner secrets, actor secret environment, or host Git credential configuration.
Embedded HTTPS origin/API URL credentials are removed. This restriction is enforced
from persisted fork provenance at every launch/resume, not from mutable actor options.
Resuming a fork leaves its local checkout intact without host-side fetch/checkout
callbacks. Its sandbox must use the fork's own independent Git store; rewriting a
`.git` pointer cannot acquire a writable mount of the parent store. Host control
requests cannot act as a remote writer on the fork's behalf. Runner cleanup preserves
the fork's checkout, including uncommitted edits, for the next resume. Idle hibernation
and terminal workspace collection currently skip persisted forks: their host-side Git
inspection/restore paths are not safe for an actor-controlled Git store, and a fork's
sole checkout cannot be reconstructed by a remote fetch. Ordinary chat/storm lifecycle
behavior is unchanged. Promotion is rejected until autonomous Git operations can run without trusting agent-written
Git configuration on the dispatcher host. Already-promoted local-only forks also
fail closed before autonomous tasks run; take them back into chat to continue.
Publishing from a fork is intentionally unavailable until a separately scoped
branch/PR credential capability exists; creating a local branch does not by itself
restrict a forge token's permissions.

The fork has its own Git branch, Pi JSONL transcript (with a new Pi session ID and
working-directory header), and copy of the parent's persistent ledger directory.
`parent_job_id` and `forked_from_seq` record its lineage. Branch creation never
checks out, resets, or pushes the parent's branch. An explicit `at_seq` cuts the transcript at that persisted console-event
sequence, not at a JSONL line number. When a historical Git checkpoint is
available, the fork can use that commit; otherwise it branches from parent HEAD.
The Git checkout and retained store follow the selected head's recorded launch cwd,
not the owner's current chat/storm mode. Promoted storms can use `storm/head` and
`storm/repo.git` while the original chat clone remains intact. A checkpoint resolves
in the store of the head that recorded it. Legacy first activations can use their Pi
session header; resumed heads require recorded launch provenance because that header
may still name a previous checkout. Missing or unsafe provenance fails closed rather
than falling back to another clone.

Worktree-only cleanup retains the final committed HEAD under `refs/firestorm/saved-head`
before removing the ordinary parent's worktree, so closed chats and completed
storms remain forkable without a restart while that Git store is retained. Explicit
checkpoints resolve directly from the retained Git store even when the live checkout
is gone. Terminal workspace collection can also remove an ordinary parent's Git store;
without the recorded commit history, forking fails closed rather than restarting the
parent or substituting trunk or the mirror's default HEAD.
Graph-backed storms use their saved workflow's launch settings through the same
read-only configuration fallback as ordinary job inspection; no parent import or
configuration mutation is required.
A transcript cutoff does not reconstruct uncommitted historical working-tree
changes. Ledger copying is a snapshot of current ledger files, not a historical
ledger replay. Invalid or unavailable cutoffs are rejected without changing the
parent. The source must have a recorded head transcript; a chat that has never
started cannot yet be forked. Cutoffs with outstanding tool calls or ambiguous
transcript mappings are rejected; choose a settled event instead. For compact
runner receipts, a tool-end receipt alone does not verify the native result. A
cutoff after an unfenced turn or tool event is rejected rather than silently
rewound to the previous turn's byte boundary. Redacted image prompts are matched
against the complete Pi message after applying the same image redaction to a
fingerprint; image bytes stay out of the console journal. Successful
compaction events map to their persisted compaction entries, including the summary.
Unavailable or ambiguous compaction mappings are rejected rather than silently
restoring the preceding pre-compaction context. The response
includes `branch_source` (`parent_head` or `checkpoint`) and `commit_sha` so the
chosen Git starting point is inspectable.
