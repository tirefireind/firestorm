-- Dispatch half of a watch: when it last swept, what it saw, and what it started.
-- name: migration_0001_watch_dispatch#
CREATE TABLE watch (
    id TEXT PRIMARY KEY,
    last_sweep_at TEXT,
    last_sweep_reason TEXT,
    last_error TEXT
);
-- When the watch first saw each head. The quiet period is anchored here, so a
-- comment does not postpone a review and a push does.
CREATE TABLE watch_head (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha)
);
-- One row per review activation. state: running, posted, held, stale,
-- no_verdict, failed.
CREATE TABLE watch_case (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    slot INTEGER NOT NULL,
    state TEXT NOT NULL,
    verdict TEXT,
    review_id INTEGER,
    review_url TEXT,
    detail TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT,
    UNIQUE (watch_id, pr, head_sha, attempt)
);
CREATE INDEX watch_case_running ON watch_case (watch_id)
WHERE state = 'running';
-- The latest sweep's reading of every open pull request: whose turn it is.
CREATE TABLE watch_observation (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    title TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    turn TEXT NOT NULL,
    reason TEXT NOT NULL,
    since TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr)
);

-- name: migration_0002_watch_packet#
-- What one review activation was launched with: the exact prompt, and the graph and
-- persona revisions that produced it, so a review can be traced to its configuration.
CREATE TABLE watch_packet (
    activation_id TEXT PRIMARY KEY,
    graph_revision INTEGER NOT NULL,
    persona_revision INTEGER NOT NULL,
    actor TEXT NOT NULL,
    prompt TEXT NOT NULL
);

-- name: migration_0003_mend#
-- One row per repair activation on a flake span. state: running, opened, no_fix,
-- failed, retired. `pr` is the pull request the repair became, once the forge confirms it.
CREATE TABLE mend_case (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    span INTEGER NOT NULL,
    label TEXT NOT NULL,
    branch TEXT NOT NULL,
    trunk_sha TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    slot INTEGER NOT NULL,
    state TEXT NOT NULL,
    pr INTEGER,
    pr_url TEXT,
    detail TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT,
    UNIQUE (watch_id, span, attempt)
);
CREATE INDEX mend_case_running ON mend_case (watch_id)
WHERE state = 'running';
-- The latest sweep's reading of every flake span in effect: whose turn it is.
CREATE TABLE mend_observation (
    watch_id TEXT NOT NULL,
    span INTEGER NOT NULL,
    label TEXT NOT NULL,
    open_sha TEXT NOT NULL,
    turn TEXT NOT NULL,
    reason TEXT NOT NULL,
    since TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, span)
);

-- name: migration_0004_mend_follow_up#
-- A follow-up answers an open repair pull request at one head. It continues the Pi
-- session of the repair that opened the pull request, named by `session_root`.
-- state adds: updated (it pushed), no_change (it pushed nothing).
ALTER TABLE mend_case ADD COLUMN kind TEXT NOT NULL DEFAULT 'repair';
ALTER TABLE mend_case ADD COLUMN head_sha TEXT NOT NULL DEFAULT '';
ALTER TABLE mend_case ADD COLUMN needs TEXT NOT NULL DEFAULT '';
ALTER TABLE mend_case ADD COLUMN session_root TEXT NOT NULL DEFAULT '';

-- name: migration_0005_scheduler#
-- The dispatcher's admission queue, as of its last tick, for the console to read.
CREATE TABLE scheduler_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    policy_revision INTEGER NOT NULL,
    fault TEXT,
    slots INTEGER NOT NULL,
    compute INTEGER NOT NULL,
    slots_used INTEGER NOT NULL,
    compute_used INTEGER NOT NULL,
    at TEXT NOT NULL
);
CREATE TABLE scheduler_request (
    position INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL,
    item TEXT NOT NULL,
    request_class TEXT NOT NULL,
    role TEXT NOT NULL,
    compute INTEGER NOT NULL,
    reason TEXT NOT NULL,
    held TEXT NOT NULL,
    waiting_since TEXT NOT NULL
);

-- name: migration_0006_chit_frontier#
-- The latest sweep's reading of chit's frontier: each ticket chit says is ready, held
-- or withheld by its charter, in chit's own order (`rank`), read at `tree_sha`.
CREATE TABLE ticket_observation (
    watch_id TEXT NOT NULL,
    ticket TEXT NOT NULL,
    rank INTEGER NOT NULL,
    title TEXT NOT NULL,
    milestone TEXT NOT NULL,
    kind TEXT NOT NULL,
    status TEXT NOT NULL,
    turn TEXT NOT NULL,
    reason TEXT NOT NULL,
    unblocks INTEGER NOT NULL,
    tree_sha TEXT NOT NULL,
    since TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, ticket)
);

-- name: migration_0007_supervisor#
-- A supervisor: its head's activations, the tasks it handed to implementers, the branches
-- it made, what it has been told and not yet heard, and the pull requests it follows.
CREATE TABLE supervisor_head (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    state TEXT NOT NULL,
    session_root TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE supervisor_task (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    title TEXT NOT NULL,
    brief TEXT NOT NULL,
    base TEXT NOT NULL,
    state TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    closed_at TEXT,
    PRIMARY KEY (watch_id, task)
);
CREATE TABLE supervisor_branch (
    watch_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    base TEXT NOT NULL,
    sha TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, branch)
);
CREATE TABLE supervisor_event (
    watch_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    at TEXT NOT NULL,
    "text" TEXT NOT NULL,
    delivered_at TEXT,
    PRIMARY KEY (watch_id, seq)
);
CREATE TABLE supervisor_pull (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    signature TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr)
);
CREATE TABLE supervisor_child (
    watch_id TEXT NOT NULL,
    child TEXT NOT NULL,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL,
    PRIMARY KEY (watch_id, child)
);

-- name: migration_0008_supervisor_task_pull#
-- A task may be handed an open pull request to finish instead of opening its own.
ALTER TABLE supervisor_task ADD COLUMN pr INTEGER;

-- name: migration_0009_rebase#
CREATE TABLE watch_rebase (
    watch_id TEXT NOT NULL,
    span INTEGER NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    activation_id TEXT UNIQUE,
    detail TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha, base_sha)
);

-- name: remember-rebase!
INSERT INTO watch_rebase (watch_id, span, pr, head_sha, base_sha, updated_at)
VALUES (:watch_id, :span, :pr, :head_sha, :base_sha, :updated_at)
ON CONFLICT (watch_id, pr, head_sha, base_sha) DO NOTHING;

-- name: rebase-at-head?
SELECT * FROM watch_rebase
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: pending-rebases
SELECT * FROM watch_rebase
WHERE watch_id = :watch_id AND state = 'pending'
ORDER BY updated_at, pr;

-- name: transfer-pending-rebase!
UPDATE watch_rebase SET span = :successor
WHERE watch_id = :watch_id AND span = :predecessor AND pr = :pr AND state = 'pending';

-- name: active-rebase?
SELECT 1 AS active
FROM watch_rebase
WHERE
    watch_id = :watch_id AND pr = :pr
    AND state IN ('pending', 'running')
LIMIT 1;  -- noqa: AM09

-- name: active-rebase-at-head?
SELECT 1 AS active FROM watch_rebase
WHERE
    watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha
    AND state IN ('pending', 'running')
LIMIT 1;  -- noqa: AM09

-- name: rebase-for-activation?
SELECT * FROM watch_rebase
WHERE activation_id = :activation_id;

-- name: finish-rebase!
UPDATE watch_rebase SET
    state = :state, detail = :detail, updated_at = :updated_at,
    activation_id = COALESCE(:activation_id, activation_id)
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: recent-rebases
SELECT * FROM watch_rebase
WHERE watch_id = :watch_id
ORDER BY updated_at DESC, pr ASC LIMIT :limit;

-- name: watch-row?
SELECT * FROM watch
WHERE id = :watch_id;

-- name: upsert-watch!
INSERT INTO watch (id) VALUES (:watch_id) ON CONFLICT (id) DO NOTHING;

-- name: project-watch-sweeps
SELECT id AS watch_id, last_sweep_at FROM watch
WHERE id IN (SELECT value FROM json_each(:jobs));

-- name: project-watch-turns
WITH watch_items AS (
    SELECT watch_id, 'PRs' AS item_kind, turn FROM watch_observation
    WHERE watch_id IN (SELECT value FROM json_each(:jobs))
    UNION ALL
    SELECT watch_id, 'spans' AS item_kind, turn FROM mend_observation
    WHERE watch_id IN (SELECT value FROM json_each(:jobs))
    UNION ALL
    SELECT watch_id, 'tickets' AS item_kind, turn FROM ticket_observation
    WHERE watch_id IN (SELECT value FROM json_each(:jobs))
    UNION ALL
    SELECT watch_id, 'tasks' AS item_kind, state AS turn FROM dispatch_task
    WHERE closed_at IS NULL AND watch_id IN (SELECT value FROM json_each(:jobs))
)
SELECT watch_id, item_kind, turn, COUNT(*) AS total FROM watch_items
GROUP BY watch_id, item_kind, turn
ORDER BY watch_id, item_kind, turn;

-- name: record-sweep!
UPDATE watch SET last_sweep_at = :at, last_sweep_reason = :reason, last_error = :error
WHERE id = :watch_id;

-- name: head-first-seen?
SELECT * FROM watch_head
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha;

-- name: insert-head!
INSERT INTO watch_head (watch_id, pr, head_sha, first_seen_at) VALUES (:watch_id, :pr, :head_sha, :first_seen_at)
ON CONFLICT (watch_id, pr, head_sha) DO NOTHING;

-- name: registered-watches
SELECT id FROM watch;

-- name: watches-needing-recovery
-- Running cases may precede console session registration. Conversely, a finished
-- case (even with an archived console session) can still own a runner's leases.
SELECT watch_id FROM watch_activation WHERE state = 'running'
UNION
SELECT e.watch_id FROM resource_event AS e
WHERE e.action = 'acquire' AND NOT EXISTS (
    SELECT 1 FROM resource_event AS r
    WHERE r.activation_id = e.activation_id AND r.kind = e.kind
        AND r.resource = e.resource AND r.action = 'release' AND r.seq > e.seq
);

-- name: running-cases
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND state = 'running'
ORDER BY started_at, activation_id;

-- name: cases-for-head
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha
ORDER BY attempt;

-- name: latest-review-case-at-head?
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha
ORDER BY attempt DESC LIMIT 1;

-- name: published-review-cases-at-head
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha
    AND review_id IS NOT NULL AND state IN ('posted', 'retired');

-- name: review-cases-for-publication
-- The review ID is forge-local. Match the URL too when both forge responses supplied it.
SELECT * FROM watch_case
WHERE
    pr = :pr AND head_sha = :head_sha AND review_id = :review_id
    AND (coalesce(review_url, '') = '' OR :review_url = '' OR review_url = :review_url)
    AND state IN ('posted', 'retired');

-- name: cases-for-pull
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND pr = :pr
ORDER BY started_at, activation_id;

-- name: recent-cases
SELECT * FROM watch_case
WHERE watch_id = :watch_id
ORDER BY started_at DESC, activation_id DESC LIMIT :limit;

-- name: insert-case!
INSERT INTO watch_case (activation_id, watch_id, pr, head_sha, base_ref, base_sha, attempt, slot, state, started_at, patch_base_sha)
VALUES (:activation_id, :watch_id, :pr, :head_sha, :base_ref, :base_sha, :attempt, :slot, 'running', :started_at, :patch_base_sha);

-- name: insert-packet!
INSERT INTO activation_packet (activation_id, graph_revision, actor_profile_revision, actor, prompt)
VALUES (:activation_id, :graph_revision, :actor_profile_revision, :actor, :prompt);

-- name: packet?
SELECT activation_id, graph_revision, actor_profile_revision, actor, prompt
FROM activation_packet WHERE activation_id = :activation_id;

-- name: record-watch-error!
UPDATE watch SET last_error = :error
WHERE id = :watch_id;

-- name: finish-case!
UPDATE watch_case SET
    state = :state, verdict = :verdict, review_id = :review_id, review_url = :review_url,
    detail = :detail, finished_at = :finished_at, pr_detail = :pr_detail
WHERE activation_id = :activation_id AND state = 'running';

-- name: retire-cases!
-- An operator's retry: the given-up attempts stay on record and stop counting.
UPDATE watch_case SET state = 'retired'
WHERE watch_id = :watch_id AND pr = :pr AND state IN ('no_verdict', 'failed', 'stale', 'held', 'awaiting_ci');

-- name: held-cases
SELECT * FROM watch_case
WHERE watch_id = :watch_id AND state IN ('held', 'awaiting_ci')
ORDER BY started_at, activation_id;

-- name: release-held!
UPDATE watch_case SET
    state = :state, review_id = :review_id, review_url = :review_url,
    detail = :detail, finished_at = :finished_at, pr_detail = :pr_detail
WHERE activation_id = :activation_id AND state IN ('held', 'awaiting_ci');

-- name: clear-observations!
DELETE FROM watch_observation
WHERE watch_id = :watch_id;

-- name: observation?
SELECT * FROM watch_observation
WHERE watch_id = :watch_id AND pr = :pr;

-- name: observations
SELECT * FROM watch_observation
WHERE watch_id = :watch_id
ORDER BY pr;

-- name: insert-observation!
INSERT INTO watch_observation (watch_id, pr, title, head_sha, turn, reason, since, observed_at)
VALUES (:watch_id, :pr, :title, :head_sha, :turn, :reason, :since, :observed_at);

-- name: running-mend-cases
SELECT * FROM mend_case
WHERE watch_id = :watch_id AND state = 'running'
ORDER BY started_at, activation_id;

-- name: mend-cases-for-span
SELECT * FROM mend_case
WHERE watch_id = :watch_id AND span = :span
ORDER BY attempt;

-- name: recent-mend-cases
SELECT * FROM mend_case
WHERE watch_id = :watch_id
ORDER BY started_at DESC, activation_id DESC LIMIT :limit;

-- name: insert-mend-case!
INSERT INTO mend_case (
    activation_id, watch_id, span, label, branch, trunk_sha, attempt, slot, state, started_at,
    kind, pr, head_sha, needs, session_root
)
VALUES (
    :activation_id, :watch_id, :span, :label, :branch, :trunk_sha, :attempt, :slot, 'running', :started_at,
    :kind, :pr, :head_sha, :needs, :session_root
);

-- name: finish-mend-case!
UPDATE mend_case SET
    state = :state, pr = COALESCE(:pr, pr), pr_url = COALESCE(:pr_url, pr_url),
    detail = :detail, finished_at = :finished_at
WHERE activation_id = :activation_id AND state = 'running';

-- name: retire-mend-cases!
-- An operator's retry: the given-up attempts stay on record and stop counting.
UPDATE mend_case SET state = 'retired'
WHERE watch_id = :watch_id AND span = :span AND state IN ('no_fix', 'failed', 'no_change');

-- name: clear-mend-observations!
DELETE FROM mend_observation
WHERE watch_id = :watch_id;

-- name: mend-observations
SELECT * FROM mend_observation
WHERE watch_id = :watch_id
ORDER BY span;

-- name: mend-observation-turn?
SELECT turn FROM mend_observation
WHERE watch_id = :watch_id AND span = :span;

-- name: mend-draft-parks
SELECT span, draft_pr FROM mend_observation
WHERE watch_id = :watch_id AND draft_pr IS NOT NULL;

-- name: insert-mend-observation!
INSERT INTO mend_observation (watch_id, span, label, open_sha, turn, reason, since, observed_at, draft_pr)
VALUES (:watch_id, :span, :label, :open_sha, :turn, :reason, :since, :observed_at, :draft_pr);

-- name: park-mend-observation-for-draft!
UPDATE mend_observation
SET draft_pr = :pr, reason = :reason, observed_at = :at,
    since = CASE WHEN turn = 'director' THEN since ELSE :at END, turn = 'director'
WHERE watch_id = :watch_id AND span = :span;

-- name: clear-ticket-observations!
DELETE FROM ticket_observation
WHERE watch_id = :watch_id;

-- name: ticket-observations
SELECT * FROM ticket_observation
WHERE watch_id = :watch_id
ORDER BY rank;

-- name: insert-ticket-observation!
INSERT INTO ticket_observation (
    watch_id, ticket, rank, title, milestone, kind, status, turn, reason, unblocks, tree_sha,
    since, observed_at
)
VALUES (
    :watch_id, :ticket, :rank, :title, :milestone, :kind, :status, :turn, :reason, :unblocks, :tree_sha, :since,
    :observed_at
);

-- name: dispatch-heads
SELECT * FROM dispatch_head
WHERE watch_id = :watch_id
ORDER BY started_at;

-- name: dispatch-head?
SELECT * FROM dispatch_head
WHERE activation_id = :activation_id;

-- name: insert-dispatch-head!
INSERT INTO dispatch_head (activation_id, watch_id, state, session_root, started_at, goal_digest)
VALUES (:activation_id, :watch_id, 'running', :session_root, :started_at, :goal_digest);

-- name: finish-dispatch-head!
UPDATE dispatch_head SET state = :state, detail = :detail, finished_at = :finished_at
WHERE activation_id = :activation_id AND state = 'running';

-- name: discard-import-head!
-- The import owns this staged row; it never launched a runner or acquired a slot.
DELETE FROM dispatch_head
WHERE activation_id = :activation_id AND watch_id = :watch_id AND state = 'hibernated';

-- name: dispatch-allocation-usage
-- An open task drafting a new pull request holds a new-task token. One handed a pull request, or
-- whose own pull request needs a follow-up, holds a takeover token. A pull request simply waiting on
-- CI or a review holds none, and neither does an assignment parked with the director.
SELECT
    CASE WHEN
        t.pr IS NULL AND NOT EXISTS (
            SELECT 1 FROM mend_case AS c
            WHERE c.watch_id = t.watch_id AND c.span = t.task AND c.pr IS NOT NULL
        )
        THEN :new_task_bucket
    ELSE :pull_takeover_bucket END AS bucket,
    COUNT(*) AS used
FROM dispatch_task AS t
LEFT JOIN mend_observation AS o ON t.watch_id = o.watch_id AND t.task = o.span
WHERE
    t.watch_id = :watch_id AND t.state = 'open'
    AND COALESCE(o.turn, '') <> 'director'
    AND NOT (COALESCE(o.turn, '') IN ('review', 'settling') AND (t.pr IS NOT NULL OR EXISTS (
        SELECT 1 FROM mend_case AS c
        WHERE c.watch_id = t.watch_id AND c.span = t.task AND c.pr IS NOT NULL
    )))
GROUP BY bucket
UNION ALL
SELECT
    :child_bucket AS bucket,
    COUNT(*) AS used
FROM dispatch_child
WHERE watch_id = :watch_id AND state = 'running';

-- name: dispatch-tasks
SELECT
    task.*,
    policy.task IS NOT NULL AS allow_new_tests
FROM dispatch_task AS task
LEFT JOIN dispatch_task_test_policy AS policy ON task.watch_id = policy.watch_id AND task.task = policy.task
WHERE task.watch_id = :watch_id
ORDER BY task.task;

-- name: dispatch-task?
SELECT
    task.*,
    policy.task IS NOT NULL AS allow_new_tests
FROM dispatch_task AS task
LEFT JOIN dispatch_task_test_policy AS policy ON task.watch_id = policy.watch_id AND task.task = policy.task
WHERE task.watch_id = :watch_id AND task.task = :task;

-- name: running-dispatch-task-on-pull-head
-- This is only a reason to wait for an outcome, never a PR ownership claim.
SELECT DISTINCT c.watch_id
FROM mend_case AS c
INNER JOIN dispatch_task AS t ON t.watch_id = c.watch_id AND t.task = c.span
WHERE c.branch = :head_ref AND t.base = :base_ref AND c.kind = 'repair' AND c.state = 'running';

-- name: insert-dispatch-task!
INSERT INTO dispatch_task (watch_id, task, title, brief, base, state, created_at, pr, plan_root_id, plan_assignment_json)
VALUES (:watch_id, :task, :title, :brief, :base, 'open', :created_at, :pr, :plan_root_id, :plan_assignment_json);

-- name: allow-dispatch-task-tests!
INSERT INTO dispatch_task_test_policy (watch_id, task) VALUES (:watch_id, :task);

-- name: set-dispatch-task-pr!
UPDATE dispatch_task SET pr = :pr
WHERE watch_id = :watch_id AND task = :task AND pr IS NULL;

-- name: close-dispatch-task!
UPDATE dispatch_task SET state = :state, detail = :detail, closed_at = :closed_at
WHERE watch_id = :watch_id AND task = :task AND state = 'open';

-- name: merge-closed-dispatch-task!
-- A task closed before its pull request merged: the merge is still the task's outcome.
UPDATE dispatch_task SET state = 'merged', detail = :detail, closed_at = :closed_at
WHERE watch_id = :watch_id AND task = :task AND state NOT IN ('open', 'merged');

-- name: dispatch-branches
SELECT * FROM dispatch_branch
WHERE watch_id = :watch_id
ORDER BY created_at, branch;

-- name: dispatch-branch-owners
SELECT watch_id FROM dispatch_branch WHERE branch = :branch ORDER BY watch_id;

-- name: insert-dispatch-branch!
INSERT OR IGNORE INTO dispatch_branch (watch_id, branch, base, sha, created_at)
VALUES (:watch_id, :branch, :base, :sha, :created_at);

-- name: dispatch-events
SELECT * FROM dispatch_event
WHERE watch_id = :watch_id
ORDER BY seq;

-- name: last-actionable-dispatch-event?
SELECT text FROM dispatch_event
WHERE watch_id = :watch_id AND ambient = 0
ORDER BY seq DESC LIMIT 1;

-- name: undelivered-dispatch-events
SELECT * FROM dispatch_event
WHERE watch_id = :watch_id AND delivered_at IS NULL
ORDER BY seq;

-- name: pending-dispatch-wake?
SELECT 1 AS found FROM dispatch_event
WHERE watch_id = :watch_id AND delivered_at IS NULL AND ambient = 0
LIMIT 1;

-- name: insert-dispatch-event!
INSERT INTO dispatch_event (watch_id, seq, at, text, ambient, plan_root_id)
VALUES (
    :watch_id, (
        SELECT COALESCE(MAX(seq), 0) + 1 FROM dispatch_event
        WHERE watch_id = :watch_id
    ), :at, :text, :ambient, :plan_root_id
);

-- name: deliver-dispatch-events!
UPDATE dispatch_event SET delivered_at = :at
WHERE watch_id = :watch_id AND seq <= :seq AND delivered_at IS NULL;

-- name: dispatch-pull?
SELECT * FROM dispatch_pull
WHERE watch_id = :watch_id AND pr = :pr;

-- name: put-dispatch-pull!
INSERT INTO dispatch_pull (watch_id, pr, signature) VALUES (:watch_id, :pr, :signature)
ON CONFLICT (watch_id, pr) DO UPDATE SET signature = excluded.signature;

-- name: dispatch-children
SELECT * FROM dispatch_child
WHERE watch_id = :watch_id
ORDER BY created_at, child;

-- name: put-dispatch-child!
INSERT INTO dispatch_child (watch_id, child, created_at, state) VALUES (:watch_id, :child, :created_at, :state)
ON CONFLICT (watch_id, child) DO UPDATE SET state = excluded.state;

-- name: watch-case?
SELECT * FROM watch_case
WHERE activation_id = :activation_id;

-- name: mend-case?
SELECT * FROM mend_case
WHERE activation_id = :activation_id;

-- name: finished-activations
-- Every activation a watch has finished with, whatever kind: the runners it may still have to stop.
SELECT activation_id, finished_at FROM watch_activation
WHERE watch_id = :watch_id AND state <> 'running';

-- name: set-observation-reason!
UPDATE watch_observation SET reason = :reason
WHERE watch_id = :watch_id AND pr = :pr;

-- name: set-mend-observation-reason!
UPDATE mend_observation SET reason = :reason
WHERE watch_id = :watch_id AND span = :span;


-- name: put-scheduler-state!
INSERT INTO scheduler_state (id, policy_revision, fault, slots, compute, slots_used, compute_used, at, usage)
VALUES (1, :policy_revision, :fault, :slots, :compute, :slots_used, :compute_used, :at, :usage)
ON CONFLICT (
    id) DO UPDATE SET policy_revision = excluded.policy_revision, fault = excluded.fault,
slots = excluded.slots, compute = excluded.compute, slots_used = excluded.slots_used,
compute_used = excluded.compute_used, at = excluded.at, usage = excluded.usage;

-- name: clear-scheduler-requests!
DELETE FROM scheduler_request;

-- name: insert-scheduler-request!
INSERT INTO scheduler_request (position, job_id, item, request_class, role, compute, reason, held, waiting_since)
VALUES (:position, :job_id, :item, :request_class, :role, :compute, :reason, :held, :waiting_since);

-- name: scheduler-state?
SELECT * FROM scheduler_state
WHERE id = 1;

-- name: scheduler-requests
SELECT * FROM scheduler_request
ORDER BY position;

-- name: migration_0010_ledgers#
-- The ledgers a goal tracks, each on one ref, and what each measured at every head it saw.
CREATE TABLE tracked_ledger (
    watch_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    name TEXT NOT NULL,
    definition TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'tracked',
    reason TEXT NOT NULL DEFAULT '',
    tracked_at TEXT NOT NULL,
    untracked_at TEXT,
    PRIMARY KEY (watch_id, ref, name)
);
CREATE TABLE ledger_sample (
    watch_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    name TEXT NOT NULL,
    sha TEXT NOT NULL,
    definition_digest TEXT NOT NULL,
    sampled_at TEXT NOT NULL,
    present INTEGER NOT NULL,
    count INTEGER NOT NULL,
    digest TEXT NOT NULL,
    "rows" TEXT NOT NULL,
    PRIMARY KEY (watch_id, ref, name, sha, definition_digest)
);

-- name: track-ledger!
INSERT INTO tracked_ledger (watch_id, ref, name, definition, state, reason, tracked_at)
VALUES (:watch_id, :ref, :name, :definition, 'tracked', :reason, :at)
ON CONFLICT (
    watch_id, ref, name) DO UPDATE SET definition = excluded.definition, state = 'tracked',
reason = excluded.reason, tracked_at = excluded.tracked_at, untracked_at = NULL;

-- name: untrack-ledger!
UPDATE tracked_ledger SET state = 'untracked', reason = :reason, untracked_at = :at
WHERE watch_id = :watch_id AND ref = :ref AND name = :name AND state = 'tracked';

-- name: tracked-ledger?
SELECT * FROM tracked_ledger
WHERE watch_id = :watch_id AND ref = :ref AND name = :name;

-- name: ledgers
SELECT * FROM tracked_ledger
WHERE watch_id = :watch_id
ORDER BY state DESC, ref ASC, name ASC;

-- name: latest-ledger-sample?
-- The sample at the ref's head as the sampler last saw it; before any head is recorded, the newest.
SELECT * FROM ledger_sample AS s
WHERE
    s.watch_id = :watch_id AND s.ref = :ref AND s.name = :name
    AND s.definition_digest = :definition_digest
ORDER BY
    (s.sha = (
        SELECT h.sha FROM ledger_ref_head AS h
        WHERE h.watch_id = s.watch_id AND h.ref = s.ref
    )) DESC,
    s.sampled_at DESC, s.rowid DESC
LIMIT 1;

-- name: insert-ledger-sample!
INSERT OR IGNORE INTO ledger_sample (
    watch_id, ref, name, sha, definition_digest, sampled_at, present, count, digest, "rows"
)
VALUES (:watch_id, :ref, :name, :sha, :definition_digest, :sampled_at, :present, :count, :digest, :rows);

-- name: ledger-timeline
SELECT
    ref,
    name,
    sha,
    sampled_at,
    present,
    count,
    digest
FROM ledger_sample
WHERE watch_id = :watch_id
ORDER BY sampled_at, rowid;

-- name: migration_0011_agents_and_resource_audit#
-- An agent is one line of work across the activations that continue it, under the id Firestorm
-- gave it; an alias is a name it took for itself inside Pi. Every resource an activation holds is
-- an append-only row here, under its agent: what, when, and acquired, used or released.
CREATE TABLE agent (
    agent_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    role TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE agent_activation (
    activation_id TEXT PRIMARY KEY,
    agent_id TEXT NOT NULL REFERENCES agent (agent_id),
    started_at TEXT NOT NULL
);
CREATE TABLE agent_alias (
    agent_id TEXT NOT NULL REFERENCES agent (agent_id),
    name TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    PRIMARY KEY (agent_id, name)
);
CREATE TABLE resource_event (
    seq INTEGER PRIMARY KEY,
    at TEXT NOT NULL,
    watch_id TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    resource TEXT NOT NULL,
    "action" TEXT NOT NULL CHECK (action IN ('acquire', 'use', 'release')),
    detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX resource_event_by_agent ON resource_event (agent_id, seq);
CREATE INDEX resource_event_by_resource ON resource_event (kind, resource, seq);

-- name: bind-agent!
INSERT INTO agent (agent_id, watch_id, role, created_at) VALUES (:agent_id, :watch_id, :role, :at)
ON CONFLICT (agent_id) DO NOTHING;

-- name: bind-agent-activation!
INSERT INTO agent_activation (activation_id, agent_id, started_at) VALUES (:activation_id, :agent_id, :at)
ON CONFLICT (activation_id) DO NOTHING;

-- name: agent-of-activation?
SELECT agent_id FROM agent_activation
WHERE activation_id = :activation_id;

-- name: record-agent-alias!
INSERT INTO agent_alias (agent_id, name, activation_id, seen_at) VALUES (:agent_id, :name, :activation_id, :at)
ON CONFLICT (agent_id, name) DO NOTHING;

-- name: agent-aliases
SELECT
    name,
    activation_id,
    seen_at
FROM agent_alias
WHERE agent_id = :agent_id
ORDER BY seen_at, name;

-- name: agents
SELECT
    a.agent_id,
    a.role,
    a.created_at,
    (
        SELECT group_concat(activation_id, ' ') FROM agent_activation AS x
        WHERE x.agent_id = a.agent_id
    ) AS activations
FROM agent AS a
WHERE a.watch_id = :watch_id
ORDER BY a.created_at, a.agent_id;

-- name: insert-resource-event<!
INSERT INTO resource_event (at, watch_id, agent_id, activation_id, kind, resource, action, detail)
VALUES (:at, :watch_id, :agent_id, :activation_id, :kind, :resource, :action, :detail);

-- name: workspace-holder?
-- The last record of a workspace path: which activation acquired or released it last.
SELECT activation_id, "action" FROM resource_event
WHERE kind = 'workspace' AND resource = :resource
ORDER BY seq DESC LIMIT 1;

-- name: held-resources
-- What an activation acquired and has not released, oldest first.
SELECT
    e.kind,
    e.resource,
    e.detail
FROM resource_event AS e
WHERE
    e.activation_id = :activation_id AND e.action = 'acquire'
    AND NOT EXISTS (
        SELECT 1
        FROM resource_event AS r
        WHERE
            r.activation_id = e.activation_id AND r.kind = e.kind
            AND r.resource = e.resource AND r.action = 'release' AND r.seq > e.seq
    )
ORDER BY e.seq;

-- name: held-watch-slots
SELECT DISTINCT e.resource FROM resource_event AS e
WHERE
    e.watch_id = :watch_id AND e.kind = 'slot' AND e.action = 'acquire'
    AND NOT EXISTS (
        SELECT 1
        FROM resource_event AS r
        WHERE
            r.activation_id = e.activation_id AND r.kind = e.kind
            AND r.resource = e.resource AND r.action = 'release' AND r.seq > e.seq
    );

-- name: agent-resource-events
SELECT
    seq,
    at,
    watch_id,
    agent_id,
    activation_id,
    kind,
    resource,
    action,
    detail
FROM resource_event
WHERE agent_id = :agent_id
ORDER BY seq;

-- name: resource-events
SELECT
    seq,
    at,
    watch_id,
    agent_id,
    activation_id,
    kind,
    resource,
    action,
    detail
FROM resource_event
WHERE kind = :kind AND resource = :resource
ORDER BY seq;

-- name: latest-ledger-samples
-- Compare the ref's sampled head to its first parent for the same ledger definition.
WITH canonical AS (
    SELECT
        current_sample.rowid AS head_id,
        parent_sample.rowid AS parent_id
    FROM ledger_ref_head AS head
    INNER JOIN ledger_commit AS head_commit
        ON head.watch_id = head_commit.watch_id AND head.ref = head_commit.ref AND head.sha = head_commit.sha
    INNER JOIN ledger_sample AS current_sample
        ON
            head.watch_id = current_sample.watch_id AND head.ref = current_sample.ref
            AND head.sha = current_sample.sha AND current_sample.name = :name
    LEFT JOIN ledger_sample AS parent_sample
        ON
            current_sample.watch_id = parent_sample.watch_id AND current_sample.ref = parent_sample.ref
            AND current_sample.name = parent_sample.name
            AND current_sample.definition_digest = parent_sample.definition_digest
            AND head_commit.parent = parent_sample.sha
    WHERE head.watch_id = :watch_id AND head.ref = :ref
    ORDER BY current_sample.sampled_at DESC, current_sample.rowid DESC LIMIT 1
)

SELECT
    s.sha,
    s.sampled_at,
    s.present,
    s.count,
    s."rows"
FROM ledger_sample AS s
WHERE
    s.watch_id = :watch_id AND s.ref = :ref AND s.name = :name
    AND (
        NOT EXISTS (SELECT 1 FROM canonical)
        OR s.rowid IN (
            SELECT head_id FROM canonical
            UNION ALL
            SELECT parent_id FROM canonical
        )
    )
ORDER BY
    (s.rowid = (SELECT head_id FROM canonical)) DESC,
    s.sampled_at DESC, s.rowid DESC
LIMIT 2;

-- name: migration_0012_ledger_history#
-- A tracked ref's first-parent commits as the sampler measured them, its head as last seen, and
-- whether each ledger's history back to the goal's start has been measured.
ALTER TABLE tracked_ledger ADD COLUMN backfilled INTEGER NOT NULL DEFAULT 0;
CREATE TABLE ledger_commit (
    watch_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    sha TEXT NOT NULL,
    parent TEXT,
    committed_at TEXT NOT NULL,
    subject TEXT NOT NULL,
    PRIMARY KEY (watch_id, ref, sha)
);
CREATE TABLE ledger_ref_head (
    watch_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    sha TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, ref)
);

-- name: record-ledger-commit!
INSERT OR IGNORE INTO ledger_commit (watch_id, ref, sha, parent, committed_at, subject)
VALUES (:watch_id, :ref, :sha, :parent, :committed_at, :subject);

-- name: ledger-commit?
SELECT * FROM ledger_commit
WHERE watch_id = :watch_id AND ref = :ref AND sha = :sha;

-- name: set-ledger-ref-head!
INSERT INTO ledger_ref_head (watch_id, ref, sha, seen_at) VALUES (:watch_id, :ref, :sha, :at)
ON CONFLICT (watch_id, ref) DO UPDATE SET sha = excluded.sha, seen_at = excluded.seen_at;

-- name: ledger-ref-head?
SELECT sha FROM ledger_ref_head
WHERE watch_id = :watch_id AND ref = :ref;

-- name: has-ledger-sample?
SELECT 1 AS found
FROM ledger_sample
WHERE
    watch_id = :watch_id AND ref = :ref AND name = :name AND sha = :sha
    AND definition_digest = :definition_digest;

-- name: mark-ledger-backfilled!
UPDATE tracked_ledger SET backfilled = 1
WHERE watch_id = :watch_id AND ref = :ref AND name = :name;

-- name: ref-ledger-samples
SELECT
    name,
    sha,
    present,
    count,
    definition_digest
FROM ledger_sample
WHERE watch_id = :watch_id AND ref = :ref;

-- name: ledger-seen-on-ancestry?
WITH RECURSIVE ancestry (sha) AS (
    SELECT :sha
    UNION ALL
    SELECT c.parent
    FROM ancestry AS a
    INNER JOIN ledger_commit AS c ON a.sha = c.sha AND c.watch_id = :watch_id AND c.ref = :ref
    WHERE c.parent IS NOT NULL
)

SELECT EXISTS(
    SELECT 1
    FROM ancestry AS a
    INNER JOIN ledger_sample AS s ON a.sha = s.sha
    WHERE
        s.watch_id = :watch_id AND s.ref = :ref AND s.name = :name
        AND s.definition_digest = :definition_digest AND s.present = 1
) AS seen;

-- name: migration_0013_ledger_failure#
-- The head a tracked ledger could not be read at, once the coordinator has been told.
ALTER TABLE tracked_ledger ADD COLUMN failed_sha TEXT;

-- name: set-ledger-failure!
UPDATE tracked_ledger SET failed_sha = :sha
WHERE watch_id = :watch_id AND ref = :ref AND name = :name;

-- name: ledger-sample-at?
SELECT
    present,
    count,
    digest,
    "rows"
FROM ledger_sample
WHERE watch_id = :watch_id AND ref = :ref AND name = :name AND sha = :sha AND definition_digest = :definition_digest;

-- name: followed-pulls
-- Pull requests already reported to the head; a negated number holds a refusal instead.
SELECT pr FROM dispatch_pull
WHERE watch_id = :watch_id AND pr > 0
ORDER BY pr;

-- name: migration_0014_review_request#
-- A review one flow asked another for: which pull request, who asked and what they noted, and the
-- last thing the asker was told about it. One open request per pull request and review watch.
CREATE TABLE review_request (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    review_watch TEXT NOT NULL,
    pr INTEGER NOT NULL,
    requester TEXT NOT NULL,
    agent_id TEXT,
    note TEXT NOT NULL DEFAULT '',
    requested_at TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'requested',
    told TEXT NOT NULL DEFAULT '',
    closed_at TEXT
);
CREATE UNIQUE INDEX open_review_request ON review_request (review_watch, pr)
WHERE closed_at IS NULL;

-- name: request-review!
INSERT INTO review_request (review_watch, pr, requester, agent_id, note, requested_at)
VALUES (:review_watch, :pr, :requester, :agent_id, :note, :requested_at)
ON CONFLICT (review_watch, pr) WHERE closed_at IS NULL DO UPDATE SET
    requester = excluded.requester, agent_id = excluded.agent_id, note = excluded.note,
    requested_at = excluded.requested_at, state = 'requested', told = '';

-- name: open-review-requests
SELECT * FROM review_request
WHERE review_watch = :review_watch AND closed_at IS NULL
ORDER BY requested_at, id;

-- name: set-review-request-told!
UPDATE review_request SET state = :state, told = :told
WHERE id = :id;

-- name: close-review-request!
UPDATE review_request SET state = :state, told = :told, closed_at = :closed_at
WHERE id = :id;

-- name: migration_0015_head_goal#
-- The goal a supervisor's head was given, as a digest: a head told a goal that no longer stands is
-- re-driven on a fresh session instead of continuing the old one.
ALTER TABLE supervisor_head ADD COLUMN goal_digest TEXT;

-- name: migration_0016_efficacy#
-- A prime's Efficacy Scorecard as its watchdog sampled it, and what the watchdog's auditor found.
CREATE TABLE efficacy_sample (
    watch_id TEXT NOT NULL,
    at TEXT NOT NULL,
    card TEXT NOT NULL,
    starved_since TEXT,
    alarm_key TEXT NOT NULL DEFAULT '',
    woke INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (watch_id, at)
);
CREATE TABLE efficacy_finding (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    watch_id TEXT NOT NULL,
    at TEXT NOT NULL,
    severity TEXT NOT NULL,
    summary TEXT NOT NULL,
    evidence TEXT NOT NULL,
    recommendation TEXT NOT NULL
);

-- name: insert-efficacy-sample!
INSERT OR REPLACE INTO efficacy_sample (watch_id, at, card, starved_since, alarm_key, woke)
VALUES (:watch_id, :at, :card, :starved_since, :alarm_key, :woke);

-- name: latest-efficacy-sample?
SELECT * FROM efficacy_sample
WHERE watch_id = :watch_id
ORDER BY at DESC LIMIT 1;

-- name: recent-woken-efficacy-keys
SELECT alarm_key FROM efficacy_sample
WHERE watch_id = :watch_id AND woke = 1 AND at > :after;

-- name: insert-efficacy-finding!
INSERT INTO efficacy_finding (watch_id, at, severity, summary, evidence, recommendation)
VALUES (:watch_id, :at, :severity, :summary, :evidence, :recommendation);

-- name: efficacy-findings
SELECT * FROM efficacy_finding
WHERE watch_id = :watch_id
ORDER BY id DESC LIMIT :limit;

-- name: ledger-sample-before?
-- What a tracked ledger read at the newest sample taken no later than a time.
SELECT
    present,
    count
FROM ledger_sample
WHERE watch_id = :watch_id AND ref = :ref AND name = :name AND sampled_at <= :at
ORDER BY sampled_at DESC, rowid DESC LIMIT 1;

-- name: migration_0017_ambient_events#
-- An event a minion's own step made, told with the head's next wake but never waking it alone.
ALTER TABLE supervisor_event ADD COLUMN ambient INTEGER NOT NULL DEFAULT 0;

-- name: migration_0018_watchdog_audit#
-- A prime's model auditor, woken once for an alarm: a bounded session Firestorm ends when it settles.
CREATE TABLE watchdog_audit (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    alarm_key TEXT NOT NULL,
    started_at TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'running',
    finished_at TEXT,
    detail TEXT NOT NULL DEFAULT ''
);

-- name: insert-watchdog-audit!
INSERT INTO watchdog_audit (activation_id, watch_id, alarm_key, started_at)
VALUES (:activation_id, :watch_id, :alarm_key, :started_at);

-- name: watchdog-audits
SELECT * FROM watchdog_audit
WHERE watch_id = :watch_id
ORDER BY started_at;

-- name: watchdog-audit?
SELECT * FROM watchdog_audit
WHERE activation_id = :activation_id;

-- name: finish-watchdog-audit!
UPDATE watchdog_audit SET state = :state, finished_at = :finished_at, detail = :detail
WHERE activation_id = :activation_id AND state = 'running';

-- name: migration_0019_goal_loop#
-- A prime's latest goal-loop check-in: how it graded its last turn, and what it is driving now.
CREATE TABLE goal_loop (
    watch_id TEXT PRIMARY KEY,
    grade TEXT NOT NULL,
    summary TEXT NOT NULL,
    focus_ledgers TEXT NOT NULL DEFAULT '[]',
    focus_items TEXT NOT NULL DEFAULT '[]',
    graded_at TEXT NOT NULL
);

-- name: put-goal-loop!
INSERT INTO goal_loop (watch_id, grade, summary, focus_ledgers, focus_items, graded_at, priority_handoff)
VALUES (:watch_id, :grade, :summary, :focus_ledgers, :focus_items, :graded_at, :priority_handoff)
ON CONFLICT (
    watch_id) DO UPDATE SET grade = excluded.grade, summary = excluded.summary,
focus_ledgers = excluded.focus_ledgers, focus_items = excluded.focus_items, graded_at = excluded.graded_at,
priority_handoff = excluded.priority_handoff;

-- name: goal-loop?
SELECT * FROM goal_loop
WHERE watch_id = :watch_id;

-- name: migration_0020_rebase_equivalence#
ALTER TABLE watch_rebase ADD COLUMN repo_key TEXT NOT NULL DEFAULT '';
ALTER TABLE watch_rebase ADD COLUMN new_head_sha TEXT NOT NULL DEFAULT '';
ALTER TABLE watch_rebase ADD COLUMN patch_equivalent INTEGER NOT NULL DEFAULT 0;
CREATE INDEX watch_rebase_equivalent_heads ON watch_rebase (repo_key, pr, new_head_sha)
WHERE state = 'published' AND patch_equivalent = 1;

-- name: record-rebase-publication!
UPDATE watch_rebase SET repo_key = :repo_key, new_head_sha = :new_head_sha, patch_equivalent = :patch_equivalent
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha AND state = 'published';

-- name: equivalent-heads
WITH RECURSIVE equivalent (sha) AS (
    SELECT CAST(:head_sha AS TEXT)
    UNION
    SELECT edge.head_sha
    FROM watch_rebase AS edge INNER JOIN equivalent ON edge.new_head_sha = equivalent.sha
    WHERE
        edge.repo_key = :repo_key AND edge.pr = :pr AND edge.state = 'published'
        AND edge.patch_equivalent = 1
)

SELECT sha FROM equivalent
WHERE sha <> :head_sha;

-- name: equivalent-review-patch?
-- Each publication proves equivalence from its recorded fork to its destination base,
-- not necessarily from the patch the reviewer saw. Follow only matching patch endpoints.
WITH RECURSIVE equivalent (head_sha, patch_base_sha) AS (
    SELECT CAST(:head_sha AS TEXT), CAST(:patch_base_sha AS TEXT)
    UNION
    SELECT edge.head_sha, fork.fork_sha
    FROM equivalent
    INNER JOIN watch_rebase AS edge
        ON edge.new_head_sha = equivalent.head_sha AND edge.base_sha = equivalent.patch_base_sha
    INNER JOIN rebase_fork AS fork ON
        fork.watch_id = edge.watch_id AND fork.pr = edge.pr
        AND fork.head_sha = edge.head_sha AND fork.base_sha = edge.base_sha
    WHERE edge.repo_key = :repo_key AND edge.pr = :pr AND edge.state = 'published' AND edge.patch_equivalent = 1
)

SELECT head_sha FROM equivalent
WHERE head_sha = :reviewed_head_sha AND patch_base_sha = :reviewed_patch_base_sha;

-- name: migration_0021_task_test_policy#
CREATE TABLE supervisor_task_test_policy (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    PRIMARY KEY (watch_id, task),
    FOREIGN KEY (watch_id, task) REFERENCES supervisor_task (watch_id, task) ON DELETE CASCADE
);

-- name: migration_0022_pipeline_phases#
CREATE TABLE pipeline_phase (
    watch_id TEXT NOT NULL,
    item TEXT NOT NULL,
    phase TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    PRIMARY KEY (watch_id, item, phase, started_at)
);
CREATE UNIQUE INDEX pipeline_open_phase ON pipeline_phase (watch_id, item)
WHERE finished_at IS NULL;

-- name: pipeline-tasks
SELECT *
FROM dispatch_task
WHERE
    watch_id = :watch_id AND (
        state = 'open' OR task IN (
            SELECT merged.task FROM dispatch_task AS merged
            WHERE merged.watch_id = :watch_id AND merged.state = 'merged'
            ORDER BY merged.closed_at DESC, merged.task DESC LIMIT 20
        )
    )
ORDER BY state = 'merged', task DESC;

-- name: pipeline-merged-since?
SELECT COUNT(*) AS total
FROM dispatch_task
WHERE watch_id = :watch_id AND state = 'merged' AND closed_at >= :since;

-- name: pipeline-phases
SELECT * FROM pipeline_phase
WHERE watch_id = :watch_id AND item = :item
ORDER BY started_at;

-- name: finish-pipeline-wait!
UPDATE pipeline_phase SET finished_at = :at
WHERE watch_id = :watch_id AND item = :item AND finished_at IS NULL AND phase IS NOT :phase;

-- name: add-pipeline-phase!
INSERT OR IGNORE INTO pipeline_phase (watch_id, item, phase, started_at, finished_at)
VALUES (:watch_id, :item, :phase, :started_at, :finished_at);

-- name: pipeline-current-queue?
SELECT waiting_since FROM scheduler_request
WHERE job_id = :job_id AND item = :item AND held <> 'its job is not running';

-- name: pipeline-rebases
SELECT
    state,
    activation_id
FROM watch_rebase
WHERE watch_id = :watch_id AND span = :span;

-- name: migration_0023_restack_lineage#
CREATE TABLE branch_lineage (
    repo_key TEXT NOT NULL,
    branch TEXT NOT NULL,
    sha TEXT NOT NULL,
    seen_at TEXT NOT NULL,
    PRIMARY KEY (repo_key, branch, sha)
);
CREATE TABLE rebase_fork (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    fork_sha TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha, base_sha)
);

-- name: observe-branch-tip!
INSERT OR IGNORE INTO branch_lineage (repo_key, branch, sha, seen_at)
VALUES (:repo_key, :branch, :sha, :seen_at);

-- name: reopen-unstarted-rebase!
UPDATE watch_rebase SET state = 'pending', span = :span, updated_at = :at, detail = ''
WHERE
    watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha
    AND activation_id IS NULL
    AND (state = 'stale' OR (state = 'cancelled' AND :requested));

-- name: known-branch-tips
SELECT sha FROM branch_lineage
WHERE repo_key = :repo_key AND branch = :branch
UNION
SELECT sha FROM dispatch_branch
WHERE watch_id = :watch_id AND branch = :branch
UNION
SELECT sha FROM ledger_ref_head
WHERE watch_id = :watch_id AND ref = :branch
UNION
SELECT sha FROM ledger_commit
WHERE watch_id = :watch_id AND ref = :branch
UNION
SELECT base_sha FROM watch_rebase
WHERE watch_id = :watch_id AND pr = :pr
UNION
SELECT new_head_sha FROM watch_rebase INNER JOIN mend_case
    ON
        watch_rebase.watch_id = mend_case.watch_id
        AND watch_rebase.pr = mend_case.pr
        AND watch_rebase.activation_id = mend_case.activation_id
WHERE watch_rebase.watch_id = :watch_id AND mend_case.branch = :branch AND new_head_sha <> ''
UNION
SELECT head_sha FROM mend_case
WHERE watch_id = :watch_id AND branch = :branch AND head_sha <> '';

-- name: remember-rebase-fork!
INSERT INTO rebase_fork (watch_id, pr, head_sha, base_sha, fork_sha)
VALUES (:watch_id, :pr, :head_sha, :base_sha, :fork_sha)
ON CONFLICT (watch_id, pr, head_sha, base_sha) DO UPDATE SET fork_sha = excluded.fork_sha;

-- name: rebase-fork?
SELECT fork_sha FROM rebase_fork
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: retarget-dispatch-tasks!
UPDATE dispatch_task SET base = :base, pr = :pr
WHERE
    watch_id = :watch_id AND state = 'open' AND base = :previous
    AND (pr = :pr OR (pr IS NULL AND task = :task));

-- name: assigned-dispatch-pull?
SELECT task FROM dispatch_task
WHERE watch_id = :watch_id AND pr = :pr AND base = :base AND state = 'open' LIMIT 1;  -- noqa: AM09

-- name: latest-lookout-rebase?
SELECT
    state,
    head_sha,
    base_sha,
    new_head_sha,
    patch_equivalent,
    detail,
    updated_at
FROM watch_rebase
WHERE
    pr = :pr AND (
        watch_id IN (SELECT value FROM json_each(:watch_ids))
        OR (repo_key <> '' AND repo_key = :repo_key)
    )
ORDER BY updated_at DESC, watch_id ASC LIMIT 1;

-- name: migration_0024_supervisor_ci_rerun#
CREATE TABLE supervisor_ci_rerun (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    run_ids TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha)
);

-- name: dispatch-ci-rerun?
SELECT run_ids FROM dispatch_ci_rerun
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha;

-- name: reserve-dispatch-ci-rerun!
INSERT OR IGNORE INTO dispatch_ci_rerun (watch_id, pr, head_sha, run_ids, reason, created_at)
VALUES (:watch_id, :pr, :head_sha, :run_ids, :reason, :created_at);

-- name: migration_0025_requested_rebases#
CREATE TABLE requested_rebase (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha, base_sha)
);

-- name: mark-rebase-requested!
INSERT OR IGNORE INTO requested_rebase (watch_id, pr, head_sha, base_sha)
VALUES (:watch_id, :pr, :head_sha, :base_sha);

-- name: rebase-requested?
SELECT 1 AS requested FROM requested_rebase
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: migration_0026_trusted_refresh#
CREATE TABLE trusted_refresh (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    target TEXT NOT NULL,
    trusted_ref TEXT NOT NULL,
    trusted_sha TEXT NOT NULL,
    branch TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    tree_sha TEXT NOT NULL,
    conflicts TEXT NOT NULL,
    state TEXT NOT NULL,
    candidate TEXT NOT NULL DEFAULT '',
    published TEXT NOT NULL DEFAULT '',
    pr INTEGER,
    hold_until TEXT,
    detail TEXT NOT NULL DEFAULT '',
    activation_id TEXT,
    slot INTEGER,
    started_at TEXT,
    attempt INTEGER NOT NULL DEFAULT 0,
    UNIQUE (watch_id, target, trusted_sha),
    UNIQUE (branch),
    UNIQUE (activation_id)
);

-- name: remember-trusted-refresh<!
INSERT INTO trusted_refresh (
    watch_id, target, trusted_ref, trusted_sha, branch, base_sha, tree_sha, conflicts, state, detail
)
VALUES (
    :watch_id, :target, :trusted_ref, :trusted_sha, :branch, :base_sha, :tree_sha, :conflicts, :state, :detail
)
RETURNING id;

-- name: trusted-refresh?
SELECT * FROM trusted_refresh
WHERE id = :id;

-- name: trusted-refreshes
SELECT * FROM trusted_refresh
WHERE watch_id = :watch_id
ORDER BY id;

-- name: trusted-refresh-for-activation?
SELECT * FROM trusted_refresh
WHERE activation_id = :activation_id;

-- name: start-trusted-refresh-resolver!
UPDATE trusted_refresh
SET
    state = 'resolving', activation_id = :activation_id, slot = :slot,
    started_at = :started_at, attempt = attempt + 1
WHERE id = :id;

-- name: record-trusted-refresh-pull!
UPDATE trusted_refresh SET state = 'review', published = :sha, pr = :pr, detail = ''
WHERE id = :id;

-- name: migration_0027_external_incidents#
CREATE TABLE external_incident (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    incident_key TEXT NOT NULL,
    repair_repo TEXT NOT NULL,
    repair_path TEXT NOT NULL,
    summary TEXT NOT NULL,
    pr INTEGER NOT NULL,
    run INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    repair_base TEXT,
    task INTEGER,
    UNIQUE (watch_id, incident_key, repair_repo, repair_path)
);

-- name: put-external-incident!
INSERT INTO external_incident (
    watch_id, incident_key, repair_repo, repair_path, summary, pr, run, head_sha, repair_base
)
VALUES (:watch_id, :incident_key, :repair_repo, :repair_path, :summary, :pr, :run, :head_sha, :repair_base)
ON CONFLICT (watch_id, incident_key, repair_repo, repair_path) DO UPDATE SET
    pr = CASE WHEN excluded.run > external_incident.run THEN excluded.pr ELSE external_incident.pr END,
    head_sha = CASE
        WHEN excluded.run > external_incident.run THEN excluded.head_sha ELSE external_incident.head_sha
    END,
    run = MAX(excluded.run, external_incident.run),
    repair_base = COALESCE(excluded.repair_base, external_incident.repair_base);

-- name: external-incident?
SELECT * FROM external_incident
WHERE
    watch_id = :watch_id AND incident_key = :incident_key
    AND repair_repo = :repair_repo AND repair_path = :repair_path;

-- name: external-incidents
SELECT * FROM external_incident
WHERE watch_id = :watch_id
ORDER BY run DESC, id DESC;

-- name: route-external-incident!
UPDATE external_incident SET task = :task
WHERE
    watch_id = :watch_id AND id = :id AND (
        task IS NULL OR task NOT IN (
            SELECT st.task FROM dispatch_task AS st
            WHERE st.watch_id = :watch_id AND st.state = 'open'
        )
    );

-- name: migration_0028_incident_assignments#
ALTER TABLE supervisor_task ADD COLUMN incident_identity TEXT NOT NULL DEFAULT '';
CREATE UNIQUE INDEX supervisor_open_incident ON supervisor_task (watch_id, incident_identity)
WHERE state = 'open' AND incident_identity <> '';

-- name: mark-task-incident!
UPDATE dispatch_task SET incident_identity = :identity
WHERE watch_id = :watch_id AND task = :task;

-- name: open-task-for-incident?
SELECT * FROM dispatch_task
WHERE watch_id = :watch_id AND incident_identity = :identity AND state = 'open'
ORDER BY task LIMIT 1;

-- name: migration_0029_priority_handoff#
ALTER TABLE goal_loop ADD COLUMN priority_handoff TEXT NOT NULL DEFAULT '';
CREATE TABLE priority_handoff (
    watch_id TEXT PRIMARY KEY, state TEXT NOT NULL, detail TEXT NOT NULL
);

-- name: migration_0030_prime_duty#
CREATE TABLE prime_duty_cursor (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    event_seq INTEGER NOT NULL,
    projection TEXT NOT NULL,
    idle_through REAL
);
CREATE INDEX prime_duty_cursor_by_watch ON prime_duty_cursor (watch_id);

CREATE TABLE prime_duty_span (
    watch_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    started REAL NOT NULL,
    ended REAL NOT NULL,
    label TEXT NOT NULL,
    reported_s REAL
);
CREATE INDEX prime_duty_span_by_watch_end ON prime_duty_span (watch_id, ended);

CREATE TABLE prime_decision_span (
    watch_id TEXT NOT NULL,
    source TEXT NOT NULL,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL,
    label TEXT NOT NULL,
    since REAL NOT NULL,
    started REAL NOT NULL,
    observed REAL NOT NULL,
    PRIMARY KEY (watch_id, source, started)
);
CREATE INDEX prime_decision_span_by_watch_end ON prime_decision_span (watch_id, observed);

-- name: coordination-duty-heads
SELECT activation_id
FROM dispatch_head
WHERE watch_id = :watch_id AND (finished_at IS NULL OR finished_at >= :since)
ORDER BY started_at DESC;

-- name: coordination-duty-cursor?
SELECT * FROM coordination_duty_cursor
WHERE activation_id = :activation_id;

-- name: coordination-duty-cursors
SELECT * FROM coordination_duty_cursor
WHERE watch_id = :watch_id;

-- name: save-coordination-duty-cursor!
INSERT INTO coordination_duty_cursor (activation_id, watch_id, event_seq, projection, idle_through)
VALUES (:activation_id, :watch_id, :event_seq, :projection, :idle_through)
ON CONFLICT (activation_id) DO UPDATE SET
    event_seq = excluded.event_seq,
    projection = excluded.projection,
    idle_through = excluded.idle_through;

-- name: insert-coordination-duty-span!
INSERT INTO coordination_duty_span (watch_id, activation_id, kind, started, ended, label, reported_s)
VALUES (:watch_id, :activation_id, :kind, :started, :ended, :label, :reported_s);

-- name: coordination-duty-spans
SELECT
    activation_id,
    kind,
    started,
    ended,
    label,
    reported_s
FROM coordination_duty_span
WHERE watch_id = :watch_id AND ended >= :since AND started < :until;

-- name: latest-coordination-decision?
SELECT * FROM coordination_decision_span
WHERE watch_id = :watch_id AND source = :source
ORDER BY started DESC LIMIT 1;

-- name: extend-coordination-decision!
UPDATE coordination_decision_span
SET observed = :observed
WHERE watch_id = :watch_id AND source = :source AND started = :started;

-- name: insert-coordination-decision!
INSERT INTO coordination_decision_span (watch_id, source, scope, kind, label, since, started, observed)
VALUES (:watch_id, :source, :scope, :kind, :label, :since, :started, :observed);

-- name: coordination-decision-spans
SELECT
    scope,
    kind,
    label,
    since,
    started,
    observed
FROM coordination_decision_span
WHERE watch_id = :watch_id AND observed >= :since AND started < :until;

-- name: coordination-decision-at?
SELECT * FROM coordination_decision_span
WHERE watch_id = :watch_id AND source = :source AND started < :at
ORDER BY started DESC LIMIT 1;

-- A read-only web process may start before the authorized dispatch migration.
-- Writes always use the current schema; only reports may read the rollback tables.
-- name: coordination-telemetry-ready?
SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name = 'coordination_span_to_previous';

-- name: previous-coordination-duty-spans
SELECT activation_id, kind, started, ended, label, reported_s
FROM prime_duty_span
WHERE watch_id = :watch_id AND ended >= :since AND started < :until;

-- name: previous-coordination-duty-cursors
SELECT * FROM prime_duty_cursor WHERE watch_id = :watch_id;

-- name: previous-coordination-decision-spans
SELECT scope, kind, label, since, started, observed
FROM prime_decision_span
WHERE watch_id = :watch_id AND observed >= :since AND started < :until;

-- name: previous-coordination-decision-at?
SELECT * FROM prime_decision_span
WHERE watch_id = :watch_id AND source = :source AND started < :at
ORDER BY started DESC LIMIT 1;


-- name: migration_0031_spare_search#
CREATE TABLE spare_search (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    item TEXT NOT NULL,
    ref TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    evidence TEXT NOT NULL,
    slot INTEGER NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    outcome TEXT NOT NULL DEFAULT 'running',
    finding TEXT NOT NULL DEFAULT '',
    task INTEGER
);
CREATE UNIQUE INDEX spare_search_running ON spare_search (watch_id)
WHERE outcome = 'running';
CREATE INDEX spare_search_history ON spare_search (watch_id, started_at DESC);

-- name: insert-spare-search!
INSERT INTO spare_search (activation_id, watch_id, item, ref, head_sha, evidence, slot, started_at)
VALUES (:activation_id, :watch_id, :item, :ref, :head_sha, :evidence, :slot, :started_at);

-- name: finish-spare-search!
UPDATE spare_search SET outcome = :outcome, finding = :finding, finished_at = :finished_at
WHERE activation_id = :activation_id AND outcome = 'running';

-- name: spare-search?
SELECT * FROM spare_search
WHERE activation_id = :activation_id;

-- name: spare-searches
SELECT * FROM spare_search
WHERE watch_id = :watch_id
ORDER BY started_at DESC;

-- name: running-spare-search?
SELECT * FROM spare_search
WHERE watch_id = :watch_id AND outcome = 'running';

-- name: convert-spare-search!
UPDATE spare_search SET task = :task
WHERE activation_id = :activation_id AND watch_id = :watch_id AND outcome = 'slice' AND task IS NULL;

-- name: spare-search-efficacy
SELECT
    outcome,
    COUNT(*) AS starts,
    COUNT(task) AS converted,
    CAST(SUM(ROUND((JULIANDAY(COALESCE(finished_at, :now)) - JULIANDAY(started_at)) * 86400)) AS INTEGER) AS seconds
FROM spare_search
WHERE watch_id = :watch_id AND started_at >= :since
GROUP BY outcome;


-- name: migration_0032_working_ref_rebase#
ALTER TABLE trusted_refresh ADD COLUMN retired_at TEXT;

CREATE TABLE working_ref_rebase (
    watch_id TEXT NOT NULL,
    target TEXT NOT NULL,
    trusted_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    trusted_sha TEXT NOT NULL,
    state TEXT NOT NULL,
    candidate TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (watch_id, target)
);

-- name: working-ref-rebase?
SELECT * FROM working_ref_rebase
WHERE watch_id = :watch_id AND target = :target;

-- name: working-ref-rebases
SELECT * FROM working_ref_rebase
WHERE watch_id = :watch_id
ORDER BY target;

-- name: queue-working-ref-rebase!
INSERT INTO working_ref_rebase (watch_id, target, trusted_ref, base_sha, trusted_sha, state)
VALUES (:watch_id, :target, :trusted_ref, :base_sha, :trusted_sha, 'queued')
ON CONFLICT (watch_id, target) DO UPDATE SET
    trusted_ref = excluded.trusted_ref,
    base_sha = excluded.base_sha,
    trusted_sha = excluded.trusted_sha,
    state = excluded.state,
    candidate = '',
    detail = '';

-- name: prepare-working-ref-rebase!
UPDATE working_ref_rebase
SET state = 'prepared', candidate = :candidate
WHERE watch_id = :watch_id AND target = :target;

-- name: finish-working-ref-rebase!
UPDATE working_ref_rebase
SET state = :state, detail = :detail
WHERE watch_id = :watch_id AND target = :target;

-- name: retire-trusted-refresh!
UPDATE trusted_refresh
SET state = 'retired', detail = :detail, hold_until = NULL, retired_at = COALESCE(retired_at, :retired_at)
WHERE id = :id;

-- name: migration_0033_workflow_runs#
CREATE TABLE workflow_run (
    id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    manifest_id TEXT NOT NULL,
    event_json TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'running',
    result_json TEXT,
    UNIQUE (watch_id, pr, head_sha, base_ref, base_sha)
);
CREATE TABLE workflow_future (
    run_id TEXT NOT NULL,
    future_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    activation_id TEXT PRIMARY KEY
);
CREATE INDEX workflow_futures_by_run ON workflow_future (run_id);
-- name: migration_0034_scheduler_usage#
ALTER TABLE scheduler_state ADD COLUMN usage TEXT NOT NULL DEFAULT '{}';

-- name: migration_0037_review_merges#
CREATE TABLE review_merge (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    method TEXT,
    PRIMARY KEY (watch_id, pr)
);

-- name: recorded-pull-owners
SELECT watch_id FROM dispatch_branch WHERE branch = :branch
UNION
SELECT watch_id FROM dispatch_task WHERE pr = :pr;

-- name: record-review-merge!
INSERT INTO review_merge (watch_id, pr, head_sha, base_ref, observed_at, method, title, opened_at, merged_at)
VALUES (:watch_id, :pr, :head_sha, :base_ref, :observed_at, :method, :title, :opened_at, :merged_at)
ON CONFLICT (watch_id, pr) DO UPDATE SET
    title = COALESCE(NULLIF(review_merge.title, ''), excluded.title),
    opened_at = COALESCE(review_merge.opened_at, excluded.opened_at),
    merged_at = COALESCE(review_merge.merged_at, excluded.merged_at);

-- name: review-merges
SELECT * FROM review_merge
WHERE watch_id = :watch_id
ORDER BY observed_at DESC, pr DESC
LIMIT :limit;

-- name: migration_0038_review_findings#
CREATE TABLE review_finding (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    review_id INTEGER NOT NULL,
    finding_index INTEGER NOT NULL,
    headline TEXT NOT NULL,
    body_text TEXT NOT NULL,
    files_json TEXT NOT NULL,
    embedding_json TEXT,
    embedding_space TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (repo, pr_number, review_id, finding_index)
);
CREATE INDEX review_findings_by_space ON review_finding (repo, pr_number, embedding_space, head_sha);

CREATE TABLE review_finding_rejection (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);

-- name: insert-review-finding!
INSERT INTO review_finding (
    repo, pr_number, head_sha, review_id, finding_index, headline, body_text,
    files_json, embedding_json, embedding_space, recorded_at
) VALUES (
    :repo, :pr_number, :head_sha, :review_id, :finding_index, :headline, :body_text,
    :files_json, :embedding_json, :embedding_space, :recorded_at
) ON CONFLICT (repo, pr_number, review_id, finding_index) DO NOTHING;

-- name: recorded-review-findings?
SELECT 1 AS found FROM review_finding
WHERE repo = :repo AND pr_number = :pr_number AND review_id = :review_id
LIMIT 1;

-- name: prior-review-findings
SELECT * FROM review_finding
WHERE repo = :repo AND pr_number = :pr_number AND embedding_space = :embedding_space
AND head_sha <> :head_sha AND embedding_json IS NOT NULL
ORDER BY recorded_at DESC, review_id DESC, finding_index;

-- name: review-finding-rejection?
SELECT * FROM review_finding_rejection WHERE activation_id = :activation_id;

-- name: insert-review-finding-rejection!
INSERT INTO review_finding_rejection (activation_id, watch_id, repo, pr_number, head_sha, detail_json, recorded_at)
VALUES (:activation_id, :watch_id, :repo, :pr_number, :head_sha, :detail_json, :recorded_at)
ON CONFLICT (activation_id) DO NOTHING;

-- name: migration_0039_pr_status_projection#
-- Last projection acknowledged by Forgejo. The verdicts themselves are observed separately.
CREATE TABLE pr_status_projection (
    watch_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    context TEXT NOT NULL,
    state TEXT NOT NULL,
    description TEXT NOT NULL,
    target_url TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, repo, pr, head_sha, context)
);

-- name: pr-status-projection?
SELECT * FROM pr_status_projection
WHERE watch_id = :watch_id AND repo = :repo AND pr = :pr AND head_sha = :head_sha AND context = :context;

-- name: put-pr-status-projection!
INSERT INTO pr_status_projection (watch_id, repo, pr, head_sha, context, state, description, target_url, updated_at)
VALUES (:watch_id, :repo, :pr, :head_sha, :context, :state, :description, :target_url, :updated_at)
ON CONFLICT (watch_id, repo, pr, head_sha, context) DO UPDATE SET
    state = excluded.state, description = excluded.description,
    target_url = excluded.target_url, updated_at = excluded.updated_at;

-- name: migration_0041_auto_rebase#
-- Claim before running Git. A crash after the claim is fail-closed for this exact snapshot.
CREATE TABLE auto_rebase (
    id INTEGER PRIMARY KEY,
    repo TEXT NOT NULL,
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    attempted_at TEXT NOT NULL,
    finished_at TEXT,
    outcome TEXT CHECK (outcome IN ('rebased', 'conflict', 'noop', 'failed')),
    detail TEXT,
    new_head_sha TEXT,
    UNIQUE (repo, pr, head_sha, base_sha)
);

-- name: claim-auto-rebase<!
INSERT INTO auto_rebase (repo, watch_id, pr, head_sha, base_sha, attempted_at)
VALUES (:repo, :watch_id, :pr, :head_sha, :base_sha, :at)
ON CONFLICT (repo, pr, head_sha, base_sha) DO UPDATE SET
    watch_id = excluded.watch_id, attempted_at = excluded.attempted_at,
    finished_at = NULL, outcome = NULL, detail = NULL, new_head_sha = NULL
-- Retry the retired fork-point vetoes and explicit pre-push publication deferrals only.
-- Failed or unfinished attempts may have written the remote; never reopen them here.
WHERE auto_rebase.finished_at IS NOT NULL AND auto_rebase.push_started = 0
    AND auto_rebase.outcome = 'noop' AND auto_rebase.detail IN (
        'the pull is draft or held',
        'the pull is outside review scope at publication',
        'the pull changed during replay reauthorization',
        'CI or review evidence changed or became unavailable during replay',
        'the pinned replay policy declined publication',
        'CI or review evidence changed during replay',
        'Forgejo observations were temporarily unavailable before push',
        'no verified fork point: first observed base is not the merge base',
        'no verified fork point: integration base dropped a previously seen tip'
    )
RETURNING id;

-- name: record-merge-replay-conflict<!
-- A verified scratch replay is stronger evidence than an earlier inconclusive attempt.
INSERT INTO auto_rebase (repo, watch_id, pr, head_sha, base_sha, attempted_at, finished_at, outcome, detail)
VALUES (:repo, :watch_id, :pr, :head_sha, :base_sha, :at, :at, 'conflict', :detail)
ON CONFLICT (repo, pr, head_sha, base_sha) DO UPDATE SET
    watch_id = excluded.watch_id, finished_at = excluded.finished_at, outcome = excluded.outcome,
    detail = excluded.detail
WHERE auto_rebase.outcome IN ('failed', 'noop')
RETURNING id;

-- name: exact-auto-rebase-attempt?
SELECT watch_id, attempted_at, finished_at, outcome, detail, new_head_sha FROM auto_rebase
WHERE repo = :repo AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: auto-rebase-conflict?
SELECT 1 FROM auto_rebase
WHERE repo = :repo AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha AND outcome = 'conflict';

-- name: finish-auto-rebase!
UPDATE auto_rebase
SET finished_at = :at, outcome = :outcome, detail = :detail, new_head_sha = :new_head_sha
WHERE id = :id;

-- name: migration_0042_auto_rebase_first_base#
-- Keep the first observed base for each immutable head and branch pairing. A
-- rollback must not establish a new replay boundary for a previously seen head.
CREATE TABLE auto_rebase_first_base (
    repo TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_ref TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    PRIMARY KEY (repo, pr, head_ref, head_sha, base_ref)
);

-- Keep Forgejo base observations across head and eligibility changes.
CREATE TABLE auto_rebase_observed_base (
    repo TEXT NOT NULL,
    pr INTEGER NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    PRIMARY KEY (repo, pr, base_ref, base_sha)
);

-- name: migration_0043_retire_auto_rebase_base_history#
DROP TABLE auto_rebase_first_base;
DROP TABLE auto_rebase_observed_base;

-- name: migration_0044_plan_work_roots#
ALTER TABLE supervisor_task ADD COLUMN plan_root_id TEXT;
ALTER TABLE supervisor_event ADD COLUMN plan_root_id TEXT;

-- name: migration_0045_review_patch_base#
ALTER TABLE watch_case ADD COLUMN patch_base_sha TEXT;

-- name: migration_0046_review_merge_facts#
-- What the forge said about a merged pull request when the watch saw it merge: its title, so the
-- scoreboard can name a landed change after the open-PR observation is gone, and when it was
-- opened and merged. Rows from before this are NULL; readers fall back to the watch's own times.
ALTER TABLE review_merge ADD COLUMN title TEXT;
ALTER TABLE review_merge ADD COLUMN opened_at TEXT;
ALTER TABLE review_merge ADD COLUMN merged_at TEXT;

-- name: scoreboard-landed
-- Include earlier observations of the same PR when another watch saw the merge more recently;
-- the board consolidates those facts before assigning the PR to a window.
SELECT
    m.pr, m.title, m.merged_at, m.observed_at, m.opened_at,
    (SELECT MIN(h.first_seen_at) FROM watch_head h WHERE h.watch_id = m.watch_id AND h.pr = m.pr) AS first_seen_at
FROM review_merge m
WHERE m.watch_id = :watch_id;

-- name: scoreboard-open
-- The review watch's in-scope open pull requests: whose turn it is and since when.
SELECT
    o.pr, o.title, o.turn, o.reason, o.since,
    (SELECT MIN(h.first_seen_at) FROM watch_head h WHERE h.watch_id = o.watch_id AND h.pr = o.pr) AS first_seen_at
FROM watch_observation o
WHERE o.watch_id = :watch_id AND o.turn NOT IN ('out_of_scope', 'merged');

-- name: scoreboard-reviews
-- Only published verdicts count: reviewer cases linked to a run are reports, not separate rounds.
-- Older publications have no recorded timestamp; they still count as rounds.
WITH published AS (
    SELECT pr, activation_id AS id, review_id, verdict, finished_at AS published_at
    FROM watch_case
    WHERE watch_id = :watch_id AND state = 'posted'
    UNION ALL
    SELECT pr, id, json_extract(result_json, '$.review_id'), json_extract(result_json, '$.verdict'),
           json_extract(result_json, '$.published_at')
    FROM review_run
    WHERE watch_id = :watch_id AND state = 'posted'
)
SELECT p.*,
    (SELECT MIN(h.first_seen_at) FROM watch_head h WHERE h.watch_id = :watch_id AND h.pr = p.pr) AS first_seen_at
FROM published p
WHERE p.verdict IN ('approve', 'request_changes');

-- name: scoreboard-watch-start?
-- When the watch first saw anything: pull requests it found already open then have no true opening time.
SELECT MIN(first_seen_at) AS first_seen_at FROM watch_head WHERE watch_id = :watch_id;

-- name: migration_0047_auto_rebase_review_handoff#
-- Host publication receipt, not a verdict or a cached status. Recheck the native review at use.
ALTER TABLE auto_rebase ADD COLUMN approval_handoff_json TEXT;
CREATE INDEX auto_rebase_review_output ON auto_rebase (repo, pr, new_head_sha, base_sha)
WHERE outcome = 'rebased' AND approval_handoff_json IS NOT NULL;

-- name: put-auto-rebase-review-handoff!
UPDATE auto_rebase SET approval_handoff_json = :handoff
WHERE id = :id AND outcome = 'rebased';

-- name: auto-rebase-review-handoffs
SELECT * FROM auto_rebase
WHERE repo = :repo AND watch_id = :watch_id AND pr = :pr AND new_head_sha = :head_sha
  AND base_sha = :base_sha AND outcome = 'rebased' AND approval_handoff_json IS NOT NULL;


-- name: migration_0051_scout_requests#
CREATE TABLE scout_request (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    question TEXT NOT NULL,
    paths TEXT NOT NULL,
    item TEXT,
    ref TEXT NOT NULL,
    plan_root_id TEXT,
    queued_at TEXT NOT NULL,
    activation_id TEXT UNIQUE,
    head_sha TEXT,
    slot INTEGER,
    started_at TEXT,
    finished_at TEXT,
    outcome TEXT NOT NULL DEFAULT 'queued'
);
CREATE UNIQUE INDEX scout_outstanding ON scout_request (watch_id)
WHERE outcome IN ('queued', 'running');

-- name: insert-scout-request<!
INSERT INTO scout_request (watch_id, question, paths, item, ref, plan_root_id, queued_at)
VALUES (:watch_id, :question, :paths, :item, :ref, :plan_root_id, :queued_at);

-- name: outstanding-scout?
SELECT * FROM scout_request
WHERE watch_id = :watch_id AND outcome IN ('queued', 'running');

-- name: scout-activation?
SELECT * FROM scout_request
WHERE activation_id = :activation_id;

-- name: start-scout!
UPDATE scout_request
SET outcome = 'running', activation_id = :activation_id, head_sha = :head_sha, slot = :slot, started_at = :started_at
WHERE id = :id AND outcome = 'queued';

-- name: finish-scout!
UPDATE scout_request SET outcome = :outcome, finished_at = :finished_at
WHERE id = :id AND outcome IN ('queued', 'running');

-- name: migration_0052_watchdog_handoffs#
CREATE TABLE watchdog_handoff (
    watch_id TEXT NOT NULL,
    alarm_key TEXT NOT NULL,
    queued_at TEXT NOT NULL,
    dossier TEXT NOT NULL,
    PRIMARY KEY (watch_id, alarm_key)
);

-- name: queue-watchdog-handoff!
INSERT INTO watchdog_handoff (watch_id, alarm_key, queued_at, dossier)
VALUES (:watch_id, :alarm_key, :queued_at, :dossier)
ON CONFLICT (watch_id, alarm_key) DO UPDATE SET dossier = excluded.dossier;

-- name: next-watchdog-handoff?
SELECT * FROM watchdog_handoff WHERE watch_id = :watch_id
ORDER BY queued_at, alarm_key LIMIT 1;

-- name: complete-watchdog-handoff!
DELETE FROM watchdog_handoff WHERE watch_id = :watch_id AND alarm_key = :alarm_key;

-- name: migration_0053_direct_replay_push_started#
ALTER TABLE auto_rebase ADD COLUMN push_started INTEGER NOT NULL DEFAULT 0;

-- name: mark-auto-rebase-push-started!
UPDATE auto_rebase SET push_started = 1 WHERE id = :id;

-- name: auto-rebase-push-for-head?
-- A base advance does not make a potentially superseded head safe to review.
SELECT finished_at FROM auto_rebase
WHERE repo = :repo AND pr = :pr AND head_sha = :head_sha AND push_started = 1
ORDER BY finished_at LIMIT 1;

-- name: migration_0054_watch_activation#
-- Keep recovery discovery and runner reaping on the same set of activation kinds.
CREATE VIEW watch_activation (activation_id, watch_id, state, finished_at) AS
SELECT activation_id, watch_id, state, finished_at FROM watch_case
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM mend_case
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM supervisor_head WHERE state <> 'hibernated'
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM watchdog_audit
UNION ALL
SELECT activation_id, watch_id, outcome, finished_at FROM spare_search
UNION ALL
SELECT activation_id, watch_id, outcome, finished_at FROM scout_request WHERE activation_id IS NOT NULL
UNION ALL
SELECT activation_id, watch_id, CASE WHEN retired_at IS NULL THEN 'running' ELSE 'retired' END, retired_at
FROM trusted_refresh WHERE activation_id IS NOT NULL AND (state = 'resolving' OR retired_at IS NOT NULL);

-- name: migration_0055_dispatch_bookkeeping#
-- An older dispatcher may resume after a failed release activation. Keep both sets of tables
-- writable by their respective binaries, with paired triggers keeping each write atomic.
-- Retire the bridge only when releases using the old names are no longer rollback targets.
-- Leave the transaction open: Queries.migrate records the migration and commits it together
-- with the new schema and rows. The first CREATE acquires the write lock before the copy.
BEGIN;

CREATE TABLE dispatch_head (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    state TEXT NOT NULL,
    session_root TEXT NOT NULL DEFAULT '',
    detail TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    finished_at TEXT,
    goal_digest TEXT
);

CREATE TABLE dispatch_task (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    title TEXT NOT NULL,
    brief TEXT NOT NULL,
    base TEXT NOT NULL,
    state TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    closed_at TEXT,
    pr INTEGER,
    incident_identity TEXT NOT NULL DEFAULT '',
    plan_root_id TEXT,
    PRIMARY KEY (watch_id, task)
);

CREATE TABLE dispatch_branch (
    watch_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    base TEXT NOT NULL,
    sha TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, branch)
);

CREATE TABLE dispatch_event (
    watch_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    at TEXT NOT NULL,
    "text" TEXT NOT NULL,
    delivered_at TEXT,
    ambient INTEGER NOT NULL DEFAULT 0,
    plan_root_id TEXT,
    PRIMARY KEY (watch_id, seq)
);

CREATE TABLE dispatch_pull (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    signature TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr)
);

CREATE TABLE dispatch_child (
    watch_id TEXT NOT NULL,
    child TEXT NOT NULL,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL,
    PRIMARY KEY (watch_id, child)
);

CREATE TABLE dispatch_task_test_policy (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    PRIMARY KEY (watch_id, task),
    FOREIGN KEY (watch_id, task) REFERENCES dispatch_task (watch_id, task) ON DELETE CASCADE
);

CREATE TABLE dispatch_task_slice (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    item TEXT NOT NULL,
    row_label TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    PRIMARY KEY (watch_id, task, item, row_label)
);

CREATE TABLE dispatch_ci_rerun (
    watch_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    run_ids TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, pr, head_sha)
);

CREATE UNIQUE INDEX dispatch_open_incident ON dispatch_task (watch_id, incident_identity)
WHERE state = 'open' AND incident_identity <> '';

CREATE INDEX dispatch_task_slice_by_watch_base ON dispatch_task_slice (watch_id, base_ref, item);

INSERT INTO dispatch_head (
    rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest
)
SELECT
    rowid,
    activation_id,
    watch_id,
    state,
    session_root,
    detail,
    started_at,
    finished_at,
    goal_digest
FROM supervisor_head;

INSERT INTO dispatch_task (
    watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity, plan_root_id
)
SELECT
    watch_id,
    task,
    title,
    brief,
    base,
    state,
    detail,
    created_at,
    closed_at,
    pr,
    incident_identity,
    plan_root_id
FROM supervisor_task;

INSERT INTO dispatch_branch (watch_id, branch, base, sha, created_at)
SELECT
    watch_id,
    branch,
    base,
    sha,
    created_at
FROM supervisor_branch;

INSERT INTO dispatch_event (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id)
SELECT
    watch_id,
    seq,
    at,
    "text",
    delivered_at,
    ambient,
    plan_root_id
FROM supervisor_event;

INSERT INTO dispatch_pull (watch_id, pr, signature)
SELECT
    watch_id,
    pr,
    signature
FROM supervisor_pull;

INSERT INTO dispatch_child (watch_id, child, created_at, state)
SELECT
    watch_id,
    child,
    created_at,
    state
FROM supervisor_child;

INSERT INTO dispatch_task_test_policy (watch_id, task)
SELECT
    watch_id,
    task
FROM supervisor_task_test_policy;

INSERT INTO dispatch_task_slice (watch_id, task, item, row_label, base_ref)
SELECT
    watch_id,
    task,
    item,
    row_label,
    base_ref
FROM supervisor_task_slice;

INSERT INTO dispatch_ci_rerun (watch_id, pr, head_sha, run_ids, reason, created_at)
SELECT
    watch_id,
    pr,
    head_sha,
    run_ids,
    reason,
    created_at
FROM supervisor_ci_rerun;

-- Paired writes stop when the counterpart is already present, current, or gone. This
-- works with recursive triggers on or off, including deletes cascading through task policy.
-- Use INSERT/UPSERT, UPDATE, and DELETE, not REPLACE (which can skip delete triggers).
-- The head uses rowid to mirror even historical rows with SQLite's nullable TEXT primary key.
CREATE TRIGGER dispatch_bridge_head_to_current_insert AFTER INSERT ON supervisor_head
BEGIN
    INSERT INTO dispatch_head (
        rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest
    )
    VALUES (
        NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
        NEW.finished_at, NEW.goal_digest
    )
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_head_to_current_update AFTER UPDATE ON supervisor_head
BEGIN
    UPDATE dispatch_head
    SET (rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest) =
        (
            NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
            NEW.finished_at, NEW.goal_digest
        )
    WHERE rowid = OLD.rowid
        AND (rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest) IS NOT
        (
            NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
            NEW.finished_at, NEW.goal_digest
        );
END;

CREATE TRIGGER dispatch_bridge_head_to_current_delete AFTER DELETE ON supervisor_head
BEGIN
    DELETE FROM dispatch_head
    WHERE rowid = OLD.rowid;
END;

CREATE TRIGGER dispatch_bridge_head_to_previous_insert AFTER INSERT ON dispatch_head
BEGIN
    INSERT INTO supervisor_head (
        rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest
    )
    VALUES (
        NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
        NEW.finished_at, NEW.goal_digest
    )
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_head_to_previous_update AFTER UPDATE ON dispatch_head
BEGIN
    UPDATE supervisor_head
    SET (rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest) =
        (
            NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
            NEW.finished_at, NEW.goal_digest
        )
    WHERE rowid = OLD.rowid
        AND (rowid, activation_id, watch_id, state, session_root, detail, started_at, finished_at, goal_digest) IS NOT
        (
            NEW.rowid, NEW.activation_id, NEW.watch_id, NEW.state, NEW.session_root, NEW.detail, NEW.started_at,
            NEW.finished_at, NEW.goal_digest
        );
END;

CREATE TRIGGER dispatch_bridge_head_to_previous_delete AFTER DELETE ON dispatch_head
BEGIN
    DELETE FROM supervisor_head
    WHERE rowid = OLD.rowid;
END;

CREATE TRIGGER dispatch_bridge_task_to_current_insert AFTER INSERT ON supervisor_task
BEGIN
    INSERT INTO dispatch_task (
        watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
        plan_root_id
    )
    VALUES (
        NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
        NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
    )
    ON CONFLICT (watch_id, task) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_to_current_update AFTER UPDATE ON supervisor_task
BEGIN
    UPDATE dispatch_task
    SET (
        watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
        plan_root_id
    ) =
        (
            NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
            NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
        )
    WHERE watch_id = OLD.watch_id AND task = OLD.task
        AND (
            watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
            plan_root_id
        ) IS NOT
        (
            NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
            NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
        );
END;

CREATE TRIGGER dispatch_bridge_task_to_current_delete AFTER DELETE ON supervisor_task
BEGIN
    DELETE FROM dispatch_task
    WHERE watch_id = OLD.watch_id AND task = OLD.task;
END;

CREATE TRIGGER dispatch_bridge_task_to_previous_insert AFTER INSERT ON dispatch_task
BEGIN
    INSERT INTO supervisor_task (
        watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
        plan_root_id
    )
    VALUES (
        NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
        NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
    )
    ON CONFLICT (watch_id, task) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_to_previous_update AFTER UPDATE ON dispatch_task
BEGIN
    UPDATE supervisor_task
    SET (
        watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
        plan_root_id
    ) =
        (
            NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
            NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
        )
    WHERE watch_id = OLD.watch_id AND task = OLD.task
        AND (
            watch_id, task, title, brief, base, state, detail, created_at, closed_at, pr, incident_identity,
            plan_root_id
        ) IS NOT
        (
            NEW.watch_id, NEW.task, NEW.title, NEW.brief, NEW.base, NEW.state, NEW.detail, NEW.created_at,
            NEW.closed_at, NEW.pr, NEW.incident_identity, NEW.plan_root_id
        );
END;

CREATE TRIGGER dispatch_bridge_task_to_previous_delete AFTER DELETE ON dispatch_task
BEGIN
    DELETE FROM supervisor_task
    WHERE watch_id = OLD.watch_id AND task = OLD.task;
END;

CREATE TRIGGER dispatch_bridge_branch_to_current_insert AFTER INSERT ON supervisor_branch
BEGIN
    INSERT INTO dispatch_branch (watch_id, branch, base, sha, created_at)
    VALUES (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at)
    ON CONFLICT (watch_id, branch) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_branch_to_current_update AFTER UPDATE ON supervisor_branch
BEGIN
    UPDATE dispatch_branch
    SET (watch_id, branch, base, sha, created_at) =
        (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at)
    WHERE watch_id = OLD.watch_id AND branch = OLD.branch
        AND (watch_id, branch, base, sha, created_at) IS NOT
        (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at);
END;

CREATE TRIGGER dispatch_bridge_branch_to_current_delete AFTER DELETE ON supervisor_branch
BEGIN
    DELETE FROM dispatch_branch
    WHERE watch_id = OLD.watch_id AND branch = OLD.branch;
END;

CREATE TRIGGER dispatch_bridge_branch_to_previous_insert AFTER INSERT ON dispatch_branch
BEGIN
    INSERT INTO supervisor_branch (watch_id, branch, base, sha, created_at)
    VALUES (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at)
    ON CONFLICT (watch_id, branch) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_branch_to_previous_update AFTER UPDATE ON dispatch_branch
BEGIN
    UPDATE supervisor_branch
    SET (watch_id, branch, base, sha, created_at) =
        (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at)
    WHERE watch_id = OLD.watch_id AND branch = OLD.branch
        AND (watch_id, branch, base, sha, created_at) IS NOT
        (NEW.watch_id, NEW.branch, NEW.base, NEW.sha, NEW.created_at);
END;

CREATE TRIGGER dispatch_bridge_branch_to_previous_delete AFTER DELETE ON dispatch_branch
BEGIN
    DELETE FROM supervisor_branch
    WHERE watch_id = OLD.watch_id AND branch = OLD.branch;
END;

CREATE TRIGGER dispatch_bridge_event_to_current_insert AFTER INSERT ON supervisor_event
BEGIN
    INSERT INTO dispatch_event (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id)
    VALUES (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id)
    ON CONFLICT (watch_id, seq) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_event_to_current_update AFTER UPDATE ON supervisor_event
BEGIN
    UPDATE dispatch_event
    SET (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id) =
        (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id)
    WHERE watch_id = OLD.watch_id AND seq = OLD.seq
        AND (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id) IS NOT
        (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id);
END;

CREATE TRIGGER dispatch_bridge_event_to_current_delete AFTER DELETE ON supervisor_event
BEGIN
    DELETE FROM dispatch_event
    WHERE watch_id = OLD.watch_id AND seq = OLD.seq;
END;

CREATE TRIGGER dispatch_bridge_event_to_previous_insert AFTER INSERT ON dispatch_event
BEGIN
    INSERT INTO supervisor_event (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id)
    VALUES (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id)
    ON CONFLICT (watch_id, seq) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_event_to_previous_update AFTER UPDATE ON dispatch_event
BEGIN
    UPDATE supervisor_event
    SET (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id) =
        (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id)
    WHERE watch_id = OLD.watch_id AND seq = OLD.seq
        AND (watch_id, seq, at, "text", delivered_at, ambient, plan_root_id) IS NOT
        (NEW.watch_id, NEW.seq, NEW.at, NEW."text", NEW.delivered_at, NEW.ambient, NEW.plan_root_id);
END;

CREATE TRIGGER dispatch_bridge_event_to_previous_delete AFTER DELETE ON dispatch_event
BEGIN
    DELETE FROM supervisor_event
    WHERE watch_id = OLD.watch_id AND seq = OLD.seq;
END;

CREATE TRIGGER dispatch_bridge_pull_to_current_insert AFTER INSERT ON supervisor_pull
BEGIN
    INSERT INTO dispatch_pull (watch_id, pr, signature)
    VALUES (NEW.watch_id, NEW.pr, NEW.signature)
    ON CONFLICT (watch_id, pr) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_pull_to_current_update AFTER UPDATE ON supervisor_pull
BEGIN
    UPDATE dispatch_pull
    SET (watch_id, pr, signature) =
        (NEW.watch_id, NEW.pr, NEW.signature)
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr
        AND (watch_id, pr, signature) IS NOT
        (NEW.watch_id, NEW.pr, NEW.signature);
END;

CREATE TRIGGER dispatch_bridge_pull_to_current_delete AFTER DELETE ON supervisor_pull
BEGIN
    DELETE FROM dispatch_pull
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr;
END;

CREATE TRIGGER dispatch_bridge_pull_to_previous_insert AFTER INSERT ON dispatch_pull
BEGIN
    INSERT INTO supervisor_pull (watch_id, pr, signature)
    VALUES (NEW.watch_id, NEW.pr, NEW.signature)
    ON CONFLICT (watch_id, pr) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_pull_to_previous_update AFTER UPDATE ON dispatch_pull
BEGIN
    UPDATE supervisor_pull
    SET (watch_id, pr, signature) =
        (NEW.watch_id, NEW.pr, NEW.signature)
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr
        AND (watch_id, pr, signature) IS NOT
        (NEW.watch_id, NEW.pr, NEW.signature);
END;

CREATE TRIGGER dispatch_bridge_pull_to_previous_delete AFTER DELETE ON dispatch_pull
BEGIN
    DELETE FROM supervisor_pull
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr;
END;

CREATE TRIGGER dispatch_bridge_child_to_current_insert AFTER INSERT ON supervisor_child
BEGIN
    INSERT INTO dispatch_child (watch_id, child, created_at, state)
    VALUES (NEW.watch_id, NEW.child, NEW.created_at, NEW.state)
    ON CONFLICT (watch_id, child) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_child_to_current_update AFTER UPDATE ON supervisor_child
BEGIN
    UPDATE dispatch_child
    SET (watch_id, child, created_at, state) =
        (NEW.watch_id, NEW.child, NEW.created_at, NEW.state)
    WHERE watch_id = OLD.watch_id AND child = OLD.child
        AND (watch_id, child, created_at, state) IS NOT
        (NEW.watch_id, NEW.child, NEW.created_at, NEW.state);
END;

CREATE TRIGGER dispatch_bridge_child_to_current_delete AFTER DELETE ON supervisor_child
BEGIN
    DELETE FROM dispatch_child
    WHERE watch_id = OLD.watch_id AND child = OLD.child;
END;

CREATE TRIGGER dispatch_bridge_child_to_previous_insert AFTER INSERT ON dispatch_child
BEGIN
    INSERT INTO supervisor_child (watch_id, child, created_at, state)
    VALUES (NEW.watch_id, NEW.child, NEW.created_at, NEW.state)
    ON CONFLICT (watch_id, child) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_child_to_previous_update AFTER UPDATE ON dispatch_child
BEGIN
    UPDATE supervisor_child
    SET (watch_id, child, created_at, state) =
        (NEW.watch_id, NEW.child, NEW.created_at, NEW.state)
    WHERE watch_id = OLD.watch_id AND child = OLD.child
        AND (watch_id, child, created_at, state) IS NOT
        (NEW.watch_id, NEW.child, NEW.created_at, NEW.state);
END;

CREATE TRIGGER dispatch_bridge_child_to_previous_delete AFTER DELETE ON dispatch_child
BEGIN
    DELETE FROM supervisor_child
    WHERE watch_id = OLD.watch_id AND child = OLD.child;
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_current_insert AFTER INSERT ON supervisor_task_test_policy
BEGIN
    INSERT INTO dispatch_task_test_policy (watch_id, task)
    VALUES (NEW.watch_id, NEW.task)
    ON CONFLICT (watch_id, task) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_current_update AFTER UPDATE ON supervisor_task_test_policy
BEGIN
    UPDATE dispatch_task_test_policy
    SET (watch_id, task) =
        (NEW.watch_id, NEW.task)
    WHERE watch_id = OLD.watch_id AND task = OLD.task
        AND (watch_id, task) IS NOT
        (NEW.watch_id, NEW.task);
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_current_delete AFTER DELETE ON supervisor_task_test_policy
BEGIN
    DELETE FROM dispatch_task_test_policy
    WHERE watch_id = OLD.watch_id AND task = OLD.task;
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_previous_insert AFTER INSERT ON dispatch_task_test_policy
BEGIN
    INSERT INTO supervisor_task_test_policy (watch_id, task)
    VALUES (NEW.watch_id, NEW.task)
    ON CONFLICT (watch_id, task) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_previous_update AFTER UPDATE ON dispatch_task_test_policy
BEGIN
    UPDATE supervisor_task_test_policy
    SET (watch_id, task) =
        (NEW.watch_id, NEW.task)
    WHERE watch_id = OLD.watch_id AND task = OLD.task
        AND (watch_id, task) IS NOT
        (NEW.watch_id, NEW.task);
END;

CREATE TRIGGER dispatch_bridge_task_test_policy_to_previous_delete AFTER DELETE ON dispatch_task_test_policy
BEGIN
    DELETE FROM supervisor_task_test_policy
    WHERE watch_id = OLD.watch_id AND task = OLD.task;
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_current_insert AFTER INSERT ON supervisor_task_slice
BEGIN
    INSERT INTO dispatch_task_slice (watch_id, task, item, row_label, base_ref)
    VALUES (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref)
    ON CONFLICT (watch_id, task, item, row_label) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_current_update AFTER UPDATE ON supervisor_task_slice
BEGIN
    UPDATE dispatch_task_slice
    SET (watch_id, task, item, row_label, base_ref) =
        (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref)
    WHERE watch_id = OLD.watch_id AND task = OLD.task AND item = OLD.item AND row_label = OLD.row_label
        AND (watch_id, task, item, row_label, base_ref) IS NOT
        (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref);
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_current_delete AFTER DELETE ON supervisor_task_slice
BEGIN
    DELETE FROM dispatch_task_slice
    WHERE watch_id = OLD.watch_id AND task = OLD.task AND item = OLD.item AND row_label = OLD.row_label;
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_previous_insert AFTER INSERT ON dispatch_task_slice
BEGIN
    INSERT INTO supervisor_task_slice (watch_id, task, item, row_label, base_ref)
    VALUES (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref)
    ON CONFLICT (watch_id, task, item, row_label) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_previous_update AFTER UPDATE ON dispatch_task_slice
BEGIN
    UPDATE supervisor_task_slice
    SET (watch_id, task, item, row_label, base_ref) =
        (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref)
    WHERE watch_id = OLD.watch_id AND task = OLD.task AND item = OLD.item AND row_label = OLD.row_label
        AND (watch_id, task, item, row_label, base_ref) IS NOT
        (NEW.watch_id, NEW.task, NEW.item, NEW.row_label, NEW.base_ref);
END;

CREATE TRIGGER dispatch_bridge_task_slice_to_previous_delete AFTER DELETE ON dispatch_task_slice
BEGIN
    DELETE FROM supervisor_task_slice
    WHERE watch_id = OLD.watch_id AND task = OLD.task AND item = OLD.item AND row_label = OLD.row_label;
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_current_insert AFTER INSERT ON supervisor_ci_rerun
BEGIN
    INSERT INTO dispatch_ci_rerun (watch_id, pr, head_sha, run_ids, reason, created_at)
    VALUES (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at)
    ON CONFLICT (watch_id, pr, head_sha) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_current_update AFTER UPDATE ON supervisor_ci_rerun
BEGIN
    UPDATE dispatch_ci_rerun
    SET (watch_id, pr, head_sha, run_ids, reason, created_at) =
        (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at)
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr AND head_sha = OLD.head_sha
        AND (watch_id, pr, head_sha, run_ids, reason, created_at) IS NOT
        (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at);
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_current_delete AFTER DELETE ON supervisor_ci_rerun
BEGIN
    DELETE FROM dispatch_ci_rerun
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr AND head_sha = OLD.head_sha;
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_previous_insert AFTER INSERT ON dispatch_ci_rerun
BEGIN
    INSERT INTO supervisor_ci_rerun (watch_id, pr, head_sha, run_ids, reason, created_at)
    VALUES (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at)
    ON CONFLICT (watch_id, pr, head_sha) DO NOTHING;
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_previous_update AFTER UPDATE ON dispatch_ci_rerun
BEGIN
    UPDATE supervisor_ci_rerun
    SET (watch_id, pr, head_sha, run_ids, reason, created_at) =
        (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at)
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr AND head_sha = OLD.head_sha
        AND (watch_id, pr, head_sha, run_ids, reason, created_at) IS NOT
        (NEW.watch_id, NEW.pr, NEW.head_sha, NEW.run_ids, NEW.reason, NEW.created_at);
END;

CREATE TRIGGER dispatch_bridge_ci_rerun_to_previous_delete AFTER DELETE ON dispatch_ci_rerun
BEGIN
    DELETE FROM supervisor_ci_rerun
    WHERE watch_id = OLD.watch_id AND pr = OLD.pr AND head_sha = OLD.head_sha;
END;

-- Use neutral storage for recovery; heads written by the previous binary are mirrored too.
DROP VIEW watch_activation;
CREATE VIEW watch_activation (activation_id, watch_id, state, finished_at) AS
SELECT activation_id, watch_id, state, finished_at FROM watch_case
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM mend_case
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM dispatch_head WHERE state <> 'hibernated'
UNION ALL
SELECT activation_id, watch_id, state, finished_at FROM watchdog_audit
UNION ALL
SELECT activation_id, watch_id, outcome, finished_at FROM spare_search
UNION ALL
SELECT activation_id, watch_id, outcome, finished_at FROM scout_request WHERE activation_id IS NOT NULL
UNION ALL
SELECT activation_id, watch_id, CASE WHEN retired_at IS NULL THEN 'running' ELSE 'retired' END, retired_at
FROM trusted_refresh WHERE activation_id IS NOT NULL AND (state = 'resolving' OR retired_at IS NOT NULL);

-- name: migration_0056_dispatch_task_plan_assignment#
-- Only insert at task creation. NULL distinguishes legacy tasks from a captured empty selection.
ALTER TABLE dispatch_task ADD COLUMN plan_assignment_json TEXT;

-- name: migration_0059_embedding_cache#
CREATE TABLE embedding_cache (
    embedding_space TEXT NOT NULL,
    text_sha256 TEXT NOT NULL CHECK (length(text_sha256) = 64 AND text_sha256 NOT GLOB '*[^0-9a-f]*'),
    dim INTEGER NOT NULL CHECK (typeof(dim) = 'integer' AND dim BETWEEN 1 AND 8192),
    vector_blob BLOB NOT NULL CHECK (typeof(vector_blob) = 'blob' AND length(vector_blob) = 4 * dim),
    created_at TEXT NOT NULL,
    last_used_at TEXT NOT NULL,
    PRIMARY KEY (embedding_space, text_sha256)
);
CREATE INDEX embedding_cache_lru ON embedding_cache (last_used_at, embedding_space, text_sha256);

-- name: cached-embedding?
SELECT dim, vector_blob FROM embedding_cache
WHERE embedding_space = :embedding_space AND text_sha256 = :text_sha256;

-- name: insert-embedding!
INSERT INTO embedding_cache (embedding_space, text_sha256, dim, vector_blob, created_at, last_used_at)
VALUES (:embedding_space, :text_sha256, :dim, :vector_blob, :now, :now)
ON CONFLICT (embedding_space, text_sha256) DO NOTHING;

-- name: touch-embedding!
UPDATE embedding_cache SET last_used_at = max(last_used_at, :now)
WHERE embedding_space = :embedding_space AND text_sha256 = :text_sha256;

-- name: prune-embeddings!
DELETE FROM embedding_cache WHERE (embedding_space, text_sha256) IN (
    SELECT embedding_space, text_sha256 FROM embedding_cache
    WHERE (embedding_space, text_sha256) NOT IN (
        SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]') FROM json_each(:protected_json)
    )
    AND (embedding_space, text_sha256) NOT IN (SELECT embedding_space, text_sha256 FROM workflow_embedding_ref)
    ORDER BY last_used_at, embedding_space, text_sha256
    LIMIT max(0, (SELECT count(*) FROM embedding_cache) - :max_entries)
);

-- name: migration_0060_mend_observation_draft#
-- A live pull refused a follow-up that would acquire a visible hold.
ALTER TABLE mend_observation ADD COLUMN draft_pr INTEGER;

-- name: migration_0061_workflow_host_effects#
-- A retained read can outlive all document rows. Keep one revision high-water
-- mark per storm, independent of document TTL and run retention.
CREATE TABLE storm_document_clock (
    storm_id TEXT NOT NULL PRIMARY KEY,
    last_rev INTEGER NOT NULL CHECK (typeof(last_rev) = 'integer' AND last_rev > 0)
);

CREATE TABLE storm_document (
    storm_id TEXT NOT NULL,
    collection TEXT NOT NULL,
    doc_id TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    sort_key TEXT NOT NULL,
    schema_ver INTEGER NOT NULL,
    rev INTEGER NOT NULL CHECK (typeof(rev) = 'integer' AND rev > 0),
    run_id TEXT NOT NULL,
    doc_json TEXT NOT NULL CHECK (json_valid(doc_json)),
    doc_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT,
    PRIMARY KEY (storm_id, collection, doc_id)
);
CREATE INDEX storm_document_partition ON storm_document (storm_id, collection, partition_key, sort_key DESC);
CREATE INDEX storm_document_updated ON storm_document (storm_id, collection, updated_at DESC);
CREATE INDEX storm_document_run ON storm_document (run_id, collection);
CREATE INDEX storm_document_expiry ON storm_document (expires_at) WHERE expires_at IS NOT NULL;

-- Advance only on a real change, in the same transaction as the receipt.
CREATE TRIGGER storm_document_clock_insert AFTER INSERT ON storm_document BEGIN
    INSERT INTO storm_document_clock (storm_id, last_rev) VALUES (NEW.storm_id, NEW.rev)
    ON CONFLICT (storm_id) DO UPDATE SET last_rev = excluded.last_rev;
END;
CREATE TRIGGER storm_document_clock_update AFTER UPDATE ON storm_document BEGIN
    UPDATE storm_document_clock SET last_rev = NEW.rev WHERE storm_id = NEW.storm_id;
END;

CREATE TABLE workflow_host_effect (
    run_id TEXT NOT NULL REFERENCES review_run (id) ON DELETE CASCADE,
    future_key TEXT NOT NULL,
    effect_name TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'settled')),
    receipt_json TEXT CHECK (json_valid(receipt_json)),
    settled_at TEXT,
    CHECK ((status = 'pending' AND effect_name = 'embed' AND receipt_json IS NULL AND settled_at IS NULL)
        OR (status = 'settled' AND receipt_json IS NOT NULL AND settled_at IS NOT NULL)),
    PRIMARY KEY (run_id, future_key)
);

CREATE VIEW workflow_embedding_ref AS
SELECT json_extract(effect.receipt_json, '$.embedding_space') AS embedding_space, hashes.value AS text_sha256
FROM workflow_host_effect AS effect, json_each(effect.receipt_json, '$.text_hashes') AS hashes
WHERE effect.effect_name = 'embed' AND effect.status = 'settled';

-- name: bind-workflow-host-run?
SELECT state FROM review_run WHERE id = :run_id AND watch_id = :storm_id;

-- name: workflow-host-effects
-- Plans verify fingerprints without re-reading potentially large read receipts.
SELECT future_key, effect_name, request_hash
FROM workflow_host_effect WHERE run_id = :run_id ORDER BY future_key;

-- name: workflow-host-effect?
SELECT effect_name, request_hash, status, receipt_json FROM workflow_host_effect
WHERE run_id = :run_id AND future_key = :future_key;

-- name: journal-workflow-host-effect!
INSERT INTO workflow_host_effect (run_id, future_key, effect_name, request_hash, status, receipt_json, settled_at)
VALUES (:run_id, :future_key, :effect_name, :request_hash,
        CASE WHEN :receipt_json IS NULL THEN 'pending' ELSE 'settled' END, :receipt_json, :settled_at);

-- name: settle-workflow-host-effect!
UPDATE workflow_host_effect SET status = 'settled', receipt_json = :receipt_json, settled_at = :now
WHERE run_id = :run_id AND future_key = :future_key AND status = 'pending';

-- name: begin-workflow-host-write!
BEGIN IMMEDIATE;

-- name: storm-document?
SELECT doc_id, partition_key, sort_key, schema_ver, rev, run_id, doc_json, doc_sha256, created_at, updated_at, expires_at
FROM storm_document WHERE storm_id = :storm_id AND collection = :collection AND doc_id = :doc_id;

-- name: write-storm-document!
INSERT INTO storm_document (
    storm_id, collection, doc_id, partition_key, sort_key, schema_ver, rev, run_id,
    doc_json, doc_sha256, created_at, updated_at, expires_at
)
VALUES (:storm_id, :collection, :doc_id, :partition_key, :sort_key, :schema_ver,
        COALESCE((SELECT last_rev FROM storm_document_clock WHERE storm_id = :storm_id), 0) + 1, :run_id,
        :doc_json, :doc_sha256, :now, :now, :expires_at)
ON CONFLICT (storm_id, collection, doc_id) DO UPDATE SET
    partition_key = excluded.partition_key, sort_key = excluded.sort_key, schema_ver = excluded.schema_ver,
    rev = excluded.rev, run_id = excluded.run_id, doc_json = excluded.doc_json,
    doc_sha256 = excluded.doc_sha256, updated_at = excluded.updated_at, expires_at = excluded.expires_at
WHERE storm_document.doc_sha256 != excluded.doc_sha256 OR storm_document.partition_key != excluded.partition_key
   OR storm_document.sort_key != excluded.sort_key OR storm_document.schema_ver != excluded.schema_ver
   OR storm_document.expires_at IS NOT excluded.expires_at;

-- name: query-storm-documents
WITH predicates AS MATERIALIZED (
    SELECT json_extract(value, '$.path') AS path, json_extract(value, '$.op') AS op,
           json_extract(value, '$.args') AS args FROM json_each(:predicates)
)
SELECT doc_id, partition_key, sort_key, schema_ver, rev, run_id, doc_json, doc_sha256, created_at, updated_at, expires_at
FROM storm_document AS doc
WHERE storm_id = :storm_id AND collection = :collection
  AND (expires_at IS NULL OR expires_at > :now)
  AND (:partition_key IS NULL OR partition_key = :partition_key)
  AND (:sort_prefix IS NULL OR instr(sort_key, :sort_prefix) = 1)
  AND (:sort_gt IS NULL OR sort_key > :sort_gt) AND (:sort_gte IS NULL OR sort_key >= :sort_gte)
  AND (:sort_lt IS NULL OR sort_key < :sort_lt) AND (:sort_lte IS NULL OR sort_key <= :sort_lte)
  AND NOT EXISTS (
      SELECT 1 FROM predicates AS p
      WHERE NOT CASE p.op
        WHEN '$exists' THEN (json_type(doc.doc_json, p.path) IS NOT NULL) = json_extract(p.args, '$[0]')
        ELSE (p.op IN ('$ne', '$nin')) != EXISTS (
            SELECT 1 FROM json_each(p.args) AS arg
            WHERE (json_type(doc.doc_json, p.path) = arg.type OR (
                json_type(doc.doc_json, p.path) IN ('integer', 'real') AND arg.type IN ('integer', 'real')
            )) AND CASE p.op
              WHEN '$gt' THEN json_extract(doc.doc_json, p.path) > arg.value
              WHEN '$gte' THEN json_extract(doc.doc_json, p.path) >= arg.value
              WHEN '$lt' THEN json_extract(doc.doc_json, p.path) < arg.value
              WHEN '$lte' THEN json_extract(doc.doc_json, p.path) <= arg.value
              WHEN '$prefix' THEN instr(json_extract(doc.doc_json, p.path), arg.value) = 1
              ELSE json_extract(doc.doc_json, p.path) IS arg.value
            END
        )
      END
  )
ORDER BY sort_key DESC, doc_id ASC
LIMIT :limit;

-- name: count-expired-storm-documents?
SELECT count(*) AS total FROM storm_document WHERE expires_at <= :now;

-- name: delete-expired-storm-documents!
DELETE FROM storm_document WHERE expires_at <= :now;

-- name: count-prunable-workflow-embeddings?
SELECT min(
    max(0, (SELECT count(*) FROM embedding_cache) - :max_entries),
    (SELECT count(*) FROM embedding_cache WHERE (embedding_space, text_sha256) NOT IN (
        SELECT embedding_space, text_sha256 FROM workflow_embedding_ref
    ))
) AS total;

-- name: migration_0062_activation_packet_profile#
-- Old binaries' managed startup requires watch_packet to still be a table, not a view.
-- Keep it as a rollback mirror for the lifetime of those binaries. Packets are written once.
-- Queries.migrate commits the backfill, triggers and migration receipt together.
BEGIN IMMEDIATE;

CREATE TABLE activation_packet (
    activation_id TEXT PRIMARY KEY NOT NULL,
    graph_revision INTEGER NOT NULL,
    actor_profile_revision INTEGER NOT NULL,
    actor TEXT NOT NULL,
    prompt TEXT NOT NULL
);

-- The rollback table keeps the frozen five-column order from migration_0002.
INSERT INTO activation_packet (activation_id, graph_revision, actor_profile_revision, actor, prompt)
SELECT * FROM watch_packet;

-- The conflict clause stops the echo of a mirrored insert. Direct inserts still reject duplicates.
CREATE TRIGGER activation_packet_from_previous AFTER INSERT ON watch_packet
BEGIN
    INSERT INTO activation_packet (activation_id, graph_revision, actor_profile_revision, actor, prompt)
    VALUES (NEW.activation_id, NEW.graph_revision, NEW.persona_revision, NEW.actor, NEW.prompt)
    ON CONFLICT (activation_id) DO NOTHING;
END;

CREATE TRIGGER activation_packet_to_previous AFTER INSERT ON activation_packet
BEGIN
    INSERT INTO watch_packet
    VALUES (NEW.activation_id, NEW.graph_revision, NEW.actor_profile_revision, NEW.actor, NEW.prompt)
    ON CONFLICT (activation_id) DO NOTHING;
END;

CREATE TRIGGER activation_packet_remove_from_current AFTER DELETE ON watch_packet
BEGIN
    DELETE FROM activation_packet WHERE activation_id = OLD.activation_id;
END;

CREATE TRIGGER activation_packet_remove_from_previous AFTER DELETE ON activation_packet
BEGIN
    DELETE FROM watch_packet WHERE activation_id = OLD.activation_id;
END;


-- name: migration_0063_coordination_telemetry#
-- Keep the old physical tables for managed startup and the old cursor UPSERT.
-- The current tables and rollback mirrors are updated in the writer's transaction.
-- Commit the backfill and bridges with the generated migration receipt.
BEGIN IMMEDIATE;

CREATE TABLE coordination_duty_cursor (
    activation_id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    event_seq INTEGER NOT NULL,
    projection TEXT NOT NULL,
    idle_through REAL
);
CREATE INDEX coordination_duty_cursor_by_watch ON coordination_duty_cursor (watch_id);

CREATE TABLE coordination_duty_span (
    watch_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    started REAL NOT NULL,
    ended REAL NOT NULL,
    label TEXT NOT NULL,
    reported_s REAL
);
CREATE INDEX coordination_duty_span_by_watch_end ON coordination_duty_span (watch_id, ended);

CREATE TABLE coordination_decision_span (
    watch_id TEXT NOT NULL,
    source TEXT NOT NULL,
    scope TEXT NOT NULL,
    kind TEXT NOT NULL,
    label TEXT NOT NULL,
    since REAL NOT NULL,
    started REAL NOT NULL,
    observed REAL NOT NULL,
    PRIMARY KEY (watch_id, source, started)
);
CREATE INDEX coordination_decision_span_by_watch_observed ON coordination_decision_span (watch_id, observed);

INSERT INTO coordination_duty_cursor SELECT * FROM prime_duty_cursor;
INSERT INTO coordination_duty_span (rowid, watch_id, activation_id, kind, started, ended, label, reported_s)
SELECT rowid, * FROM prime_duty_span;
INSERT INTO coordination_decision_span SELECT * FROM prime_decision_span;

-- The cursor's watch is fixed for an activation; either release may advance its
-- checkpoint or update its idle watermark. Null-safe comparisons stop echoes.
CREATE TRIGGER coordination_cursor_from_previous_insert AFTER INSERT ON prime_duty_cursor
WHEN NOT EXISTS (SELECT 1 FROM coordination_duty_cursor WHERE activation_id = NEW.activation_id)
BEGIN
    INSERT INTO coordination_duty_cursor
    VALUES (NEW.activation_id, NEW.watch_id, NEW.event_seq, NEW.projection, NEW.idle_through);
END;

CREATE TRIGGER coordination_cursor_to_previous_insert AFTER INSERT ON coordination_duty_cursor
WHEN NOT EXISTS (SELECT 1 FROM prime_duty_cursor WHERE activation_id = NEW.activation_id)
BEGIN
    INSERT INTO prime_duty_cursor
    VALUES (NEW.activation_id, NEW.watch_id, NEW.event_seq, NEW.projection, NEW.idle_through);
END;

CREATE TRIGGER coordination_cursor_from_previous_update AFTER UPDATE ON prime_duty_cursor
BEGIN
    UPDATE coordination_duty_cursor
    SET event_seq = NEW.event_seq, projection = NEW.projection, idle_through = NEW.idle_through
    WHERE activation_id = NEW.activation_id
      AND (event_seq, projection, idle_through) IS NOT (NEW.event_seq, NEW.projection, NEW.idle_through);
END;

CREATE TRIGGER coordination_cursor_to_previous_update AFTER UPDATE ON coordination_duty_cursor
BEGIN
    UPDATE prime_duty_cursor
    SET event_seq = NEW.event_seq, projection = NEW.projection, idle_through = NEW.idle_through
    WHERE activation_id = NEW.activation_id
      AND (event_seq, projection, idle_through) IS NOT (NEW.event_seq, NEW.projection, NEW.idle_through);
END;

-- Duty spans are append-only and can have identical payloads. Mirror the rowid
-- so each append echoes once without inventing a uniqueness key for the payload.
CREATE TRIGGER coordination_span_from_previous AFTER INSERT ON prime_duty_span
WHEN NOT EXISTS (SELECT 1 FROM coordination_duty_span WHERE rowid = NEW.rowid)
BEGIN
    INSERT INTO coordination_duty_span (rowid, watch_id, activation_id, kind, started, ended, label, reported_s)
    VALUES (NEW.rowid, NEW.watch_id, NEW.activation_id, NEW.kind, NEW.started, NEW.ended, NEW.label, NEW.reported_s);
END;

CREATE TRIGGER coordination_span_to_previous AFTER INSERT ON coordination_duty_span
WHEN NOT EXISTS (SELECT 1 FROM prime_duty_span WHERE rowid = NEW.rowid)
BEGIN
    INSERT INTO prime_duty_span (rowid, watch_id, activation_id, kind, started, ended, label, reported_s)
    VALUES (NEW.rowid, NEW.watch_id, NEW.activation_id, NEW.kind, NEW.started, NEW.ended, NEW.label, NEW.reported_s);
END;

CREATE TRIGGER coordination_decision_from_previous_insert AFTER INSERT ON prime_decision_span
WHEN NOT EXISTS (SELECT 1 FROM coordination_decision_span
                 WHERE (watch_id, source, started) = (NEW.watch_id, NEW.source, NEW.started))
BEGIN
    INSERT INTO coordination_decision_span
    VALUES (NEW.watch_id, NEW.source, NEW.scope, NEW.kind, NEW.label, NEW.since, NEW.started, NEW.observed);
END;

CREATE TRIGGER coordination_decision_to_previous_insert AFTER INSERT ON coordination_decision_span
WHEN NOT EXISTS (SELECT 1 FROM prime_decision_span
                 WHERE (watch_id, source, started) = (NEW.watch_id, NEW.source, NEW.started))
BEGIN
    INSERT INTO prime_decision_span
    VALUES (NEW.watch_id, NEW.source, NEW.scope, NEW.kind, NEW.label, NEW.since, NEW.started, NEW.observed);
END;

CREATE TRIGGER coordination_decision_from_previous_extend AFTER UPDATE OF observed ON prime_decision_span
BEGIN
    UPDATE coordination_decision_span SET observed = NEW.observed
    WHERE (watch_id, source, started) = (NEW.watch_id, NEW.source, NEW.started) AND observed <> NEW.observed;
END;

CREATE TRIGGER coordination_decision_to_previous_extend AFTER UPDATE OF observed ON coordination_decision_span
BEGIN
    UPDATE prime_decision_span SET observed = NEW.observed
    WHERE (watch_id, source, started) = (NEW.watch_id, NEW.source, NEW.started) AND observed <> NEW.observed;
END;