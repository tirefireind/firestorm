-- Durable state and effect journal for Starlark pull flows.
-- name: migration_0035_flow_effects#
ALTER TABLE workflow_run RENAME TO workflow_run_v33;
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
    flow_key TEXT,
    supersession_group TEXT,
    next_replay_at TEXT
);
INSERT INTO workflow_run (
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json
)
SELECT
    id,
    watch_id,
    pr,
    head_sha,
    base_ref,
    base_sha,
    manifest_id,
    event_json,
    state,
    result_json
FROM workflow_run_v33
ORDER BY rowid;
DROP TABLE workflow_run_v33;
CREATE UNIQUE INDEX workflow_run_snapshot ON workflow_run (watch_id, pr, head_sha, base_ref, base_sha, flow_key)
WHERE state <> 'stale';
CREATE INDEX workflow_run_group ON workflow_run (watch_id, supersession_group);
CREATE TABLE workflow_effect (
    run_id TEXT NOT NULL,
    future_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (run_id, future_key)
);

-- name: workflow-run-by-id?
SELECT * FROM workflow_run
WHERE id = :id;

-- name: workflow-matching-runs
SELECT * FROM workflow_run
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_ref = :base_ref AND state <> 'stale'
ORDER BY rowid DESC;

-- name: live-workflow-runs
SELECT * FROM workflow_run
WHERE watch_id = :watch_id AND state IN ('running', 'held');

-- name: workflow-replay-due?
SELECT id FROM workflow_run
WHERE
    watch_id = :watch_id AND state IN ('running', 'held')
    AND (:freed OR next_replay_at IS NULL OR next_replay_at <= :now)
ORDER BY rowid
LIMIT 1;

-- name: defer-due-workflows!
UPDATE workflow_run SET next_replay_at = :next_replay_at
WHERE
    watch_id = :watch_id AND state IN ('running', 'held')
    AND (next_replay_at IS NULL OR next_replay_at <= :now);

-- name: schedule-workflow-replay!
UPDATE workflow_run SET next_replay_at = :next_replay_at
WHERE id = :id AND state IN ('running', 'held');

-- name: last-reviewed-workflow?
SELECT * FROM workflow_run
WHERE watch_id = :watch_id AND pr = :pr AND state = 'posted'
ORDER BY rowid DESC
LIMIT 1;

-- name: insert-workflow-run!
INSERT OR IGNORE INTO workflow_run (
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, flow_key, supersession_group
)
VALUES (
    :id, :watch_id, :pr, :head_sha, :base_ref, :base_sha, :manifest_id, :event_json, :flow_key, :supersession_group
);

-- name: supersede-workflow-group!
UPDATE workflow_run SET state = 'superseded'
WHERE
    watch_id = :watch_id AND supersession_group = :supersession_group AND id <> :id
    AND state IN ('running', 'held');

-- name: finish-workflow-run!
UPDATE workflow_run SET state = :state, result_json = :result_json
WHERE id = :id;

-- name: workflow-future?
SELECT * FROM workflow_future
WHERE activation_id = :activation_id;

-- name: workflow-futures
SELECT
    f.future_key,
    f.request_hash,
    c.activation_id,
    c.state,
    c.started_at,
    c.finished_at
FROM workflow_future AS f
INNER JOIN watch_case AS c ON f.activation_id = c.activation_id
WHERE f.run_id = :run_id
ORDER BY c.attempt;

-- name: workflow-effects
SELECT * FROM workflow_effect
WHERE run_id = :run_id;

-- name: workflow-effect?
SELECT * FROM workflow_effect
WHERE run_id = :run_id AND future_key = :future_key;

-- name: insert-workflow-effect!
INSERT OR IGNORE INTO workflow_effect (run_id, future_key, request_hash, expires_at)
VALUES (:run_id, :future_key, :request_hash, :expires_at);

-- name: insert-workflow-future!
INSERT INTO workflow_future (run_id, future_key, request_hash, activation_id)
VALUES (:run_id, :future_key, :request_hash, :activation_id);

-- name: ordinary-review-cases
SELECT c.* FROM watch_case AS c
WHERE
    c.watch_id = :watch_id AND c.pr = :pr AND c.head_sha = :head_sha
    AND c.state <> 'retired'
    AND NOT EXISTS (
        SELECT 1 FROM workflow_future AS f
        WHERE f.activation_id = c.activation_id
    )
ORDER BY c.attempt;

-- name: stale-failed-workflow-revision!
UPDATE workflow_run SET state = 'stale'
WHERE watch_id = :watch_id AND pr = :pr AND state = 'failed' AND manifest_id <> :manifest_id;

-- name: retry-workflow-run!
UPDATE workflow_run SET state = 'stale'
WHERE watch_id = :watch_id AND pr = :pr AND state IN ('no_verdict', 'failed', 'withheld', 'dry_run');

-- name: live-acceptance-decisions
SELECT * FROM workflow_run
WHERE watch_id = :watch_id AND state = 'needs_decision'
    AND json_extract(result_json, '$.consultation_id') IS NOT NULL;

-- name: acceptance-decision-runs
SELECT * FROM workflow_run
WHERE
    watch_id = :watch_id AND pr = :pr AND state IN ('needs_decision', 'stale')
    AND json_extract(result_json, '$.consultation_id') IS NOT NULL
ORDER BY rowid DESC;

-- name: retire-workflow!
UPDATE workflow_run SET state = 'stale' WHERE id = :id;
