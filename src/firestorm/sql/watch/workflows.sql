-- Durable journal for Starlark review rules.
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

-- name: migration_0057_review_journal#
-- Keep the previous release's physical tables so an in-flight dispatcher or rollback
-- can still write. The migration receipt and bridge commit together (Queries.migrate).
BEGIN IMMEDIATE;

CREATE TABLE review_run (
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
    rule_key TEXT,
    supersession_group TEXT,
    next_replay_at TEXT
);
CREATE UNIQUE INDEX review_run_snapshot ON review_run (watch_id, pr, head_sha, base_ref, base_sha, rule_key)
WHERE state <> 'stale';
CREATE INDEX review_run_group ON review_run (watch_id, supersession_group);
CREATE TABLE review_future (
    run_id TEXT NOT NULL,
    future_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    activation_id TEXT PRIMARY KEY
);
CREATE INDEX review_futures_by_run ON review_future (run_id);
CREATE TABLE review_effect (
    run_id TEXT NOT NULL,
    future_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    PRIMARY KEY (run_id, future_key)
);

-- Preserve sparse rowids: newest-run selection uses rowid, and SQLite permits
-- NULL in these historical TEXT primary keys. Copy pins and receipts verbatim.
INSERT INTO review_run (
    rowid, id, watch_id, pr, head_sha, base_ref, base_sha,
    manifest_id, event_json, state, result_json, rule_key, supersession_group, next_replay_at
)
SELECT
    rowid, id, watch_id, pr, head_sha, base_ref, base_sha,
    manifest_id, event_json, state, result_json, flow_key, supersession_group, next_replay_at
FROM workflow_run;
INSERT INTO review_future (rowid, run_id, future_key, request_hash, activation_id)
SELECT rowid, run_id, future_key, request_hash, activation_id
FROM workflow_future;
INSERT INTO review_effect (rowid, run_id, future_key, request_hash, expires_at)
SELECT rowid, run_id, future_key, request_hash, expires_at
FROM workflow_effect;

-- Mirror only the journal's write API: immutable admissions, future links and
-- effect reservations are inserted; an admitted run can change state, result or
-- replay time. Deletes, REPLACE and edits of pins/identities are not journal writes.
-- Each reverse write stops at an existing row (insert) or identical values (update),
-- including with recursive triggers enabled. Keep INSERT OR IGNORE on the real
-- tables so admission and effect reservations still report 1 for a win, 0 for a duplicate.
CREATE TRIGGER review_bridge_run_to_current_insert AFTER INSERT ON workflow_run
BEGIN
    INSERT INTO review_run (
        rowid, id, watch_id, pr, head_sha, base_ref, base_sha,
        manifest_id, event_json, state, result_json, rule_key, supersession_group, next_replay_at
    )
    VALUES (
        NEW.rowid, NEW.id, NEW.watch_id, NEW.pr, NEW.head_sha, NEW.base_ref, NEW.base_sha,
        NEW.manifest_id, NEW.event_json, NEW.state, NEW.result_json, NEW.flow_key, NEW.supersession_group, NEW.next_replay_at
    )
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER review_bridge_run_to_current_update
AFTER UPDATE OF state, result_json, next_replay_at ON workflow_run
BEGIN
    UPDATE review_run
    SET (state, result_json, next_replay_at) = (NEW.state, NEW.result_json, NEW.next_replay_at)
    WHERE rowid = NEW.rowid
        AND (state, result_json, next_replay_at) IS NOT (NEW.state, NEW.result_json, NEW.next_replay_at);
END;

CREATE TRIGGER review_bridge_run_to_previous_insert AFTER INSERT ON review_run
BEGIN
    INSERT INTO workflow_run (
        rowid, id, watch_id, pr, head_sha, base_ref, base_sha,
        manifest_id, event_json, state, result_json, flow_key, supersession_group, next_replay_at
    )
    VALUES (
        NEW.rowid, NEW.id, NEW.watch_id, NEW.pr, NEW.head_sha, NEW.base_ref, NEW.base_sha,
        NEW.manifest_id, NEW.event_json, NEW.state, NEW.result_json, NEW.rule_key, NEW.supersession_group, NEW.next_replay_at
    )
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER review_bridge_run_to_previous_update
AFTER UPDATE OF state, result_json, next_replay_at ON review_run
BEGIN
    UPDATE workflow_run
    SET (state, result_json, next_replay_at) = (NEW.state, NEW.result_json, NEW.next_replay_at)
    WHERE rowid = NEW.rowid
        AND (state, result_json, next_replay_at) IS NOT (NEW.state, NEW.result_json, NEW.next_replay_at);
END;

CREATE TRIGGER review_bridge_future_to_current_insert AFTER INSERT ON workflow_future
BEGIN
    INSERT INTO review_future (rowid, run_id, future_key, request_hash, activation_id)
    VALUES (NEW.rowid, NEW.run_id, NEW.future_key, NEW.request_hash, NEW.activation_id)
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER review_bridge_future_to_previous_insert AFTER INSERT ON review_future
BEGIN
    INSERT INTO workflow_future (rowid, run_id, future_key, request_hash, activation_id)
    VALUES (NEW.rowid, NEW.run_id, NEW.future_key, NEW.request_hash, NEW.activation_id)
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER review_bridge_effect_to_current_insert AFTER INSERT ON workflow_effect
BEGIN
    INSERT INTO review_effect (rowid, run_id, future_key, request_hash, expires_at)
    VALUES (NEW.rowid, NEW.run_id, NEW.future_key, NEW.request_hash, NEW.expires_at)
    ON CONFLICT (rowid) DO NOTHING;
END;

CREATE TRIGGER review_bridge_effect_to_previous_insert AFTER INSERT ON review_effect
BEGIN
    INSERT INTO workflow_effect (rowid, run_id, future_key, request_hash, expires_at)
    VALUES (NEW.rowid, NEW.run_id, NEW.future_key, NEW.request_hash, NEW.expires_at)
    ON CONFLICT (rowid) DO NOTHING;
END;

-- name: review-run-by-id?
-- Keep the existing query field name at the caller boundary.
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE id = :id;

-- name: workflow-matching-runs
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_ref = :base_ref AND state <> 'stale'
ORDER BY rowid DESC;

-- name: live-workflow-runs
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE watch_id = :watch_id AND state IN ('running', 'held');

-- name: workflow-replay-clock?
SELECT MIN(COALESCE(next_replay_at, '')) AS next_at FROM review_run
WHERE watch_id = :watch_id AND state IN ('running', 'held');

-- name: defer-due-workflows!
UPDATE review_run SET next_replay_at = :next_replay_at
WHERE
    watch_id = :watch_id AND state IN ('running', 'held')
    AND (next_replay_at IS NULL OR next_replay_at <= :now);

-- name: schedule-workflow-replay!
UPDATE review_run SET next_replay_at = :next_replay_at
WHERE id = :id AND state IN ('running', 'held');

-- name: last-reviewed-workflow?
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE watch_id = :watch_id AND pr = :pr AND state = 'posted'
ORDER BY rowid DESC
LIMIT 1;

-- name: insert-review-run!
INSERT OR IGNORE INTO review_run (
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, rule_key, supersession_group
)
VALUES (
    :id, :watch_id, :pr, :head_sha, :base_ref, :base_sha, :manifest_id, :event_json, :flow_key, :supersession_group
);

-- name: supersede-workflow-group!
UPDATE review_run SET state = 'superseded'
WHERE
    watch_id = :watch_id AND supersession_group = :supersession_group AND id <> :id
    AND state IN ('running', 'held');

-- name: finish-review-run!
UPDATE review_run SET state = :state, result_json = :result_json
WHERE id = :id;

-- name: review-run-future?
SELECT * FROM review_future
WHERE activation_id = :activation_id;

-- name: workflow-futures
SELECT
    f.future_key,
    f.request_hash,
    c.activation_id,
    c.state,
    c.started_at,
    c.finished_at
FROM review_future AS f
INNER JOIN watch_case AS c ON f.activation_id = c.activation_id
WHERE f.run_id = :run_id
ORDER BY c.attempt;

-- name: workflow-effects
SELECT * FROM review_effect
WHERE run_id = :run_id;

-- name: review-run-effect?
SELECT * FROM review_effect
WHERE run_id = :run_id AND future_key = :future_key;

-- name: insert-review-run-effect!
INSERT OR IGNORE INTO review_effect (run_id, future_key, request_hash, expires_at)
VALUES (:run_id, :future_key, :request_hash, :expires_at);

-- name: insert-review-run-future!
INSERT INTO review_future (run_id, future_key, request_hash, activation_id)
VALUES (:run_id, :future_key, :request_hash, :activation_id);

-- name: ordinary-review-cases
SELECT c.* FROM watch_case AS c
WHERE
    c.watch_id = :watch_id AND c.pr = :pr AND c.head_sha = :head_sha
    AND c.state <> 'retired'
    AND NOT EXISTS (
        SELECT 1 FROM review_future AS f
        WHERE f.activation_id = c.activation_id
    )
ORDER BY c.attempt;

-- name: stale-failed-workflow-revision!
UPDATE review_run SET state = 'stale'
WHERE watch_id = :watch_id AND pr = :pr AND state = 'failed' AND manifest_id <> :manifest_id;

-- name: retry-review-run!
UPDATE review_run SET state = 'stale'
WHERE watch_id = :watch_id AND pr = :pr AND state IN ('no_verdict', 'failed', 'withheld', 'dry_run');

-- name: live-acceptance-decisions
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE watch_id = :watch_id AND state = 'needs_decision'
    AND json_extract(result_json, '$.consultation_id') IS NOT NULL;

-- name: acceptance-decision-runs
SELECT
    id, watch_id, pr, head_sha, base_ref, base_sha, manifest_id, event_json, state, result_json,
    rule_key AS flow_key, supersession_group, next_replay_at
FROM review_run
WHERE
    watch_id = :watch_id AND pr = :pr AND state IN ('needs_decision', 'stale')
    AND json_extract(result_json, '$.consultation_id') IS NOT NULL
ORDER BY rowid DESC;

-- name: retire-workflow!
UPDATE review_run SET state = 'stale' WHERE id = :id;
