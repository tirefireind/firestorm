-- name: migration-session-reload#
CREATE TABLE session_reload (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES agent_session (id),
    request_id TEXT NOT NULL,
    settled_sequence INTEGER NOT NULL,
    settings TEXT NOT NULL,
    checkpoint TEXT,
    successor_id TEXT UNIQUE REFERENCES agent_session (id) CHECK (successor_id != session_id),
    error TEXT
);

-- Only completed, same-transcript handoffs confer a route. Keep earlier activations
-- and their events immutable (including consultations and in-flight delivery receipts).
CREATE VIEW session_reload_chain AS
WITH RECURSIVE chain (source_id, target_id) AS (
    SELECT
        session_id,
        successor_id
    FROM session_reload
    WHERE successor_id IS NOT NULL
    UNION ALL
    SELECT
        chain.source_id,
        r.successor_id
    FROM chain
    INNER JOIN session_reload AS r ON chain.target_id = r.session_id AND r.successor_id IS NOT NULL
)

SELECT
    source_id,
    target_id
FROM chain;

-- name: session-reload?
SELECT * FROM session_reload
WHERE session_id = :session_id;

-- name: job-session-reload-ids
SELECT r.session_id FROM session_reload AS r
INNER JOIN agent_session AS s ON r.session_id = s.id
WHERE s.job_id = :job_id;

-- name: request-session-reload!
INSERT INTO session_reload (session_id, request_id, settled_sequence, settings)
VALUES (:session_id, :request_id, :settled_sequence, :settings)
ON CONFLICT (session_id) DO UPDATE SET
    request_id = excluded.request_id,
    settled_sequence = excluded.settled_sequence,
    settings = excluded.settings,
    error = NULL
WHERE session_reload.error IS NOT NULL AND session_reload.checkpoint IS NULL;

-- name: checkpoint-session-reload!
UPDATE session_reload SET checkpoint = :checkpoint
WHERE session_id = :session_id AND request_id = :request_id;

-- name: reject-session-reload!
UPDATE session_reload SET checkpoint = NULL, error = :error
WHERE session_id = :session_id AND successor_id IS NULL;

-- name: pending-head-reload?
SELECT r.* FROM session_reload AS r
INNER JOIN agent_session AS s ON r.session_id = s.id
WHERE
    s.job_id = :job_id AND s.status = 'hibernated'
    AND r.checkpoint IS NOT NULL AND r.successor_id IS NULL;

-- name: note-session-reload-wait!
UPDATE session_reload SET error = :error
WHERE session_id = :session_id AND checkpoint IS NOT NULL AND successor_id IS NULL;

-- name: complete-session-reload!
UPDATE session_reload SET successor_id = :successor_id
WHERE
    session_id = :session_id AND successor_id IS NULL AND checkpoint IS NOT NULL
    AND EXISTS (
        SELECT 1 FROM agent_session AS source
        INNER JOIN agent_session AS target ON source.job_id = target.job_id AND source.task_ref = target.task_ref
        WHERE
            source.id = :session_id AND source.status = 'hibernated'
            AND target.id = :successor_id AND target.status = 'running'
    );

-- name: reload-predecessors
SELECT source_id FROM session_reload_chain
WHERE target_id = :session_id;

-- name: reload-successor?
SELECT s.id FROM session_reload_chain AS chain
INNER JOIN agent_session AS s ON chain.target_id = s.id AND s.status = 'running'
WHERE chain.source_id = :session_id
ORDER BY s.rowid DESC LIMIT 1;
