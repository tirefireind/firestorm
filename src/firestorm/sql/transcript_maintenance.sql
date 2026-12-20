-- name: transcript-cleanup-sessions
SELECT id, job_id, status, runner_cursor, started_at FROM agent_session ORDER BY id;

-- name: transcript-cleanup-orphan?
SELECT e.session_id FROM event AS e
WHERE
    e.kind IN (SELECT value FROM json_each(:kinds))
    AND NOT EXISTS (SELECT 1 FROM agent_session AS s WHERE s.id = e.session_id)
LIMIT 1;

-- name: transcript-cleanup-events
SELECT seq, kind, body, created_at FROM event
WHERE session_id = :session_id AND kind IN (SELECT value FROM json_each(:kinds))
ORDER BY seq;

-- name: transcript-cleanup-overlap?
SELECT activation_id FROM activation_transcript_slice
WHERE
    segment_id = :segment_id AND activation_id != :activation_id
    AND start_offset < :end_offset
    AND (end_offset IS NULL OR end_offset > MAX(start_offset, :start_offset))
    AND :end_offset > :start_offset
LIMIT 1;

-- name: register-legacy-transcript!
INSERT INTO transcript_segment (
    segment_id, session_id, harness, native_session_id, path, sha256, committed_bytes, entry_count, sealed_at
)
VALUES (
    :segment_id, :activation_id, 'legacy', :segment_id, :path, :sha256, :committed_bytes, :entry_count, CURRENT_TIMESTAMP
);

-- name: transcript-cleanup-update!
UPDATE event SET body = :body WHERE seq = :seq;

-- name: transcript-cleanup-count-spam?
SELECT COUNT(*) AS count FROM event
WHERE session_id = :session_id AND kind IN ('message_update', 'tool_execution_update', 'queue_update');

-- name: transcript-cleanup-delete-spam!
DELETE FROM event WHERE session_id = :session_id AND kind IN ('message_update', 'tool_execution_update', 'queue_update');

-- name: transcript-cleanup-journal-receipts
SELECT
    kind,
    CAST(json_extract(body, '$.runner_sequence') AS INTEGER) AS runner_sequence,
    body
FROM event
WHERE
    session_id = :session_id
    AND kind NOT IN ('message_update', 'tool_execution_update', 'queue_update')
    AND json_type(body, '$.runner_sequence') = 'integer'
ORDER BY seq;

-- name: transcript-cleanup-vacuum#
VACUUM;
PRAGMA wal_checkpoint(TRUNCATE);
