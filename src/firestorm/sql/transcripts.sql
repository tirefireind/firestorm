-- name: migration_transcript_slices#
-- session_id owns the segment (also for storm jobs without a conversation row).
-- The Pi header ID is independent of Firestorm's activation IDs.
CREATE TABLE transcript_segment (
    segment_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES agent_session (id),
    harness TEXT NOT NULL,
    native_session_id TEXT NOT NULL,
    path TEXT NOT NULL,
    storage_tier TEXT NOT NULL DEFAULT 'local',
    archive_uri TEXT,
    sha256 TEXT,
    committed_bytes INTEGER NOT NULL DEFAULT 0 CHECK (committed_bytes >= 0),
    entry_count INTEGER NOT NULL DEFAULT 0 CHECK (entry_count >= 0),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sealed_at TEXT,
    UNIQUE (harness, path)
);
CREATE INDEX transcript_segment_by_session ON transcript_segment (session_id);

-- Half-open interval of whole JSONL lines. NULL end_offset follows the native file's committed tail.
CREATE TABLE activation_transcript_slice (
    activation_id TEXT NOT NULL REFERENCES agent_session (id),
    segment_id TEXT NOT NULL REFERENCES transcript_segment (segment_id),
    start_offset INTEGER NOT NULL CHECK (start_offset >= 0),
    end_offset INTEGER CHECK (end_offset >= start_offset),
    PRIMARY KEY (activation_id, segment_id)
);
CREATE INDEX activation_transcript_slice_by_segment ON activation_transcript_slice (segment_id, start_offset);

-- name: insert-transcript-segment!
INSERT INTO transcript_segment (segment_id, session_id, harness, native_session_id, path)
VALUES (:segment_id, :session_id, :harness, :native_session_id, :path);

-- name: transcript-segment?
SELECT * FROM transcript_segment
WHERE segment_id = :segment_id;

-- name: advance-transcript-segment!
UPDATE transcript_segment
SET committed_bytes = :committed_bytes, entry_count = :entry_count
WHERE
    segment_id = :segment_id AND sealed_at IS NULL
    AND committed_bytes <= :committed_bytes AND entry_count <= :entry_count;

-- name: insert-activation-transcript-slice!
INSERT INTO activation_transcript_slice (activation_id, segment_id, start_offset, end_offset)
VALUES (:activation_id, :segment_id, :start_offset, :end_offset);

-- name: activation-transcript-slices
SELECT * FROM activation_transcript_slice
WHERE activation_id = :activation_id
ORDER BY segment_id;

-- name: close-activation-transcript-slice!
UPDATE activation_transcript_slice SET end_offset = :end_offset
WHERE activation_id = :activation_id AND segment_id = :segment_id AND end_offset IS NULL;
-- name: migration_running_runner_discovery#
CREATE INDEX agent_session_running_discovery ON agent_session (id)
WHERE status = 'running';

-- name: running-runner-sessions
SELECT id FROM agent_session
WHERE status = 'running';

-- name: transcript-segment-by-path?
SELECT * FROM transcript_segment
WHERE harness = 'pi' AND path = :path;

-- name: native-transcript-slices
SELECT
    s.*,
    a.activation_id,
    a.start_offset,
    a.end_offset,
    r.job_id
FROM activation_transcript_slice AS a
INNER JOIN transcript_segment AS s ON a.segment_id = s.segment_id
INNER JOIN agent_session AS r ON a.activation_id = r.id
WHERE a.activation_id IN (SELECT value FROM json_each(:session_ids))
ORDER BY r.started_at DESC, r.rowid DESC, a.start_offset DESC, s.segment_id DESC;

-- name: native-transcript-ready?
SELECT body FROM event
WHERE
    session_id = :session_id AND kind = 'runner_ready'
    AND json_type(body, '$.transcript') = 'object'
ORDER BY seq ASC LIMIT 1;

-- name: close-previous-transcript-slices!
UPDATE activation_transcript_slice
SET end_offset = :start_offset
WHERE
    segment_id = :segment_id AND end_offset IS NULL AND start_offset <= :start_offset
    AND activation_id IN (
        SELECT prior.id
        FROM agent_session AS prior
        WHERE prior.rowid < (
            SELECT head.rowid FROM agent_session AS head
            WHERE head.id = :activation_id
        )
    );

-- name: reopen-transcript-slice!
-- Same-activation process recovery must retain its original lower bound.
UPDATE activation_transcript_slice AS a
SET
    end_offset = (
        SELECT MIN(next.start_offset) FROM activation_transcript_slice AS next
        INNER JOIN agent_session AS r ON next.activation_id = r.id
        WHERE
            next.segment_id = a.segment_id AND next.start_offset >= a.start_offset
            AND r.rowid > (
                SELECT rowid FROM agent_session
                WHERE id = :activation_id
            )
    )
WHERE activation_id = :activation_id AND segment_id = :segment_id;

-- name: finish-native-transcript-slice!
UPDATE activation_transcript_slice SET end_offset = :end_offset
WHERE activation_id = :activation_id AND end_offset IS NULL AND start_offset <= :end_offset;

-- name: native-transcript-last-lifecycle?
SELECT
    kind,
    body
FROM event
WHERE session_id = :session_id AND kind IN ('runner_ready', 'runner_stopped')
ORDER BY seq DESC LIMIT 1;
