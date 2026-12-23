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
-- Within one activation a new session's segment is registered after the prior one (including unforked fallbacks).
ORDER BY r.started_at DESC, r.rowid DESC, s.rowid DESC;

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

-- name: migration_native_transcript_summaries#
-- The summary cursor is independent of the sidecar's indexed/read watermark.
-- Indexing by a console reader must never skip accounting for native entries.
CREATE TABLE activation_transcript_summary_cursor (
    activation_id TEXT NOT NULL,
    segment_id TEXT NOT NULL,
    next_offset INTEGER NOT NULL,
    PRIMARY KEY (activation_id, segment_id),
    FOREIGN KEY (activation_id, segment_id) REFERENCES activation_transcript_slice (activation_id, segment_id)
);
CREATE TABLE transcript_summary (
    segment_id TEXT NOT NULL REFERENCES transcript_segment (segment_id),
    byte_offset INTEGER NOT NULL,
    event_seq INTEGER NOT NULL UNIQUE REFERENCES event (seq),
    PRIMARY KEY (segment_id, byte_offset)
);

-- name: enable-native-transcript-summaries!
INSERT OR IGNORE INTO activation_transcript_summary_cursor (activation_id, segment_id, next_offset)
SELECT
    activation_id,
    segment_id,
    start_offset
FROM activation_transcript_slice
WHERE activation_id = :activation_id AND segment_id = :segment_id;

-- name: native-transcript-summary-cursors
SELECT
    c.segment_id,
    c.next_offset,
    a.end_offset,
    s.path,
    s.native_session_id,
    s.storage_tier
FROM activation_transcript_summary_cursor AS c
INNER JOIN activation_transcript_slice AS a ON c.activation_id = a.activation_id AND c.segment_id = a.segment_id
INNER JOIN transcript_segment AS s ON a.segment_id = s.segment_id
WHERE c.activation_id = :activation_id;

-- name: native-transcript-summarized?
SELECT event_seq FROM transcript_summary
WHERE segment_id = :segment_id AND byte_offset = :byte_offset;

-- name: link-native-transcript-summary!
INSERT INTO transcript_summary (segment_id, byte_offset, event_seq) VALUES (:segment_id, :byte_offset, :event_seq);

-- name: advance-native-transcript-summary!
UPDATE activation_transcript_summary_cursor
SET next_offset = :next_offset
WHERE activation_id = :activation_id AND segment_id = :segment_id;

-- name: pending-native-handoff?
-- A successor can resume only within its job. Until its slice is registered
-- we cannot tell whether it resumed this file or started a separate one.
SELECT 1 FROM agent_session AS prior
INNER JOIN agent_session AS next ON next.job_id = prior.job_id AND next.rowid > prior.rowid
WHERE prior.id = :session_id AND NOT EXISTS (
    SELECT 1 FROM activation_transcript_slice AS a WHERE a.activation_id = next.id
)
LIMIT 1;

-- name: native-summary-predecessor?
-- Repair only the slice handing this segment off, not unrelated archived runs.
SELECT a.activation_id
FROM activation_transcript_slice AS a
INNER JOIN agent_session AS r ON a.activation_id = r.id
LEFT JOIN activation_transcript_summary_cursor AS c
    ON a.activation_id = c.activation_id AND a.segment_id = c.segment_id
WHERE
    a.segment_id = :segment_id AND a.end_offset = :start_offset AND a.start_offset < :start_offset
    AND COALESCE(c.next_offset, a.start_offset) < a.end_offset
    AND (
        c.next_offset IS NOT NULL OR EXISTS (
            SELECT 1 FROM event AS ready
            WHERE
                ready.session_id = a.activation_id AND ready.kind = 'runner_ready'
                AND json_type(ready.body, '$.transcript') = 'object'
                AND json_type(ready.body, '$.native_summaries') = 'true'
        )
    )
    AND r.rowid < (
        SELECT rowid FROM agent_session
        WHERE id = :activation_id
    )
ORDER BY a.start_offset DESC, r.rowid DESC
LIMIT 1;

-- name: native-fences-to-recover
-- Phase 2 stores the host's raw sample, not the anchor-checked byte boundary.
SELECT
    e.seq,
    e.body,
    (
        SELECT turn.body
        FROM event AS turn
        WHERE
            turn.session_id = e.session_id AND turn.kind = 'agent_start' AND turn.seq < e.seq
            AND json_type(turn.body, '$.runner_sequence') = 'integer'
            AND json_type(turn.body, '$.causal_command_id') IS NOT NULL
        ORDER BY turn.seq DESC LIMIT 1
    ) AS turn_body
FROM event AS e
WHERE
    e.session_id = :session_id AND e.seq > COALESCE((
        SELECT checked.seq
        FROM event AS checked
        WHERE
            checked.session_id = :session_id
            AND json_extract(checked.body, '$.native_fence_checked') = 1
        ORDER BY checked.seq DESC LIMIT 1
    ), 0)
    AND json_type(e.body, '$.runner_sequence') = 'integer'
    AND json_type(e.body, '$.native_through') = 'integer'
ORDER BY e.seq;

-- name: update-recovered-native-fence!
UPDATE event SET body = :body
WHERE seq = :seq;

-- name: native-settled-fence?
SELECT
    json_extract(body, '$.native_through') AS end_offset,
    json_extract(body, '$.aborted') AS aborted
FROM event
WHERE
    session_id = :session_id AND kind = 'agent_settled'
    AND json_extract(body, '$.runner_sequence') <= :through
ORDER BY seq DESC
LIMIT 1;
