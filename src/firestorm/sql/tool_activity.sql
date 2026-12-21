-- name: accepted-resumption-proposals
SELECT
    command_id,
    result,
    created_at
FROM assignment_proposal
WHERE
    job_id = :job_id AND state = 'accepted'
    AND json_array_length(json_extract(result, '$.resumptions')) > 0
ORDER BY created_at, command_id;

-- name: accepted-commission-proposals
SELECT
    command_id,
    result
FROM assignment_proposal
WHERE
    job_id = :job_id AND state = 'accepted'
    AND json_array_length(json_extract(result, '$.commissions')) > 0
ORDER BY created_at, command_id;

-- name: insert-commission-consultation-event!
INSERT INTO event (job_id, session_id, kind, body)
VALUES (:job_id, :session_id, 'consultation', :body);

-- name: count-tool-calls?
SELECT COUNT(DISTINCT COALESCE(json_extract(body, '$.toolCallId'), seq)) AS calls FROM event
WHERE
    session_id = :session_id AND kind IN ('tool_execution_start', 'tool_call_summary')
    AND seq > :since_seq AND seq <= :cursor;

-- name: latest-user-message-seq?
SELECT COALESCE(MAX(seq), 0) AS marker FROM event
WHERE
    session_id = :session_id AND seq <= :cursor
    AND (kind = 'native_user_input' OR (
        kind = 'message_end'
        AND COALESCE(json_extract(body, '$.role'), json_extract(body, '$.message.role')) = 'user'
    ));

-- name: migration_0031_runner_working_directories#
-- Which runners started in a directory, for the file viewer to tell whether a workspace was handed on.
CREATE INDEX IF NOT EXISTS event_runner_working_directory ON event (json_extract(body, '$.cwd'), seq)
WHERE kind = 'runner_started';

-- name: session-working-directory?
-- Where the session's runner last started: its workspace, and Pi's own directory within it (older runners
-- recorded only the workspace).
SELECT
    seq,
    json_extract(body, '$.cwd') AS cwd,
    json_extract(body, '$.pi_cwd') AS pi_cwd
FROM event
WHERE session_id = :session_id AND kind = 'runner_started'
ORDER BY seq DESC LIMIT 1;

-- name: working-directory-handed-on?
-- A runner of another storm or chat started in this workspace after this session's did: what is there now
-- is that one's. (A chat that wakes starts a new session in its own worktree: that is still its own.)
SELECT 1 AS handed_on FROM event
WHERE
    kind = 'runner_started' AND json_extract(body, '$.cwd') = :cwd
    AND seq > :since AND job_id != :job_id
LIMIT 1;

-- name: migration_0032_artifact_delivery#
-- Who each attachment was given to. Artifact rows are keyed by content and name only their first uploader;
-- the same file attached in two chats is one row and two deliveries.
CREATE TABLE artifact_delivery (
    artifact_id TEXT NOT NULL,
    recipient TEXT NOT NULL,
    PRIMARY KEY (artifact_id, recipient)
);

-- name: record-artifact-delivery!
-- A session, or a chat (a job: a landing page's opening attachments), was given this attachment.
INSERT OR IGNORE INTO artifact_delivery (artifact_id, recipient) VALUES (:artifact_id, :recipient);

-- name: session-received-attachment?
-- Whether an attachment reached this session: given to it or to its chat. Before deliveries were recorded,
-- the artifact row (its first uploader), and a message sent to the session or one it received, said so.
SELECT 1 AS received
WHERE
    EXISTS (SELECT 1 FROM artifact_delivery WHERE artifact_id = :artifact_id AND recipient IN (:session_id, :job_id))
    OR EXISTS (SELECT 1 FROM artifact WHERE id = :artifact_id AND session_id IN (:session_id, :job_id))
    OR EXISTS (
        SELECT 1 FROM session_message AS m, json_each(m.attachments) AS a
        WHERE m.session_id = :session_id AND json_extract(a.value, '$.id') = :artifact_id
    )
    OR EXISTS (
        SELECT 1 FROM event AS e, json_each(e.body, '$.attachments') AS a
        WHERE
            e.session_id = :session_id AND e.kind IN ('message_start', 'message_end')
            AND json_extract(a.value, '$.id') = :artifact_id
    );

-- name: latest-event-seq?
SELECT COALESCE(MAX(seq), 0) AS cursor FROM event
WHERE session_id = :session_id;

-- name: console-history-window?
-- The raw scan is bounded and uses the covering (session_id, seq) index, without reading bodies.
SELECT MIN(seq) AS oldest, MAX(seq) AS newest, COUNT(*) AS scanned
FROM (
    SELECT seq FROM event INDEXED BY event_by_session
    WHERE session_id IN (SELECT value FROM json_each(:session_ids)) AND seq <= :through
    ORDER BY seq DESC
    LIMIT :chunk_size
);

-- name: console-events-page
SELECT
    seq,
    job_id,
    session_id,
    kind,
    created_at,
    CASE WHEN
        kind IN ('tool_execution_start', 'tool_execution_end', 'activation_prompt', 'owner_message')
        AND session_id IN (SELECT value FROM json_each(:native_sessions)) THEN 0
    ELSE length(CAST(body AS BLOB)) END AS body_bytes,
    CASE WHEN
        kind IN ('tool_execution_start', 'tool_execution_end', 'activation_prompt', 'owner_message')
        AND session_id IN (SELECT value FROM json_each(:native_sessions))
        THEN
            json_object(
                'type', kind, 'recorded_at', json_extract(body, '$.recorded_at'),
                'command_id', json_extract(body, '$.command_id'), 'toolCallId', json_extract(body, '$.toolCallId'),
                'toolName', json_extract(body, '$.toolName'), 'isError', json_extract(body, '$.isError'),
                'native_summary', 1
            )
    WHEN length(CAST(body AS BLOB)) <= 65536 THEN body ELSE substr(body, 1, 512) END AS body_preview,
    json_extract(body, '$.toolCallId') AS tool_call_id,
    json_extract(body, '$.toolName') AS tool_name
FROM event INDEXED BY event_by_session
WHERE
    session_id IN (SELECT value FROM json_each(:session_ids))
    AND kind NOT IN ('message_update', 'tool_execution_update')
    AND seq BETWEEN :oldest AND :newest
    AND (
        kind NOT IN ('message_start', 'message_end', 'firestorm_notice', 'firestorm_notice_echo')
        OR session_id NOT IN (SELECT value FROM json_each(:native_sessions))
    )
ORDER BY seq DESC;

-- name: pending-tool-calls
SELECT
    json_extract(start.body, '$.toolCallId') AS id,
    json_extract(start.body, '$.toolName') AS name,
    start.seq,
    CAST(strftime('%s', start.created_at) AS INTEGER) AS started_epoch
FROM event AS start
WHERE
    start.session_id = :session_id
    AND start.seq <= :cursor
    AND start.kind = 'tool_execution_start'
    AND start.seq > (
        SELECT COALESCE(MAX(seq), 0) FROM event
        WHERE
            session_id = :session_id AND seq <= :cursor
            AND kind IN ('agent_settled', 'pi_process_exited')
    )
    AND NOT EXISTS (
        SELECT 1 FROM event AS finish
        WHERE
            finish.session_id = start.session_id
            AND finish.kind IN ('tool_execution_end', 'tool_cancel_confirmed', 'tool_call_summary')
            AND finish.seq > start.seq
            AND finish.seq <= :cursor
            AND json_extract(finish.body, '$.toolCallId') = json_extract(start.body, '$.toolCallId')
    )
ORDER BY start.seq DESC
LIMIT 8;
