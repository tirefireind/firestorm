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
