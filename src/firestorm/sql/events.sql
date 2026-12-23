-- The console's event log: everything a session did, as its runner journaled it or the console
-- recorded it, one JSON body per event.

-- name: insert-event<!
INSERT INTO event (job_id, session_id, kind, body) VALUES (:job_id, :session_id, :kind, :body);

-- name: events-after
SELECT
    seq,
    job_id,
    session_id,
    body
FROM event
WHERE session_id = :session_id AND seq > :after
ORDER BY seq;

-- name: review-read-paths
SELECT DISTINCT COALESCE(json_extract(body, '$.read_path'), json_extract(body, '$.args.path')) AS path
FROM event
WHERE
    session_id = :session_id AND kind = 'tool_execution_start'
    AND json_extract(body, '$.toolName') = 'read'
    AND COALESCE(json_type(body, '$.read_path'), json_type(body, '$.args.path')) = 'text';

-- name: notice-origin?
-- The prompt or owner message a session was given that a later notice echoes.
SELECT
    kind,
    json_extract(body, '$.command_id') AS command_id
FROM event
WHERE
    session_id = :session_id AND seq < :seq AND kind IN ('activation_prompt', 'owner_message')
    AND json_extract(body, '$.message') = :message
ORDER BY seq DESC LIMIT 1;

-- name: assistant-event-body?
SELECT body FROM event
WHERE seq = :seq AND json_extract(body, '$.message.role') = 'assistant';

-- name: console-events-after
-- A page of a session's events for the console, each body cut to a preview past 64 KiB.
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
FROM event
WHERE
    session_id = :session_id AND seq > :after
    AND (
        kind NOT IN ('message_start', 'message_end', 'firestorm_notice', 'firestorm_notice_echo')
        OR session_id NOT IN (SELECT value FROM json_each(:native_sessions))
    )
ORDER BY seq;

-- name: consultation-event-seq?
-- Where a question was asked in its session: the event that asked this revision of it, else its first.
SELECT seq FROM event
WHERE
    session_id = :session_id AND json_extract(body, '$.type') = 'consultation'
    AND json_extract(body, '$.consultation_id') = :consultation_id AND json_extract(body, '$.question') IS NOT NULL
ORDER BY (json_extract(body, '$.revision') = :revision) DESC, seq ASC LIMIT 1;

-- name: console-event-detail?
SELECT
    seq,
    job_id,
    session_id,
    body
FROM event
WHERE session_id = :session_id AND seq = :seq;

-- name: recent-activity-events
-- A session's newest events of the kinds its activity is read from (a JSON list), newest first.
SELECT
    kind,
    json_extract(body, '$.message.role') AS role,
    json_extract(body, '$.assistantMessageEvent.type') AS delta_type,
    json_extract(body, '$.toolName') AS tool_name,
    json_extract(body, '$.willRetry') AS will_retry,
    json_extract(body, '$.model_error_sequence') AS model_error_sequence
FROM event
WHERE session_id = :session_id AND kind IN (SELECT value FROM json_each(:kinds))
ORDER BY seq DESC;

-- name: latest-tool-start?
-- The tool call a session started last, with enough of its command to tell what sort of work it is.
SELECT
    json_extract(body, '$.toolName') AS tool,
    substr(COALESCE(json_extract(body, '$.args.command'), json_extract(body, '$.args.code')), 1, 4096) AS command,
    COALESCE(json_extract(body, '$.recorded_at'), created_at) AS at
FROM event
WHERE session_id = :session_id AND kind = 'tool_execution_start'
ORDER BY seq DESC LIMIT 1;

-- name: working-since?
-- When a session's current stretch of work began: its first agent_start since it last settled.
SELECT COALESCE(json_extract(body, '$.recorded_at'), created_at) AS at FROM event
WHERE
    session_id = :session_id AND kind = 'agent_start'
    AND seq > COALESCE((
        SELECT MAX(seq) FROM event AS settled
        WHERE settled.session_id = :session_id AND settled.kind = 'agent_settled'
    ), 0)
ORDER BY seq LIMIT 1;

-- name: transcript-items
-- A session's transcript digest after a sequence: only the fields a digest needs leave SQLite, and
-- the long ones are cut there at max_chars, since bodies run to megabytes. An assistant's
-- message_end is kept; other roles' are not.
SELECT
    seq,
    kind,
    created_at,
    substr(json_extract(body, '$.message'), 1, :max_chars) AS prompt,
    json_extract(body, '$.message.role') AS role,
    CASE
        WHEN json_extract(body, '$.message.role') = 'assistant'
            THEN json_extract(body, '$.message.content')
    END AS content,
    json_extract(body, '$.message.stopReason') AS stop,
    json_extract(body, '$.toolName') AS tool,
    json_extract(body, '$.isError') AS failed,
    substr(json_extract(body, '$.result.content[0].text'), 1, :max_chars) AS output,
    json_extract(body, '$.verdict') AS verdict,
    json_extract(body, '$.outcome') AS outcome,
    substr(json_extract(body, '$.summary'), 1, :max_chars) AS summary
FROM event
WHERE
    session_id = :session_id AND seq > :after
    AND kind IN (
        'activation_prompt', 'owner_message', 'firestorm_notice', 'message_end', 'tool_execution_end',
        'pr_review_recorded', 'repair_recorded', 'worker_outcome_recorded',
        'qualification_verdict_recorded', 'agent_settled', 'runner_stopped'
    )
    AND (kind != 'message_end' OR json_extract(body, '$.message.role') = 'assistant')
    AND (NOT :operations_only OR kind IN (
        'pr_review_recorded', 'repair_recorded', 'worker_outcome_recorded',
        'qualification_verdict_recorded', 'agent_settled', 'runner_stopped'
    ))
ORDER BY seq;

-- name: telemetry-tool-events
SELECT
    kind,
    COALESCE(json_extract(body, '$.recorded_at'), created_at) AS at,
    json_extract(body, '$.toolCallId') AS tool_call_id,
    json_extract(body, '$.toolName') AS tool_name,
    json_extract(body, '$.is_test_command') AS is_test_command,
    CASE
        WHEN kind = 'tool_execution_start' THEN
            COALESCE(json_extract(body, '$.args.command'), json_extract(body, '$.input.command'))
    END AS command
FROM event
WHERE session_id = :session_id AND kind IN ('tool_execution_start', 'tool_execution_end')
ORDER BY seq;

-- name: transcript-recent-cursor?
SELECT COALESCE(MIN(seq) - 1, 0) AS "after"
FROM (
    SELECT seq FROM event
    WHERE
        session_id = :session_id
        AND kind IN (
            'activation_prompt', 'owner_message', 'firestorm_notice', 'message_end', 'tool_execution_end',
            'pr_review_recorded', 'repair_recorded', 'worker_outcome_recorded',
            'qualification_verdict_recorded', 'agent_settled', 'runner_stopped'
        )
        AND (kind != 'message_end' OR json_extract(body, '$.message.role') = 'assistant')
        AND (NOT :operations_only OR kind IN (
            'pr_review_recorded', 'repair_recorded', 'worker_outcome_recorded',
            'qualification_verdict_recorded', 'agent_settled', 'runner_stopped'
        ))
    ORDER BY seq DESC LIMIT :limit
) AS recent_events;

-- name: prime-duty-events
-- Cursor reads stored journal milestones and legacy updates, with only the fields needed for timing.
SELECT
    seq,
    kind,
    json_extract(body, '$.runner_sequence') AS sequence,
    json_extract(body, '$.recorded_at') AS at,
    json_extract(body, '$.message.role') AS role,
    json_extract(body, '$.message.durationMs') AS duration_ms,
    json_extract(body, '$.first_output_at') AS first_output_at,
    json_extract(body, '$.aborted') AS aborted,
    json_extract(body, '$.assistantMessageEvent.type') AS delta_type,
    json_extract(body, '$.toolName') AS tool,
    json_extract(body, '$.args.action') AS tool_action
FROM event
WHERE session_id = :session_id AND seq > :after
ORDER BY seq
LIMIT :limit;

-- name: activation-model-usage
-- Each assistant turn's response ID and usage, as the session journaled it.
SELECT
    json_extract(body, '$.message.responseId') AS response_id,
    json_extract(body, '$.message.usage') AS usage
FROM event
WHERE session_id = :session_id AND kind = 'message_end' AND json_extract(body, '$.message.role') = 'assistant';

-- name: runner-ready-mode?
SELECT json_type(body, '$.start_idle') IS 'true' AS start_idle
FROM event
WHERE session_id = :session_id AND kind = 'runner_ready'
ORDER BY seq DESC
LIMIT 1;

-- name: activation-command-events
SELECT
    kind,
    created_at,
    json_extract(body, '$.runner_sequence') AS runner_sequence,
    json_extract(body, '$.command_id') AS command_id,
    json_extract(body, '$.status') AS status
FROM event
WHERE
    session_id = :session_id AND kind IN (
        'command_intent', 'command_result', 'command_uncertain',
        'runner_interrupt_requested', 'runner_interrupt_confirmed', 'runner_interrupt_uncertain',
        'runner_stop_requested', 'budget_limit_reached', 'budget_stop_confirmed', 'budget_stop_uncertain'
    )
ORDER BY seq DESC;

-- name: activation-artifacts
SELECT
    id,
    name,
    mime_type,
    size,
    sha256
FROM artifact
WHERE session_id = :session_id
ORDER BY rowid DESC;

-- name: read-earlier-model-errors!
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE
    session_id = :session_id AND kind = 'model_error' AND read_at IS NULL
    AND CAST(dedupe_key AS INTEGER) < :sequence;

-- name: read-prompt-not-started-incidents!
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE session_id = :session_id AND kind = 'initial_prompt_not_started' AND read_at IS NULL;

-- name: read-stalled-input-incidents!
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE session_id = :session_id AND kind = 'accepted_input_stalled' AND read_at IS NULL;
