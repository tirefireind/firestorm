-- Jobs, and the agent sessions that work them.

-- name: upsert-job!
INSERT INTO job (id, title, tracker, state, dispatch_managed)
VALUES (:id, :title, :tracker, 'running', :dispatch_managed)
ON CONFLICT (
    id) DO UPDATE SET title = excluded.title,
dispatch_managed = MAX(job.dispatch_managed, excluded.dispatch_managed), updated_at = CURRENT_TIMESTAMP;

-- name: job?
SELECT * FROM job
WHERE id = :id;

-- name: set-job-state!
UPDATE job SET state = :state, updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id;

-- name: set-job-project!
UPDATE job SET project = :project, project_forge = NULLIF(:forge, '')
WHERE id = :job_id;

-- name: jobs
SELECT
    j.*,
    (
        SELECT COUNT(*) FROM agent_session AS s
        WHERE s.job_id = j.id
    ) AS session_count
FROM job AS j
WHERE
    :include_conversations OR NOT EXISTS (
        SELECT 1 FROM conversation AS c
        WHERE c.job_id = j.id
    )
ORDER BY j.updated_at DESC;

-- name: register-session!
INSERT INTO agent_session (id, job_id, persona, daemon, tasking, task_ref, control, status, ended_at)
VALUES (
    :id, :job_id, :persona, :daemon, :tasking, :task_ref, 'canonical', :status,
    CASE WHEN :status = 'archived' THEN CURRENT_TIMESTAMP END
)
ON CONFLICT (
    id) DO UPDATE SET status = excluded.status,
ended_at = CASE
    WHEN excluded.status != 'archived' THEN NULL
    WHEN agent_session.status = 'archived' THEN agent_session.ended_at
    ELSE excluded.ended_at
END;

-- name: set-session-status!
UPDATE agent_session SET
    status = :status,
    ended_at = CASE
        WHEN :status != 'archived' THEN NULL
        ELSE COALESCE(ended_at, :ended_at, CURRENT_TIMESTAMP)
    END
WHERE id = :id;

-- name: session?
-- An agent session with the agent it continues.
SELECT
    s.id,
    s.job_id,
    s.persona,
    s.daemon,
    s.tasking,
    s.task_ref,
    s.control,
    s.status,
    s.runner_cursor,
    s.started_at,
    s.ended_at,
    i.agent_name,
    i.agent_id
FROM agent_session AS s LEFT JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.id = :id;

-- name: job-sessions
SELECT
    s.id,
    s.job_id,
    s.persona,
    s.daemon,
    s.tasking,
    s.task_ref,
    s.control,
    s.status,
    s.runner_cursor,
    s.started_at,
    s.ended_at,
    i.agent_name,
    i.agent_id
FROM agent_session AS s LEFT JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.job_id = :job_id
ORDER BY s.id;

-- name: job-sessions-with-activity
-- Each of a job's sessions, its agent, when it last did anything, and what of it needs the owner.
SELECT
    s.id,
    s.job_id,
    s.persona,
    s.daemon,
    s.tasking,
    s.task_ref,
    s.control,
    s.status,
    s.runner_cursor,
    s.started_at,
    s.ended_at,
    i.agent_name,
    i.agent_id,
    CAST(strftime('%s', s.started_at) AS INTEGER) AS started_epoch,
    CAST(strftime('%s', s.ended_at) AS INTEGER) AS ended_epoch,
    COALESCE((
        SELECT CAST(strftime('%s', e.created_at) AS INTEGER) FROM event AS e
        WHERE e.session_id = s.id
        ORDER BY e.seq DESC LIMIT 1
    ),
    CAST(strftime('%s', s.started_at) AS INTEGER)) AS last_update_epoch,
    COALESCE((
        SELECT e.seq FROM event AS e
        WHERE e.session_id = s.id
        ORDER BY e.seq DESC LIMIT 1
    ), 0)
        AS last_event_seq,
    (
        SELECT c.id FROM consultation AS c
        WHERE c.session_id = s.id AND c.state = 'awaiting_owner'
        ORDER BY c.rowid DESC LIMIT 1
    ) AS attention_question_id,
    (
        SELECT COUNT(*) FROM consultation AS c
        WHERE c.session_id = s.id AND c.state = 'awaiting_owner'
    )
    + (
        SELECT COUNT(*) FROM owner_incident AS o
        WHERE o.session_id = s.id AND o.read_at IS NULL)
        AS attention_count
FROM agent_session AS s LEFT JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.job_id = :job_id
ORDER BY s.id;

-- name: session-in-job?
SELECT id FROM agent_session
WHERE id = :id AND job_id = :job_id;

-- name: agent-session-holding-event?
-- The activation of a named agent that holds a given event.
SELECT s.id FROM agent_session AS s
INNER JOIN event AS e ON s.id = e.session_id
INNER JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.job_id = :job_id AND (i.agent_name = :agent OR i.agent_id = :agent) AND e.seq = :seq;

-- name: newest-agent-session?
SELECT s.id FROM agent_session AS s INNER JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.job_id = :job_id AND (i.agent_name = :agent OR i.agent_id = :agent)
ORDER BY s.started_at DESC, s.rowid DESC LIMIT 1;

-- name: session-agent-id?
SELECT agent_id FROM agent_identity
WHERE session_id = :session_id;

-- name: read-archived-session-incidents!
-- An archived session's incidents no longer need the owner.
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE
    session_id = :session_id AND read_at IS NULL
    AND kind IN (
        'model_error', 'runner_loss', 'initial_prompt_not_started',
        'reply_delivery_failed', 'drive_delivery_failed'
    );

-- name: read-runner-loss-incidents!
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE session_id = :session_id AND kind = 'runner_loss' AND read_at IS NULL;

-- name: session-cursors
SELECT
    id,
    runner_cursor
FROM agent_session;

-- name: consultation-state-counts
SELECT
    state,
    COUNT(*) AS count
FROM consultation
WHERE job_id = :job_id
GROUP BY state;

-- name: all-sessions
SELECT * FROM agent_session;

-- name: advance-runner-cursor!
UPDATE agent_session SET runner_cursor = :runner_cursor
WHERE id = :id;

-- name: first-running-session?
SELECT * FROM agent_session
WHERE job_id = :job_id AND status = 'running'
ORDER BY id LIMIT 1;
