-- Jobs, and the agent sessions that work them.

-- name: upsert-job!
INSERT INTO job (id, title, tracker, state, dispatch_managed)
VALUES (:id, :title, :tracker, 'running', :dispatch_managed)
ON CONFLICT (
    id) DO UPDATE SET title = CASE WHEN job.title_pinned THEN job.title ELSE excluded.title END,
dispatch_managed = MAX(job.dispatch_managed, excluded.dispatch_managed), updated_at = CURRENT_TIMESTAMP;

-- name: job?
SELECT * FROM job
WHERE id = :id;

-- name: set-job-title!
UPDATE job SET title = :title, updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id AND NOT title_pinned AND title != :title;

-- name: set-owner-job-title!
UPDATE job SET title = COALESCE(:title, title), title_pinned = :pinned, updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id AND (title != COALESCE(:title, title) OR title_pinned != :pinned);

-- name: set-job-starred!
-- A star is the director's bookmark, not activity: it leaves updated_at alone so the job keeps its place.
UPDATE job SET star_order = CASE
    WHEN :starred THEN COALESCE(star_order, (SELECT COALESCE(MAX(star_order), 0) + 1 FROM job))
END
WHERE id = :job_id AND substr(tracker, 1, 5) != 'tank:';

-- name: set-job-state!
UPDATE job SET
    state = :state,
    updated_at = CURRENT_TIMESTAMP,
    state_changed_at = CASE WHEN state <> :state THEN CURRENT_TIMESTAMP ELSE state_changed_at END,
    worktree_collected_at = CASE WHEN :state = 'running' THEN NULL ELSE worktree_collected_at END
WHERE id = :job_id;

-- name: set-job-project!
UPDATE job SET project = :project, project_forge = NULLIF(:forge, '')
WHERE id = :job_id;

-- name: set-job-parent!
UPDATE job SET parent_job_id = :parent_job_id
WHERE id = :job_id AND parent_job_id IS NULL;

-- name: jobs
SELECT
    j.*,
    (
        SELECT COUNT(*) FROM agent_session AS s
        WHERE s.job_id = j.id
    ) AS session_count
FROM job AS j
WHERE
    substr(j.tracker, 1, 5) != 'tank:'
    AND (:include_conversations OR NOT EXISTS (
        SELECT 1 FROM conversation AS c
        WHERE c.job_id = j.id
    ))
ORDER BY j.updated_at DESC;

-- name: dispatch-jobs
-- Read membership and terminal-session blockers in one snapshot. Unlike jobs,
-- dispatch discovery does not count each job's entire session history.
SELECT j.id, j.tracker, j.state, j.state_changed_at,
    EXISTS (SELECT 1 FROM conversation AS c WHERE c.job_id = j.id) AS conversation,
    COALESCE(live.found, 0) AS live_session,
    j.state = 'done' AND EXISTS (
        SELECT 1 FROM agent_wake AS w WHERE w.job_id = j.id AND w.state = 'pending'
    ) AS pending_wake
FROM job AS j
LEFT JOIN (
    SELECT job_id, 1 AS found FROM agent_session
    WHERE status IN ('running', 'unknown', 'hibernating')
    GROUP BY job_id
) AS live ON live.job_id = j.id;

-- The previous release still writes its required column on INSERT. Both releases treat a
-- session's class as immutable, including on registration retries. While rollback is supported,
-- keep both values on candidate inserts and fill the neutral column on previous-release inserts.
-- name: register-session!
INSERT INTO agent_session (id, job_id, session_class, persona, daemon, tasking, task_ref, control, status, ended_at)
VALUES (
    :id, :job_id, :session_class, :session_class, :daemon, :tasking, :task_ref, 'canonical', :status,
    CASE WHEN :status = 'archived' THEN CURRENT_TIMESTAMP END
)
ON CONFLICT (
    id) DO UPDATE SET status = excluded.status,
ended_at = CASE
    WHEN excluded.status != 'archived' THEN NULL
    WHEN agent_session.status = 'archived' THEN agent_session.ended_at
    ELSE excluded.ended_at
END;

-- name: session-class-bridge-ready?
SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name = 'mirror_session_class';

-- name: agent-session-columns
SELECT name FROM pragma_table_info('agent_session');

-- name: add-session-class!
ALTER TABLE agent_session ADD COLUMN session_class TEXT;

-- name: backfill-session-classes!
UPDATE agent_session SET session_class = persona WHERE session_class IS NULL;

-- name: mirror-session-class!
CREATE TRIGGER mirror_session_class AFTER INSERT ON agent_session
WHEN NEW.session_class IS NULL
BEGIN
    UPDATE agent_session SET session_class = NEW.persona WHERE rowid = NEW.rowid;
END;

-- name: set-session-status!
UPDATE agent_session SET
    status = :status,
    ended_at = CASE
        WHEN :status NOT IN ('archived', 'hibernated') THEN NULL
        ELSE COALESCE(ended_at, :ended_at, CURRENT_TIMESTAMP)
    END
WHERE id = :id;

-- name: session?
-- An agent session with the agent it continues.
SELECT
    s.id,
    s.job_id,
    s.session_class,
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
    s.session_class,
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

-- name: job-has-session-class?
SELECT EXISTS (
    SELECT 1 FROM agent_session WHERE job_id = :job_id AND session_class = :session_class
) AS present;

-- name: job-sessions-with-activity
-- Each of a job's sessions, its agent, when it last did anything, and what of it needs the owner.
SELECT
    s.id,
    s.job_id,
    s.session_class,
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
SELECT
    id, job_id, session_class AS persona, daemon, tasking, task_ref, control, status,
    runner_cursor, runner_first_output_at, started_at, ended_at
FROM agent_session;

-- name: advance-runner-cursor!
UPDATE agent_session SET
    runner_cursor = :runner_cursor,
    runner_first_output_at = CASE
        WHEN :clear_first_output THEN NULL
        ELSE coalesce(runner_first_output_at, :first_output_at)
    END
WHERE id = :id;

-- name: runner-first-output?
SELECT runner_first_output_at FROM agent_session WHERE id = :id;

-- name: first-running-session?
SELECT
    id, job_id, session_class AS persona, daemon, tasking, task_ref, control, status,
    runner_cursor, runner_first_output_at, started_at, ended_at
FROM agent_session
WHERE job_id = :job_id AND status = 'running'
ORDER BY id LIMIT 1;

-- name: scoreboard-sessions
-- Agent sessions started in each UTC hour since :since, by class. started_at is SQLite's
-- `YYYY-MM-DD HH:MM:SS`; :since is ISO, so the space becomes a T before comparing.
SELECT substr(replace(started_at, ' ', 'T'), 1, 13) AS hour, session_class AS persona, COUNT(*) AS started
FROM agent_session
WHERE replace(started_at, ' ', 'T') >= :since
GROUP BY hour, session_class
ORDER BY hour, session_class;

-- name: scoreboard-live-sessions
-- Agent sessions running now, by class.
SELECT session_class AS persona, COUNT(*) AS running
FROM agent_session
WHERE status = 'running' AND ended_at IS NULL
GROUP BY session_class;
