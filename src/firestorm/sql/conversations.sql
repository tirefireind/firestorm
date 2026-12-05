-- name: insert-conversation!
INSERT INTO conversation (id, job_id, project, forge, mode, launch)
VALUES (:id, :job_id, :project, :forge, :mode, :launch);

-- name: conversation?
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.state
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
WHERE c.id = :id;

-- name: conversation-for-job?
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.state
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
WHERE c.job_id = :job_id;

-- name: conversations
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.state
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
ORDER BY c.created_at DESC, c.id ASC;

-- name: legacy-goal-jobs
SELECT j.id FROM job AS j
WHERE j.tracker LIKE 'goal:%' AND NOT EXISTS (
    SELECT 1 FROM conversation AS c
    WHERE c.job_id = j.id
);

-- name: conversation-launch?
SELECT launch FROM conversation
WHERE job_id = :job_id AND launch IS NOT NULL;

-- name: attach-conversation!
UPDATE conversation SET storm_id = :storm_id
WHERE id = :id;

-- name: reject-queued-conversation-messages!
UPDATE session_message SET status = 'rejected'
WHERE status = 'queued' AND session_id IN (
    SELECT id FROM agent_session
    WHERE job_id = :job_id
);

-- name: reject-queued-conversation-replies!
UPDATE reply SET status = 'rejected'
WHERE status = 'queued' AND consultation_id IN (
    SELECT id FROM consultation
    WHERE job_id = :job_id
);
