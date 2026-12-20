-- name: sidebar-entries
-- The durable inputs to the sidebar. Only live sessions in open, unpaused jobs need activity projected.
-- Sort so storage order and repeated writes of identical data cannot invalidate the sidebar.
SELECT
    JSON_ARRAY('job', id, title, tracker, state, project, project_forge, parent_job_id, star_order) AS entry,
    NULL AS activity_session_id,
    NULL AS activity_session_status
FROM job
WHERE substr(tracker, 1, 5) != 'tank:'
UNION ALL
SELECT JSON_ARRAY('conversation', id, job_id, project, forge, mode, storm_id), NULL, NULL
FROM conversation
UNION ALL
SELECT
    JSON_ARRAY('session', s.id, s.job_id, s.session_class, s.daemon, s.status, s.started_at, i.agent_id),
    CASE WHEN j.state NOT IN ('archived', 'done', 'paused', 'stopped') THEN s.id END,
    s.status
FROM agent_session AS s
INNER JOIN job AS j ON s.job_id = j.id
LEFT JOIN agent_identity AS i ON s.id = i.session_id
WHERE s.status IN ('running', 'unknown')
UNION ALL
SELECT JSON_ARRAY('checkout', path), NULL, NULL
FROM project_checkout
ORDER BY entry;
