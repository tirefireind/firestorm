-- The web half of the event feed. Return compact, structured projections, never transcript bodies.
-- name: migration_0001_event_feed#
CREATE INDEX event_feed_runner ON event (kind, created_at)
WHERE kind IN ('agent_start', 'agent_settled', 'runner_stopped', 'pi_process_exited', 'rpc_error');
CREATE INDEX event_feed_model_errors ON event (created_at)
WHERE kind = 'message_end' AND json_extract(body, '$.message.stopReason') = 'error';
CREATE INDEX event_feed_review_repair_circuit ON event (created_at)
WHERE kind = 'review_repair_circuit_open';
CREATE TABLE project_reconcile_event (
    id INTEGER PRIMARY KEY,
    project TEXT NOT NULL,
    at TEXT NOT NULL,
    status TEXT NOT NULL,
    detail TEXT NOT NULL
);
CREATE INDEX project_reconcile_event_by_project ON project_reconcile_event (project, id);

-- name: record-project-reconcile!
-- Repeated identical outcomes (including unchanged polls) need only one timeline entry.
INSERT INTO project_reconcile_event (project, at, status, detail)
SELECT :project, :at, :status, :detail
WHERE NOT EXISTS (
    SELECT 1 FROM project_reconcile_event
    WHERE id = (SELECT MAX(id) FROM project_reconcile_event WHERE project = :project)
    AND (:seed OR (status = :status AND detail = :detail))
);

-- name: migration_0022_pr_owner_wake_feed#
CREATE INDEX event_feed_pr_owner_wake ON event (created_at) WHERE kind = 'pr_owner_wake';

-- name: feed-jobs
SELECT j.id, COALESCE(j.project, c.project) AS project, COALESCE(j.project_forge, c.forge) AS project_forge
FROM job AS j LEFT JOIN conversation AS c ON j.id = c.job_id
WHERE (:job_id IS NULL OR j.id = :job_id);

-- name: feed-web-events
WITH sessions AS (
    SELECT
        id, job_id, persona, task_ref, tasking, status, started_at, ended_at,
        CASE
            WHEN persona = 'critic' THEN 'review'
            WHEN persona IN ('rebaser', 'resolver') OR task_ref LIKE 'rebase:%' OR task_ref LIKE 'trusted-refresh:%'
                THEN 'rebase'
            WHEN persona IN ('mender', 'finisher', 'implementer') THEN 'mend'
            WHEN persona IN ('watchdog', 'search') THEN 'watchdog'
            ELSE persona
        END AS actor
    FROM agent_session
    WHERE (:job_id IS NULL OR job_id = :job_id)
), feed AS (
    SELECT
        'session:' || id AS id, started_at AS at, job_id, 'dispatch' AS kind, 'session_registered' AS source,
        'Session registered · ' || tasking AS summary, id AS session_id, NULL AS pr, 0 AS noop,
        json_array(persona, 'actor:' || actor) AS nodes,
        json_object('role', persona, 'assignment', task_ref, 'tier', 'llm') AS detail
    FROM sessions
    UNION ALL
    SELECT
        'session-end:' || id, ended_at, job_id, 'lifecycle', 'session_ended', 'Session archived · ' || tasking,
        id, NULL, 0, json_array(persona, 'actor:' || actor), json_object('role', persona, 'assignment', task_ref)
    FROM sessions WHERE ended_at IS NOT NULL
    UNION ALL
    SELECT
        'runner:' || e.seq, COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at), e.job_id,
        CASE
            WHEN e.kind IN ('message_end', 'rpc_error', 'pi_process_exited') THEN 'error' ELSE 'lifecycle'
        END,
        CASE WHEN e.kind = 'message_end' THEN 'model_error' ELSE e.kind END,
        CASE WHEN e.kind = 'message_end' THEN 'Model error' ELSE replace(e.kind, '_', ' ') END || ' · ' || s.tasking,
        s.id, NULL, 0, json_array(s.persona, 'actor:' || s.actor),
        json_object('event_seq', e.seq, 'role', s.persona, 'assignment', s.task_ref,
                    'return_code', json_extract(e.body, '$.return_code'),
                    'message', substr(COALESCE(json_extract(e.body, '$.message.errorMessage'), json_extract(e.body, '$.error')), 1, 600))
    FROM event AS e INNER JOIN sessions AS s ON e.session_id = s.id
    WHERE (
        e.kind IN ('agent_start', 'agent_settled', 'runner_stopped', 'pi_process_exited', 'rpc_error')
        OR (e.kind = 'message_end' AND json_extract(e.body, '$.message.stopReason') = 'error')
    ) AND (:job_id IS NULL OR e.job_id = :job_id)
    UNION ALL
    SELECT
        'review-repair-circuit:' || e.seq, e.created_at, e.job_id, 'lifecycle', e.kind,
        'Review-repair circuit opened · PR #' || json_extract(e.body, '$.pr'),
        NULLIF(e.session_id, ''), CAST(json_extract(e.body, '$.pr') AS INTEGER), 0,
        json_array('actor:review', 'actor:mend', 'pr:' || json_extract(e.body, '$.pr')), e.body
    FROM event AS e
    WHERE e.kind = 'review_repair_circuit_open' AND (:job_id IS NULL OR e.job_id = :job_id)
    UNION ALL
    SELECT
        'pr-owner-wake:' || e.seq, e.created_at, e.job_id, 'lifecycle', e.kind,
        'Owner woke for PR #' || json_extract(e.body, '$.pr'),
        e.session_id, json_extract(e.body, '$.pr'), 0,
        json_array('actor:review', 'actor:mend', 'pr:' || json_extract(e.body, '$.pr')), e.body
    FROM event AS e
    WHERE e.kind = 'pr_owner_wake' AND (:job_id IS NULL OR e.job_id = :job_id)
    UNION ALL
    SELECT
        'conversation-auto-closed:' || e.seq, COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at),
        e.job_id, 'lifecycle', e.kind,
        CASE WHEN json_extract(e.body, '$.reason') = 'helper_finished' THEN 'Apex helper finished'
            ELSE 'Conversation auto-closed · owned PRs merged' END,
        e.session_id, json_extract(e.body, '$.merged_prs[0]'), 0,
        (SELECT json_group_array('pr:' || value) FROM json_each(e.body, '$.merged_prs')), e.body
    FROM event AS e
    WHERE e.kind = 'conversation_auto_closed' AND (:job_id IS NULL OR e.job_id = :job_id)
    UNION ALL
    SELECT
        'conversation-legacy-retired:' || e.seq, json_extract(e.body, '$.recorded_at'),
        e.job_id, 'lifecycle', e.kind, 'Legacy helper retired · workspace retained',
        e.session_id, NULL, 0, '[]', e.body
    FROM event AS e
    WHERE e.kind = 'conversation_legacy_retired' AND (:job_id IS NULL OR e.job_id = :job_id)
    UNION ALL
    SELECT
        'agent-signal:' || e.seq, e.created_at, e.job_id,
        CASE WHEN e.kind = 'agent_notification' THEN 'notification' ELSE 'trigger' END, e.kind,
        CASE WHEN e.kind = 'agent_notification' THEN json_extract(e.body, '$.title')
            ELSE 'Scheduled wake · ' || json_extract(e.body, '$.reason') END,
        e.session_id, NULL, 0, json_array(), e.body
    FROM event AS e
    WHERE e.kind IN ('agent_notification', 'agent_wake_fired') AND (:job_id IS NULL OR e.job_id = :job_id)
)
SELECT
    feed.id, strftime('%Y-%m-%dT%H:%M:%fZ', feed.at) AS at, feed.job_id, feed.kind, feed.source,
    feed.summary, feed.session_id, feed.pr, feed.noop, feed.detail, feed.nodes, COALESCE(j.project, c.project) AS project
FROM feed LEFT JOIN job AS j ON j.id = feed.job_id
LEFT JOIN conversation AS c ON c.job_id = feed.job_id
WHERE (:project IS NULL OR COALESCE(j.project, c.project) = :project)
AND (:jobs IS NULL OR feed.job_id IN (SELECT value FROM json_each(:jobs)))
AND (:kind IS NULL OR feed.kind = :kind)
AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(feed.nodes) WHERE value = :node))
AND (:since IS NULL OR strftime('%Y-%m-%dT%H:%M:%fZ', feed.at) >= :since)
ORDER BY at DESC, feed.id DESC LIMIT :limit;

-- name: feed-session-links
SELECT id FROM agent_session WHERE id IN (SELECT value FROM json_each(:ids));

-- name: feed-active-sessions
SELECT persona, task_ref FROM agent_session WHERE job_id = :job_id AND status IN ('running', 'unknown');

-- name: feed-reconcile-events
SELECT
    'reconcile:' || id AS id, strftime('%Y-%m-%dT%H:%M:%fZ', at) AS at, project,
    CASE WHEN status = 'error' THEN 'error' ELSE 'reconcile' END AS kind,
    'project_reconcile' AS source, 'Stormfile reconcile · ' || status AS summary,
    status = 'unchanged' AS noop, detail
FROM project_reconcile_event
WHERE (:project IS NULL OR project = :project)
AND (:kind IS NULL OR :kind = CASE WHEN status = 'error' THEN 'error' ELSE 'reconcile' END)
AND (:include_noop OR status != 'unchanged')
ORDER BY at DESC, 'reconcile:' || project_reconcile_event.id DESC LIMIT :limit;
