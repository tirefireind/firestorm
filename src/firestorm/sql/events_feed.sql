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

-- name: migration_0025_web_feed_top_n#
-- Index the rendered millisecond timestamp, not the raw text: SQLite defaults, ISO offsets,
-- and recorded_at overrides don't share a lexical order. '' sorts where NULL did (last in DESC).
CREATE INDEX event_feed_session_start_top ON agent_session (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') DESC, ('session:' || id) DESC
);
CREATE INDEX event_feed_session_end_top ON agent_session (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', ended_at), '') DESC, ('session-end:' || id) DESC
) WHERE ended_at IS NOT NULL;
CREATE INDEX event_feed_runner_top ON event (
    (CASE WHEN kind IN ('message_end', 'rpc_error', 'pi_process_exited') THEN 'error' ELSE 'lifecycle' END),
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(json_extract(body, '$.recorded_at'), created_at)), '') DESC,
    ('runner:' || seq) DESC, job_id, session_id
) WHERE kind IN ('agent_start', 'agent_settled', 'runner_stopped', 'pi_process_exited', 'rpc_error')
    OR (kind = 'message_end' AND json_extract(body, '$.message.stopReason') = 'error');
CREATE INDEX event_feed_created_top ON event (
    kind, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', created_at), '') DESC, CAST(seq AS TEXT) DESC, job_id
) WHERE kind = 'review_repair_circuit_open' OR kind = 'pr_owner_wake'
    OR kind = 'agent_notification' OR kind = 'agent_wake_fired';
CREATE INDEX event_feed_auto_closed_top ON event (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(json_extract(body, '$.recorded_at'), created_at)), '') DESC,
    ('conversation-auto-closed:' || seq) DESC, job_id
) WHERE kind = 'conversation_auto_closed';
CREATE INDEX event_feed_retired_top ON event (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', json_extract(body, '$.recorded_at')), '') DESC,
    ('conversation-legacy-retired:' || seq) DESC, job_id
) WHERE kind = 'conversation_legacy_retired';

-- name: feed-jobs
SELECT j.id, COALESCE(j.project, c.project) AS project, COALESCE(j.project_forge, c.forge) AS project_forge
FROM job AS j LEFT JOIN conversation AS c ON j.id = c.job_id
WHERE (:job_id IS NULL OR j.id = :job_id);

-- name: feed-web-events
-- Every arm applies its filters before taking its top N in the final sort order. A row
-- below N in its own arm cannot reach the merged top N. Keep the sort keys in sync with
-- the indexes (in particular, seq ties are compared as text, not as rowids).
WITH project_jobs AS (
    SELECT id FROM job WHERE project = :project
    UNION ALL
    SELECT c.job_id FROM conversation AS c LEFT JOIN job AS j ON j.id = c.job_id
    WHERE c.project = :project AND j.project IS NULL
), sessions AS NOT MATERIALIZED (
    SELECT id, job_id, session_class, task_ref, tasking, started_at, ended_at,
           -- Interpret the installed display projection here so node filtering
           -- stays inside each indexed top-N arm. Keep precedence in sync with session_actor_node.
           json_array(session_class, 'actor:' || COALESCE(
               (SELECT value FROM json_each(:presentation, '$.fixed_actors') WHERE key = session_class),
               (SELECT value FROM json_each(:presentation, '$.task_actors')
                WHERE instr(lower(task_ref), key) = 1 ORDER BY id LIMIT 1),
               (SELECT value FROM json_each(:presentation, '$.class_actors') WHERE key = session_class),
               session_class
           )) AS nodes
    FROM agent_session
    WHERE (:job_id IS NULL OR job_id = :job_id)
), scoped_sessions AS NOT MATERIALIZED (
    SELECT * FROM sessions
    WHERE (:jobs IS NULL OR job_id IN (SELECT value FROM json_each(:jobs)))
    AND (:project IS NULL OR job_id IN (SELECT id FROM project_jobs))
), scoped_events AS NOT MATERIALIZED (
    SELECT *, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', created_at), '') AS created_key
    FROM event AS e
    WHERE (:job_id IS NULL OR e.job_id = :job_id)
    AND (:jobs IS NULL OR e.job_id IN (SELECT value FROM json_each(:jobs)))
    AND (:project IS NULL OR e.job_id IN (SELECT id FROM project_jobs))
), runner AS NOT MATERIALIZED (
    SELECT
        'runner:' || e.seq AS id,
        COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at)), '') AS at_key,
        e.job_id, CASE WHEN e.kind IN ('message_end', 'rpc_error', 'pi_process_exited') THEN 'error' ELSE 'lifecycle' END AS kind,
        CASE WHEN e.kind = 'message_end' THEN 'model_error' ELSE e.kind END AS source,
        CASE WHEN e.kind = 'message_end' THEN 'Model error' ELSE replace(e.kind, '_', ' ') END || ' · ' || s.tasking AS summary,
        s.id AS session_id, NULL AS pr, 0 AS noop, s.nodes,
        json_object('event_seq', e.seq, 'role', s.session_class, 'assignment', s.task_ref,
                    'return_code', json_extract(e.body, '$.return_code'),
                    'message', substr(COALESCE(json_extract(e.body, '$.message.errorMessage'), json_extract(e.body, '$.error')), 1, 600)) AS detail
    -- Walk the event index in feed order, looking up the matching session per candidate.
    FROM scoped_events AS e CROSS JOIN sessions AS s ON e.session_id = s.id
    WHERE e.kind IN ('agent_start', 'agent_settled', 'runner_stopped', 'pi_process_exited', 'rpc_error')
        OR (e.kind = 'message_end' AND json_extract(e.body, '$.message.stopReason') = 'error')
), feed AS (
    SELECT * FROM (
        SELECT
            'session:' || id AS id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') AS at_key,
            job_id, 'dispatch' AS kind, 'session_registered' AS source, 'Session registered · ' || tasking AS summary,
            id AS session_id, NULL AS pr, 0 AS noop, nodes,
            json_object('role', session_class, 'assignment', task_ref, 'tier', 'llm') AS detail
        FROM scoped_sessions
        WHERE (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, 'session:' || scoped_sessions.id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'session-end:' || id AS id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', ended_at), '') AS at_key,
            job_id, 'lifecycle' AS kind, 'session_ended' AS source, 'Session archived · ' || tasking AS summary,
            id AS session_id, NULL AS pr, 0 AS noop, nodes, json_object('role', session_class, 'assignment', task_ref) AS detail
        FROM scoped_sessions
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND ended_at IS NOT NULL
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, 'session-end:' || scoped_sessions.id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT * FROM runner
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND kind = 'lifecycle'
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT * FROM runner
        WHERE (:kind IS NULL OR :kind = 'error') AND kind = 'error'
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'review-repair-circuit:' || seq AS id, created_key AS at_key, job_id, 'lifecycle' AS kind, e.kind AS source,
            'Review-repair circuit opened · PR #' || json_extract(body, '$.pr') AS summary,
            NULLIF(session_id, '') AS session_id, CAST(json_extract(body, '$.pr') AS INTEGER) AS pr, 0 AS noop,
            json_array('actor:review', 'actor:mend', 'pr:' || json_extract(body, '$.pr')) AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND e.kind = 'review_repair_circuit_open'
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, CAST(seq AS TEXT) DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'pr-owner-wake:' || seq AS id, created_key AS at_key, job_id, 'lifecycle' AS kind, e.kind AS source,
            'Owner woke for PR #' || json_extract(body, '$.pr') AS summary,
            session_id, json_extract(body, '$.pr') AS pr, 0 AS noop,
            json_array('actor:review', 'actor:mend', 'pr:' || json_extract(body, '$.pr')) AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND e.kind = 'pr_owner_wake'
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, CAST(seq AS TEXT) DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'conversation-auto-closed:' || seq AS id,
            COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', COALESCE(json_extract(body, '$.recorded_at'), created_at)), '') AS at_key,
            job_id, 'lifecycle' AS kind, e.kind AS source,
            CASE WHEN json_extract(body, '$.reason') = 'helper_finished' THEN 'Apex helper finished'
                ELSE 'Conversation auto-closed · owned PRs merged' END AS summary,
            session_id, json_extract(body, '$.merged_prs[0]') AS pr, 0 AS noop,
            (SELECT json_group_array('pr:' || value) FROM json_each(e.body, '$.merged_prs')) AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND e.kind = 'conversation_auto_closed'
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'conversation-legacy-retired:' || seq AS id,
            COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', json_extract(body, '$.recorded_at')), '') AS at_key,
            job_id, 'lifecycle' AS kind, e.kind AS source, 'Legacy helper retired · workspace retained' AS summary,
            session_id, NULL AS pr, 0 AS noop, '[]' AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'lifecycle') AND e.kind = 'conversation_legacy_retired' AND :node IS NULL
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'agent-signal:' || seq AS id, created_key AS at_key, job_id, 'notification' AS kind, e.kind AS source,
            json_extract(body, '$.title') AS summary, session_id, NULL AS pr, 0 AS noop, '[]' AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'notification') AND e.kind = 'agent_notification' AND :node IS NULL
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        ORDER BY at_key DESC, CAST(seq AS TEXT) DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'agent-signal:' || seq AS id, created_key AS at_key, job_id, 'trigger' AS kind, e.kind AS source,
            'Scheduled wake · ' || json_extract(body, '$.reason') AS summary,
            session_id, NULL AS pr, 0 AS noop, '[]' AS nodes, body AS detail
        FROM scoped_events AS e
        WHERE (:kind IS NULL OR :kind = 'trigger') AND e.kind = 'agent_wake_fired' AND :node IS NULL
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        ORDER BY at_key DESC, CAST(seq AS TEXT) DESC LIMIT :limit
    )
)
SELECT
    feed.id, NULLIF(feed.at_key, '') AS at, feed.job_id, feed.kind, feed.source,
    feed.summary, feed.session_id, feed.pr, feed.noop, feed.detail, feed.nodes, COALESCE(j.project, c.project) AS project
FROM feed LEFT JOIN job AS j ON j.id = feed.job_id
LEFT JOIN conversation AS c ON c.job_id = feed.job_id
ORDER BY feed.at_key DESC, feed.id DESC LIMIT :limit;

-- name: feed-session-links
SELECT id FROM agent_session WHERE id IN (SELECT value FROM json_each(:ids));

-- name: feed-active-sessions
SELECT session_class, task_ref FROM agent_session WHERE job_id = :job_id AND status IN ('running', 'unknown');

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
