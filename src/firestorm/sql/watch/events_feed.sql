-- name: migration_0037_event_feed_sweeps#
CREATE TABLE watch_sweep_event (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    at TEXT NOT NULL,
    reason TEXT NOT NULL,
    error TEXT,
    noop INTEGER NOT NULL,
    triggers TEXT NOT NULL,
    first_trace INTEGER,
    last_trace INTEGER
);
CREATE INDEX watch_sweep_event_by_watch ON watch_sweep_event (watch_id, last_trace);
CREATE INDEX decision_trace_by_revision ON decision_chart_trace (watch_id, entity_key, revision, phase, id);

-- name: migration_0048_pr_feed_facts#
ALTER TABLE watch_case ADD COLUMN pr_detail TEXT;
ALTER TABLE auto_rebase ADD COLUMN base_ref TEXT;
ALTER TABLE watch_rebase ADD COLUMN base_ref TEXT;
CREATE TABLE pr_feed_fact (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    at TEXT NOT NULL,
    pr INTEGER NOT NULL,
    source TEXT NOT NULL,
    detail TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    session_id TEXT,
    UNIQUE (watch_id, source, dedupe_key)
);
CREATE INDEX pr_feed_fact_recent ON pr_feed_fact (watch_id, at);

-- name: record-pr-feed-fact!
INSERT INTO pr_feed_fact (watch_id, at, pr, source, detail, dedupe_key, session_id)
VALUES (:watch_id, :at, :pr, :source, :detail, :dedupe_key, :session_id)
ON CONFLICT (watch_id, source, dedupe_key) DO NOTHING;

-- name: set-auto-rebase-feed-base!
UPDATE auto_rebase SET base_ref = :base_ref WHERE id = :id;

-- name: set-rebase-feed-base!
UPDATE watch_rebase SET base_ref = :base_ref
WHERE watch_id = :watch_id AND pr = :pr AND head_sha = :head_sha AND base_sha = :base_sha;

-- name: feed-watermark?
SELECT
    (SELECT COALESCE(MAX(id), 0) FROM decision_chart_trace) AS trace_id,
    (SELECT COALESCE(MAX(id), 0) FROM state_transition_event) AS transition_id;

-- name: feed-sweep-traces?
-- Keep replay receipts linked to their sweep, but requests are not activity by themselves.
SELECT MIN(id) AS first_trace, MAX(id) AS last_trace,
       MAX(chart NOT IN ('supervisor_follow', 'review_reactor')) AS has_activity
FROM decision_chart_trace WHERE watch_id = :watch_id AND id > :trace_id;

-- name: feed-sweep-changed?
SELECT 1 AS changed FROM state_transition_event
WHERE watch_id = :watch_id AND id > :transition_id LIMIT 1;

-- name: insert-watch-sweep-event!
INSERT INTO watch_sweep_event (watch_id, at, reason, error, noop, triggers, first_trace, last_trace, sweep_token)
VALUES (:watch_id, :at, :reason, :error, :noop, :triggers, :first_trace, :last_trace, :sweep_token);

-- Freeze the observed decision and the triggering sweep at dispatch. A missing
-- or negative predecessor still gets a marker so later rows cannot invent a cause.
-- name: record-dispatch-decision-cause!
INSERT INTO dispatch_decision_cause (activation_id, trace_id, sweep_token)
SELECT :activation_id, d.id,
       CASE WHEN d.exit_kind = 'active' AND d.effect = '' THEN d.latest_sweep ELSE '' END
FROM (SELECT 1) LEFT JOIN decision_chart_trace AS d ON d.id = (
    SELECT id FROM decision_chart_trace WHERE watch_id = :watch_id AND entity_key = :entity_key
        AND revision = :revision AND phase = 'settled' AND observed_at <= :at
    ORDER BY id DESC LIMIT 1
);

-- name: migration_0049_pr_dispatch_feed#
-- Share the normalized PR results with routine briefings, without changing the raw feed.
-- Origin identifies the backing row for the capture triggers below.
CREATE VIEW pr_dispatch_feed (id, at, job_id, kind, source, summary, session_id, pr, noop, nodes, detail,
                              origin, origin_row) AS
    SELECT
        'review-finish:' || activation_id, finished_at, watch_id,
        CASE WHEN state = 'failed' THEN 'error' ELSE 'verdict' END, 'review_result',
        'Review ' || replace(state, '_', ' ') || ' · PR #' || pr || COALESCE(' · ' || replace(verdict, '_', ' '), ''),
        activation_id, pr, 0, json_array('critic', 'actor:review', 'pr:' || pr),
        json_patch(
            json_object('state', state, 'verdict', verdict, 'revision', head_sha, 'review_url', review_url, 'detail', detail,
                        'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha, 'outcome', state,
                        'verdict_source', 'firestorm_reviewer', 'action_required', json('false')),
            COALESCE(pr_detail, '{}')
        ), 'watch_case', rowid
    FROM watch_case WHERE finished_at IS NOT NULL
    UNION ALL
    SELECT
        'pr-fact:' || id, at, watch_id, CASE source WHEN 'pr_action_required' THEN 'lifecycle' ELSE 'verdict' END,
        source, json_extract(detail, '$.summary'), session_id, pr, 0,
        json_array('critic', 'actor:review', 'pr:' || pr), detail, 'pr_feed_fact', id
    FROM pr_feed_fact
    UNION ALL
    SELECT
        'repair-finish:' || c.activation_id, c.finished_at, c.watch_id,
        CASE WHEN c.state = 'failed' THEN 'error' ELSE 'verdict' END, 'repair_result',
        'Repair ' || replace(c.state, '_', ' ') || ' · span #' || c.span, c.activation_id, c.pr, 0,
        json_array('mender', CASE WHEN c.kind = 'rebase' THEN 'actor:rebase' ELSE 'actor:mend' END, 'span:' || c.span, 'pr:' || c.pr),
        json_patch(
            json_object('state', c.state, 'span', c.span, 'revision', NULLIF(c.head_sha, ''), 'pr_url', c.pr_url, 'detail', c.detail),
            CASE WHEN r.state = 'published' AND r.new_head_sha != '' THEN
                json_object('outcome', 'rebased', 'head_sha', r.head_sha, 'base_ref', r.base_ref, 'base_sha', r.base_sha,
                            'repo_key', r.repo_key, 'new_head_sha', r.new_head_sha, 'action_required', json('false'))
            ELSE '{}' END
        ), 'mend_case', c.rowid
    FROM mend_case AS c LEFT JOIN watch_rebase AS r ON r.activation_id = c.activation_id
    WHERE c.finished_at IS NOT NULL
    UNION ALL
    SELECT
        'rebase:' || watch_id || ':' || pr || ':' || head_sha || ':' || base_sha, updated_at, watch_id,
        'dispatch', 'classical_rebase', '$0 rebase · ' || state || ' · PR #' || pr, NULL, pr, 0,
        json_array('actor:rebase', 'pr:' || pr, 'span:' || span, 'effect:rebase'),
        json_object('tier', 'classical', 'state', state, 'revision', head_sha, 'base', base_sha, 'detail', detail,
                    'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha,
                    'outcome', CASE WHEN state = 'published' THEN 'rebased' ELSE state END,
                    'repo_key', NULLIF(repo_key, ''), 'new_head_sha', NULLIF(new_head_sha, ''), 'action_required', json('false')),
        'watch_rebase', rowid
    FROM watch_rebase WHERE activation_id IS NULL AND state NOT IN ('pending', 'running')
    UNION ALL
    SELECT
        'auto-rebase:' || id, finished_at, watch_id, 'dispatch', 'classical_auto_rebase',
        '$0 host auto-rebase · ' || outcome || ' · PR #' || pr, NULL, pr, 0,
        json_array('actor:rebase', 'pr:' || pr, 'effect:rebase'),
        json_object('tier', 'classical', 'state', outcome, 'revision', head_sha, 'base', base_sha,
                    'new_head_sha', new_head_sha, 'detail', detail,
                    'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha,
                    'outcome', outcome, 'repo_key', repo, 'action_required', json('false')),
        'auto_rebase', id
    FROM auto_rebase WHERE finished_at IS NOT NULL;

-- Capture routine projections in the originating SQLite write transaction. Sweep
-- timestamps are neither a cross-source ordering nor a visibility watermark.
CREATE TABLE pr_routine_event (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL UNIQUE,
    pr INTEGER NOT NULL,
    source TEXT NOT NULL,
    detail TEXT NOT NULL,
    repo_key TEXT NOT NULL
);

CREATE VIEW pr_routine_candidate AS
SELECT id, pr, source, detail, origin, origin_row,
    COALESCE(json_extract(detail, '$.repo_key'),
             NULLIF(json_extract(detail, '$.forge'), '') || '/' || NULLIF(json_extract(detail, '$.repo'), '')) AS repo_key
FROM pr_dispatch_feed
WHERE source IN ('review_result', 'classical_rebase', 'classical_auto_rebase', 'repair_result')
AND pr IS NOT NULL
AND json_type(detail, '$.action_required') = 'false'
AND NULLIF(json_extract(detail, '$.base_ref'), '') IS NOT NULL
AND NULLIF(json_extract(detail, '$.head_sha'), '') IS NOT NULL
AND NULLIF(json_extract(detail, '$.outcome'), '') IS NOT NULL;

-- No backfill: digests are forward-only. Updating an existing projection (e.g.
-- releasing a held review) replaces its snapshot and allocates a fresh sequence.
CREATE TRIGGER capture_routine_review AFTER UPDATE OF finished_at ON watch_case
WHEN NEW.finished_at IS NOT NULL
BEGIN
    INSERT OR REPLACE INTO pr_routine_event (id, pr, source, detail, repo_key)
    SELECT id, pr, source, detail, repo_key FROM pr_routine_candidate
    WHERE origin = 'watch_case' AND origin_row = NEW.rowid AND repo_key IS NOT NULL;
END;

CREATE TRIGGER capture_routine_workflow AFTER INSERT ON pr_feed_fact
WHEN NEW.source = 'review_result'
BEGIN
    INSERT OR REPLACE INTO pr_routine_event (id, pr, source, detail, repo_key)
    SELECT id, pr, source, detail, repo_key FROM pr_routine_candidate
    WHERE origin = 'pr_feed_fact' AND origin_row = NEW.id AND repo_key IS NOT NULL;
END;

CREATE TRIGGER capture_routine_repair AFTER UPDATE OF finished_at ON mend_case
WHEN NEW.finished_at IS NOT NULL AND NEW.kind = 'rebase'
BEGIN
    INSERT OR REPLACE INTO pr_routine_event (id, pr, source, detail, repo_key)
    SELECT id, pr, source, detail, repo_key FROM pr_routine_candidate
    WHERE origin = 'mend_case' AND origin_row = NEW.rowid AND repo_key IS NOT NULL;
END;

CREATE TRIGGER capture_routine_rebase AFTER UPDATE OF state, new_head_sha ON watch_rebase
WHEN NEW.activation_id IS NULL AND (NEW.state != 'published' OR NULLIF(NEW.new_head_sha, '') IS NOT NULL)
BEGIN
    INSERT OR REPLACE INTO pr_routine_event (id, pr, source, detail, repo_key)
    SELECT id, pr, source, detail, repo_key FROM pr_routine_candidate
    WHERE origin = 'watch_rebase' AND origin_row = NEW.rowid AND repo_key IS NOT NULL;
END;

CREATE TRIGGER capture_routine_auto_rebase AFTER UPDATE OF finished_at ON auto_rebase
WHEN NEW.finished_at IS NOT NULL
BEGIN
    INSERT OR REPLACE INTO pr_routine_event (id, pr, source, detail, repo_key)
    SELECT id, pr, source, detail, repo_key FROM pr_routine_candidate
    WHERE origin = 'auto_rebase' AND origin_row = NEW.id AND repo_key IS NOT NULL;
END;

-- name: migration_0056_dispatch_feed_top_n#
-- Match the feed's normalized time and *textual* ID order, including ties.
CREATE INDEX IF NOT EXISTS dispatch_feed_sweep_top ON watch_sweep_event (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', at), '') DESC, ('sweep:' || id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_sweep_active_top ON watch_sweep_event (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', at), '') DESC, ('sweep:' || id) DESC, watch_id
) WHERE NOT noop;
CREATE INDEX IF NOT EXISTS dispatch_feed_decision_top ON decision_chart_trace (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', observed_at), '') DESC, ('decision:' || id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_decision_active_top ON decision_chart_trace (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', observed_at), '') DESC, ('decision:' || id) DESC, watch_id
) WHERE chart NOT IN ('supervisor_follow', 'review_reactor') AND exit_kind != 'out_of_scope' AND effect != 'observe';
CREATE INDEX IF NOT EXISTS dispatch_feed_review_start_top ON watch_case (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') DESC, ('review-start:' || activation_id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_repair_start_top ON mend_case (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') DESC, ('repair-start:' || activation_id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_review_finish_top ON watch_case (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', finished_at), '') DESC, ('review-finish:' || activation_id) DESC, watch_id
) WHERE finished_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS dispatch_feed_pr_fact_top ON pr_feed_fact (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', at), '') DESC, ('pr-fact:' || id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_repair_finish_top ON mend_case (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', finished_at), '') DESC, ('repair-finish:' || activation_id) DESC, watch_id
) WHERE finished_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS dispatch_feed_rebase_top ON watch_rebase (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', updated_at), '') DESC, ('rebase:' || watch_id || ':' || pr || ':' || head_sha || ':' || base_sha) DESC, watch_id
) WHERE activation_id IS NULL AND state NOT IN ('pending', 'running');
CREATE INDEX IF NOT EXISTS dispatch_feed_auto_rebase_top ON auto_rebase (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', finished_at), '') DESC, ('auto-rebase:' || id) DESC, watch_id
) WHERE finished_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS dispatch_feed_oscillation_top ON review_finding_rejection (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', recorded_at), '') DESC, ('review-oscillation:' || activation_id) DESC, watch_id
);
CREATE INDEX IF NOT EXISTS dispatch_feed_triage_top ON state_transition_event (
    COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') DESC, ('triage:' || id) DESC, watch_id
) WHERE event = 'ci_triage_rerun';

-- name: feed-dispatch-events
-- All filters precede each arm's limit, in the final sort order. For the two
-- large streams, choose either the full or the non-noop index at runtime.
WITH jobs AS (SELECT value FROM json_each(:jobs)),
-- Reuse the historical node labels across the start, result and rejection arms.
feed_labels AS (
    SELECT 'critic' AS review_label,
           'mender' AS repair_label
),
sweeps AS NOT MATERIALIZED (
    SELECT id, watch_id, reason, error, noop, triggers, last_trace, 'sweep:' || id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', at), '') AS at_key,
        CASE WHEN error IS NULL THEN 'trigger' ELSE 'error' END AS kind,
        CASE WHEN reason = 'workflow_binding' THEN '[]' ELSE json_array('trigger', 'trigger:' || watch_id) END AS nodes
    FROM watch_sweep_event
    WHERE (:job_id IS NULL OR watch_id = :job_id)
    AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
    AND (:kind IS NULL OR :kind IN ('trigger', 'error')) AND (:kind IS NULL OR :kind = kind)
    AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
    AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
), top_sweeps AS MATERIALIZED (
    SELECT * FROM (
        SELECT * FROM sweeps WHERE :include_noop
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT * FROM sweeps WHERE NOT COALESCE(:include_noop, 0) AND NOT noop
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
), decisions AS NOT MATERIALIZED (
    SELECT id, watch_id, entity_key, revision, phase, chart, digest, path, exit_kind, effect, 'decision:' || id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', observed_at), '') AS at_key,
        chart NOT IN ('supervisor_follow', 'review_reactor') AND exit_kind != 'out_of_scope' AND effect != 'observe' AS has_activity,
        CASE WHEN chart = 'review_turn' OR entity_key LIKE 'pr:%' THEN 'actor:review'
             WHEN chart = 'mend_turn' OR entity_key LIKE 'span:%' THEN 'actor:mend' END AS actor_node
    FROM decision_chart_trace
    WHERE (:job_id IS NULL OR watch_id = :job_id)
    AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
    AND (:kind IS NULL OR :kind = 'decision')
    AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
    AND (:node IS NULL OR :node IN (chart, entity_key, 'effect:' || effect, actor_node)
        OR (:node GLOB 'policy:*' AND EXISTS (
            SELECT 1 FROM json_each(decision_chart_trace.path) WHERE 'policy:' || chart || ':' || value = :node
        )))
), top_decisions AS MATERIALIZED (
    SELECT * FROM (
        SELECT * FROM decisions WHERE :include_noop
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT * FROM decisions WHERE NOT COALESCE(:include_noop, 0) AND has_activity
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
), feed AS (
    SELECT
        feed_id AS id, at_key, watch_id AS job_id, kind,
        CASE WHEN reason = 'workflow_binding' THEN 'workflow_binding' ELSE 'watch_sweep' END AS source,
        CASE WHEN reason = 'workflow_binding' THEN 'Workflow binding' ELSE '$0 sweep · ' || reason END
            || COALESCE(' · ' || error, '') AS summary,
        NULL AS session_id, NULL AS pr, noop, nodes,
        -- Sweep endpoints are historical ID bounds, not foreign keys. Don't
        -- expose a link to a decision that offline retention removed.
        json_object('reason', reason, 'error', error, 'triggers', json(triggers), 'last_trace', (
            SELECT id FROM decision_chart_trace WHERE id = top_sweeps.last_trace
        )) AS detail
    FROM top_sweeps
    UNION ALL
    SELECT * FROM (
        SELECT
            'last-sweep:' || w.id AS id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', w.last_sweep_at), '') AS at_key, w.id AS job_id, 'error', 'watch_sweep',
            '$0 sweep · ' || w.last_error, NULL, NULL, 0, json_array('trigger', 'trigger:' || w.id) AS nodes,
            json_object('reason', w.last_sweep_reason, 'error', w.last_error)
        FROM watch AS w
        WHERE w.last_sweep_at IS NOT NULL AND w.last_error IS NOT NULL
        AND (:job_id IS NULL OR w.id = :job_id)
        AND (:jobs IS NULL OR w.id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'error')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        AND NOT EXISTS (SELECT 1 FROM watch_sweep_event AS s WHERE s.watch_id = w.id)
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT
        d.feed_id, d.at_key, d.watch_id, 'decision', 'decision_chart_trace',
        '$0 ' || d.chart || ' · ' || d.entity_key || ' · ' || d.exit_kind || COALESCE(' / ' || NULLIF(d.effect, ''), ''),
        NULL, CASE WHEN d.entity_key LIKE 'pr:%' THEN CAST(substr(d.entity_key, 4) AS INTEGER) END,
        NOT d.has_activity,
        json_insert(
            COALESCE((SELECT json_group_array('policy:' || d.chart || ':' || value) FROM json_each(d.path)), '[]'),
            '$[#]', d.chart, '$[#]', d.entity_key, '$[#]', 'effect:' || d.effect, '$[#]', d.actor_node
        ),
        json_object('chart', d.chart, 'entity', d.entity_key, 'revision', d.revision, 'phase', d.phase,
                    'path', json(d.path), 'exit', d.exit_kind, 'effect', d.effect, 'digest', d.digest,
                    'triggers', json(s.triggers), 'sweep', s.id)
    FROM top_decisions AS d
    LEFT JOIN watch_sweep_event AS s ON s.id = (
        SELECT ws.id FROM watch_sweep_event AS ws
        WHERE ws.watch_id = d.watch_id AND d.id BETWEEN ws.first_trace AND ws.last_trace
        ORDER BY ws.last_trace LIMIT 1
    )
    UNION ALL
    -- Offline trace retention pins the same review/repair predecessors, including
    -- negative ones, so removing redundant traces cannot change a dispatch's cause.
    SELECT
        'review-start:' || c.activation_id, c.at_key, c.watch_id, 'dispatch', 'review_dispatch',
        'Review dispatched · PR #' || c.pr, c.activation_id, c.pr, 0, c.nodes,
        json_object('tier', 'llm', 'revision', c.head_sha, 'base', c.base_ref, 'decision', CASE WHEN cause.activation_id IS NOT NULL THEN CASE WHEN witness.exit_kind = 'active' AND witness.effect = '' THEN cause.trace_id END ELSE (
            SELECT CASE WHEN d.exit_kind = 'active' AND d.effect = '' THEN d.id END FROM decision_chart_trace AS d
            WHERE d.watch_id = c.watch_id AND d.entity_key = 'pr:' || c.pr AND d.revision = c.head_sha
            AND d.phase = 'settled' AND d.observed_at <= c.started_at
            ORDER BY d.id DESC LIMIT 1
        ) END, 'triggers', json(CASE WHEN cause.sweep_token IS NOT NULL THEN COALESCE(sweep.triggers, '[]') END))
    FROM (
        SELECT *, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') AS at_key, json_array((SELECT review_label FROM feed_labels), 'actor:review', 'pr:' || pr) AS nodes
        FROM watch_case
        WHERE (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, 'review-start:' || activation_id DESC LIMIT :limit
    ) AS c
    LEFT JOIN dispatch_decision_cause AS cause ON cause.activation_id = c.activation_id
    LEFT JOIN decision_chart_trace AS witness ON witness.id = cause.trace_id
    LEFT JOIN watch_sweep_event AS sweep ON sweep.sweep_token = cause.sweep_token AND sweep.watch_id = c.watch_id
    UNION ALL
    SELECT
        'repair-start:' || c.activation_id, c.at_key, c.watch_id, 'dispatch', 'repair_dispatch',
        'Repair dispatched · span #' || c.span || ' · ' || c.label, c.activation_id, c.pr, 0, c.nodes,
        json_object('tier', 'llm', 'assignment', c.kind, 'span', c.span, 'revision', NULLIF(c.head_sha, ''), 'decision', CASE WHEN cause.activation_id IS NOT NULL THEN CASE WHEN witness.exit_kind = 'active' AND witness.effect = '' THEN cause.trace_id END ELSE (
            SELECT CASE WHEN d.exit_kind = 'active' AND d.effect = '' THEN d.id END FROM decision_chart_trace AS d
            WHERE c.kind = 'follow_up' AND c.head_sha != '' AND d.watch_id = c.watch_id
            AND d.entity_key = 'span:' || c.span AND d.revision = c.head_sha
            AND d.phase = 'settled' AND d.observed_at <= c.started_at
            ORDER BY d.id DESC LIMIT 1
        ) END, 'triggers', json(CASE WHEN cause.sweep_token IS NOT NULL THEN COALESCE(sweep.triggers, '[]') END))
    FROM (
        SELECT *, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') AS at_key,
            json_array((SELECT repair_label FROM feed_labels), CASE WHEN kind = 'rebase' THEN 'actor:rebase' ELSE 'actor:mend' END, 'span:' || span, 'pr:' || pr) AS nodes
        FROM mend_case
        WHERE (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, 'repair-start:' || activation_id DESC LIMIT :limit
    ) AS c
    LEFT JOIN dispatch_decision_cause AS cause ON cause.activation_id = c.activation_id
    LEFT JOIN decision_chart_trace AS witness ON witness.id = cause.trace_id
    LEFT JOIN watch_sweep_event AS sweep ON sweep.sweep_token = cause.sweep_token AND sweep.watch_id = c.watch_id
    UNION ALL
    -- These projections match pr_dispatch_feed; use the backing tables here so
    -- SQLite can rank each stream by its own index without materializing the view.
    SELECT * FROM (
        SELECT
            'review-finish:' || activation_id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', finished_at), '') AS at_key, watch_id,
            CASE WHEN state = 'failed' THEN 'error' ELSE 'verdict' END, 'review_result',
            'Review ' || replace(state, '_', ' ') || ' · PR #' || pr || COALESCE(' · ' || replace(verdict, '_', ' '), ''),
            activation_id, pr, 0, json_array((SELECT review_label FROM feed_labels), 'actor:review', 'pr:' || pr) AS nodes,
            json_patch(
                json_object('state', state, 'verdict', verdict, 'revision', head_sha, 'review_url', review_url, 'detail', detail,
                            'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha, 'outcome', state,
                            'verdict_source', 'firestorm_reviewer', 'action_required', json('false')),
                COALESCE(pr_detail, '{}')
            )
        FROM watch_case WHERE finished_at IS NOT NULL
        AND (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = CASE WHEN state = 'failed' THEN 'error' ELSE 'verdict' END)
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'pr-fact:' || id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', at), '') AS at_key, watch_id, CASE WHEN source IN ('pr_action_required', 'pr_head_changed') THEN 'lifecycle' ELSE 'verdict' END,
            source, json_extract(detail, '$.summary'), session_id, pr, 0,
            json_array((SELECT review_label FROM feed_labels), 'actor:review', 'pr:' || pr) AS nodes, detail
        FROM pr_feed_fact
        WHERE (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = CASE WHEN source IN ('pr_action_required', 'pr_head_changed') THEN 'lifecycle' ELSE 'verdict' END)
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'repair-finish:' || c.activation_id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', c.finished_at), '') AS at_key, c.watch_id,
            CASE WHEN c.state = 'failed' THEN 'error' ELSE 'verdict' END, 'repair_result',
            'Repair ' || replace(c.state, '_', ' ') || ' · span #' || c.span, c.activation_id, c.pr, 0,
            json_array((SELECT repair_label FROM feed_labels), CASE WHEN c.kind = 'rebase' THEN 'actor:rebase' ELSE 'actor:mend' END, 'span:' || c.span, 'pr:' || c.pr) AS nodes,
            json_patch(
                json_object('state', c.state, 'span', c.span, 'revision', NULLIF(c.head_sha, ''), 'pr_url', c.pr_url, 'detail', c.detail),
                CASE WHEN r.state = 'published' AND r.new_head_sha != '' THEN
                    json_object('outcome', 'rebased', 'head_sha', r.head_sha, 'base_ref', r.base_ref, 'base_sha', r.base_sha,
                                'repo_key', r.repo_key, 'new_head_sha', r.new_head_sha, 'action_required', json('false'))
                ELSE '{}' END
            )
        FROM mend_case AS c LEFT JOIN watch_rebase AS r ON r.activation_id = c.activation_id
        WHERE c.finished_at IS NOT NULL
        AND (:job_id IS NULL OR c.watch_id = :job_id)
        AND (:jobs IS NULL OR c.watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = CASE WHEN c.state = 'failed' THEN 'error' ELSE 'verdict' END)
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'rebase:' || watch_id || ':' || pr || ':' || head_sha || ':' || base_sha AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', updated_at), '') AS at_key, watch_id,
            'dispatch', 'classical_rebase', '$0 rebase · ' || state || ' · PR #' || pr, NULL, pr, 0,
            json_array('actor:rebase', 'pr:' || pr, 'span:' || span, 'effect:rebase') AS nodes,
            json_object('tier', 'classical', 'state', state, 'revision', head_sha, 'base', base_sha, 'detail', detail,
                        'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha,
                        'outcome', CASE WHEN state = 'published' THEN 'rebased' ELSE state END,
                        'repo_key', NULLIF(repo_key, ''), 'new_head_sha', NULLIF(new_head_sha, ''), 'action_required', json('false'))
        FROM watch_rebase INDEXED BY dispatch_feed_rebase_top WHERE activation_id IS NULL AND state NOT IN ('pending', 'running')
        AND (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'auto-rebase:' || id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', finished_at), '') AS at_key, watch_id, 'dispatch', 'classical_auto_rebase',
            '$0 host auto-rebase · ' || outcome || ' · PR #' || pr, NULL, pr, 0,
            json_array('actor:rebase', 'pr:' || pr, 'effect:rebase') AS nodes,
            json_object('tier', 'classical', 'state', outcome, 'revision', head_sha, 'base', base_sha,
                        'new_head_sha', new_head_sha, 'detail', detail,
                        'head_sha', head_sha, 'base_ref', base_ref, 'base_sha', base_sha,
                        'outcome', outcome, 'repo_key', repo, 'action_required', json('false'))
        FROM auto_rebase WHERE finished_at IS NOT NULL
        AND (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'review-oscillation:' || activation_id AS id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', recorded_at), '') AS at_key, watch_id,
            'verdict', 'review_finding_oscillation', 'Repeat review finding withheld · PR #' || pr_number,
            NULL, pr_number, 0, json_array((SELECT review_label FROM feed_labels), 'actor:review', 'pr:' || pr_number) AS nodes,
            json_remove(detail_json, '$.candidate.body_text', '$.prior.body_text')
        FROM review_finding_rejection
        WHERE (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'verdict')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, id DESC LIMIT :limit
    )
    UNION ALL
    SELECT * FROM (
        SELECT
            'triage:' || id AS feed_id, COALESCE(strftime('%Y-%m-%dT%H:%M:%fZ', started_at), '') AS at_key, watch_id, 'dispatch', 'classical_ci_triage',
            '$0 CI triage reran a failed check · ' || entity_key, NULL, NULL, 0,
            json_array('actor:mend', entity_key, 'effect:inspect_ci') AS nodes,
            json_object('tier', 'classical', 'entity', entity_key)
        FROM state_transition_event WHERE event = 'ci_triage_rerun'
        AND (:job_id IS NULL OR watch_id = :job_id)
        AND (:jobs IS NULL OR watch_id IN (SELECT value FROM jobs))
        AND (:kind IS NULL OR :kind = 'dispatch')
        AND at_key >= COALESCE(:since, '') AND (:since IS NULL OR at_key != '')
        AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(nodes) WHERE value = :node))
        ORDER BY at_key DESC, feed_id DESC LIMIT :limit
    )
)
SELECT id, NULLIF(at_key, '') AS at, job_id, kind, source, summary, session_id, pr, noop, detail, nodes
FROM feed ORDER BY at_key DESC, id DESC LIMIT :limit;

-- name: feed-causing-decisions
SELECT
    d.id, d.watch_id, d.chart, d.path, d.revision, d.exit_kind, d.effect, s.triggers
FROM decision_chart_trace AS d
LEFT JOIN watch_sweep_event AS s ON s.id = (
    SELECT ws.id FROM watch_sweep_event AS ws
    WHERE ws.watch_id = d.watch_id AND d.id BETWEEN ws.first_trace AND ws.last_trace
    ORDER BY ws.last_trace LIMIT 1
)
WHERE d.id IN (SELECT value FROM json_each(:ids));
