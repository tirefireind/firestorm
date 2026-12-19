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
INSERT INTO watch_sweep_event (watch_id, at, reason, error, noop, triggers, first_trace, last_trace)
VALUES (:watch_id, :at, :reason, :error, :noop, :triggers, :first_trace, :last_trace);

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

-- name: feed-dispatch-events
WITH feed AS (
    SELECT
        'sweep:' || id AS id, at, watch_id AS job_id, CASE WHEN error IS NULL THEN 'trigger' ELSE 'error' END AS kind,
        CASE WHEN reason = 'workflow_binding' THEN 'workflow_binding' ELSE 'watch_sweep' END AS source,
        CASE WHEN reason = 'workflow_binding' THEN 'Workflow binding' ELSE '$0 sweep · ' || reason END
            || COALESCE(' · ' || error, '') AS summary,
        NULL AS session_id, NULL AS pr, noop,
        CASE WHEN reason = 'workflow_binding' THEN '[]' ELSE json_array('trigger', 'trigger:' || watch_id) END AS nodes,
        json_object('reason', reason, 'error', error, 'triggers', json(triggers), 'last_trace', last_trace) AS detail
    FROM watch_sweep_event
    UNION ALL
    SELECT
        'last-sweep:' || w.id, w.last_sweep_at, w.id, 'error', 'watch_sweep',
        '$0 sweep · ' || w.last_error, NULL, NULL, 0, json_array('trigger', 'trigger:' || w.id),
        json_object('reason', w.last_sweep_reason, 'error', w.last_error)
    FROM watch AS w
    WHERE w.last_sweep_at IS NOT NULL AND w.last_error IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM watch_sweep_event AS s WHERE s.watch_id = w.id)
    UNION ALL
    SELECT
        'decision:' || d.id, d.observed_at, d.watch_id, 'decision', 'decision_chart_trace',
        '$0 ' || d.chart || ' · ' || d.entity_key || ' · ' || d.exit_kind || COALESCE(' / ' || NULLIF(d.effect, ''), ''),
        NULL, CASE WHEN d.entity_key LIKE 'pr:%' THEN CAST(substr(d.entity_key, 4) AS INTEGER) END,
        d.chart IN ('supervisor_follow', 'review_reactor') OR d.exit_kind = 'out_of_scope' OR d.effect = 'observe',
        json_insert(
            COALESCE((SELECT json_group_array('policy:' || d.chart || ':' || value) FROM json_each(d.path)), '[]'),
            '$[#]', d.chart, '$[#]', d.entity_key, '$[#]', 'effect:' || d.effect,
            '$[#]', CASE WHEN d.chart = 'review_turn' OR d.entity_key LIKE 'pr:%' THEN 'actor:review'
                         WHEN d.chart = 'mend_turn' OR d.entity_key LIKE 'span:%' THEN 'actor:mend' END
        ),
        json_object('chart', d.chart, 'entity', d.entity_key, 'revision', d.revision, 'phase', d.phase,
                    'path', json(d.path), 'exit', d.exit_kind, 'effect', d.effect, 'digest', d.digest,
                    'triggers', json(s.triggers), 'sweep', s.id)
    FROM decision_chart_trace AS d
    LEFT JOIN watch_sweep_event AS s ON s.id = (
        SELECT ws.id FROM watch_sweep_event AS ws
        WHERE ws.watch_id = d.watch_id AND d.id BETWEEN ws.first_trace AND ws.last_trace
        ORDER BY ws.last_trace LIMIT 1
    )
    UNION ALL
    SELECT
        'review-start:' || c.activation_id, c.started_at, c.watch_id, 'dispatch', 'review_dispatch',
        'Review dispatched · PR #' || c.pr, c.activation_id, c.pr, 0, json_array('critic', 'actor:review', 'pr:' || c.pr),
        json_object('tier', 'llm', 'revision', c.head_sha, 'base', c.base_ref, 'decision', (
            SELECT CASE WHEN d.exit_kind = 'active' AND d.effect = '' THEN d.id END FROM decision_chart_trace AS d
            WHERE d.watch_id = c.watch_id AND d.entity_key = 'pr:' || c.pr AND d.revision = c.head_sha
            AND d.phase = 'settled' AND d.observed_at <= c.started_at
            ORDER BY d.id DESC LIMIT 1
        ))
    FROM watch_case AS c
    UNION ALL
    SELECT
        'repair-start:' || c.activation_id, c.started_at, c.watch_id, 'dispatch', 'repair_dispatch',
        'Repair dispatched · span #' || c.span || ' · ' || c.label, c.activation_id, c.pr, 0,
        json_array('mender', CASE WHEN c.kind = 'rebase' THEN 'actor:rebase' ELSE 'actor:mend' END, 'span:' || c.span, 'pr:' || c.pr),
        json_object('tier', 'llm', 'assignment', c.kind, 'span', c.span, 'revision', NULLIF(c.head_sha, ''), 'decision', (
            SELECT CASE WHEN d.exit_kind = 'active' AND d.effect = '' THEN d.id END FROM decision_chart_trace AS d
            WHERE c.kind = 'follow_up' AND c.head_sha != '' AND d.watch_id = c.watch_id
            AND d.entity_key = 'span:' || c.span AND d.revision = c.head_sha
            AND d.phase = 'settled' AND d.observed_at <= c.started_at
            ORDER BY d.id DESC LIMIT 1
        ))
    FROM mend_case AS c
    UNION ALL
    SELECT id, at, job_id, CASE WHEN source = 'pr_head_changed' THEN 'lifecycle' ELSE kind END,
        source, summary, session_id, pr, noop, nodes, detail
    FROM pr_dispatch_feed
    UNION ALL
    SELECT
        'review-oscillation:' || activation_id, recorded_at, watch_id,
        'verdict', 'review_finding_oscillation', 'Repeat review finding withheld · PR #' || pr_number,
        NULL, pr_number, 0, json_array('critic', 'actor:review', 'pr:' || pr_number),
        json_remove(detail_json, '$.candidate.body_text', '$.prior.body_text')
    FROM review_finding_rejection
    UNION ALL
    SELECT
        'triage:' || id, started_at, watch_id, 'dispatch', 'classical_ci_triage',
        '$0 CI triage reran a failed check · ' || entity_key, NULL, NULL, 0,
        json_array('actor:mend', entity_key, 'effect:inspect_ci'), json_object('tier', 'classical', 'entity', entity_key)
    FROM state_transition_event WHERE event = 'ci_triage_rerun'
)
SELECT id, strftime('%Y-%m-%dT%H:%M:%fZ', at) AS at, job_id, kind, source, summary, session_id, pr, noop, detail, nodes
FROM feed
WHERE (:job_id IS NULL OR job_id = :job_id)
AND (:jobs IS NULL OR job_id IN (SELECT value FROM json_each(:jobs)))
AND (:kind IS NULL OR kind = :kind)
AND (:include_noop OR NOT noop)
AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(feed.nodes) WHERE value = :node))
AND (:since IS NULL OR strftime('%Y-%m-%dT%H:%M:%fZ', feed.at) >= :since)
ORDER BY at DESC, id DESC LIMIT :limit;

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
