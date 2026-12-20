-- Freeze the exact legacy predecessor (even a negative one); newer cases
-- carry a frozen witness of their own. Keep the global trace ID watermark.
-- name: trace-maintenance-history
WITH feed_anchors(id) AS MATERIALIZED (
    SELECT (SELECT d.id FROM decision_chart_trace AS d
            WHERE d.watch_id = c.watch_id AND d.entity_key = 'pr:' || c.pr AND d.revision = c.head_sha
              AND d.phase = 'settled' AND d.observed_at <= c.started_at ORDER BY d.id DESC LIMIT 1)
    FROM watch_case AS c WHERE c.activation_id NOT IN (SELECT activation_id FROM dispatch_decision_cause)
    UNION
    SELECT (SELECT d.id FROM decision_chart_trace AS d
            WHERE d.watch_id = c.watch_id AND d.entity_key = 'span:' || c.span AND d.revision = c.head_sha
              AND d.phase = 'settled' AND d.observed_at <= c.started_at ORDER BY d.id DESC LIMIT 1)
    FROM mend_case AS c WHERE c.kind = 'follow_up' AND c.head_sha != ''
      AND c.activation_id NOT IN (SELECT activation_id FROM dispatch_decision_cause)
    UNION
    SELECT trace_id FROM dispatch_decision_cause WHERE trace_id IS NOT NULL
)
SELECT d.*, COALESCE(d.last_seen_at, d.observed_at) AS last_seen,
       (d.id = (SELECT MAX(id) FROM decision_chart_trace)
        OR d.id IN (SELECT id FROM feed_anchors WHERE id IS NOT NULL)) AS pinned
FROM decision_chart_trace AS d INDEXED BY decision_trace_entity
ORDER BY d.watch_id, d.chart, d.entity_key, d.phase, d.id;

-- name: trace-maintenance-delete!
DELETE FROM decision_chart_trace WHERE id IN (SELECT value FROM json_each(:ids));

-- name: trace-maintenance-extend!
UPDATE decision_chart_trace SET last_seen_at = x.value
FROM json_each(:ends) AS x WHERE decision_chart_trace.id = CAST(x.key AS INTEGER);

-- name: trace-maintenance-inline-input?
SELECT chart, entity_key, observation_json FROM decision_chart_trace
WHERE id = :id AND payload_id IS NULL AND observation_json IS NOT NULL;

-- name: trace-maintenance-pack!
UPDATE decision_chart_trace SET payload_id = :payload_id, observation_json = :delta
WHERE id = :id AND payload_id IS NULL AND observation_json = :original;

-- name: trace-maintenance-exclusive!
PRAGMA locking_mode = EXCLUSIVE;

-- name: trace-maintenance-foreign-keys!
PRAGMA foreign_keys = ON;

-- name: trace-maintenance-synchronous!
PRAGMA synchronous = FULL;

-- name: trace-maintenance-begin-exclusive!
BEGIN EXCLUSIVE;

-- name: trace-maintenance-begin-write!
BEGIN IMMEDIATE;

-- name: trace-maintenance-checkpoint#
PRAGMA wal_checkpoint(TRUNCATE);

-- name: trace-maintenance-vacuum!
VACUUM;
