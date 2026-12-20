-- name: migration_0033_state_transitions_and_pull_holds#
CREATE INDEX resource_event_pull_hold ON resource_event (kind, resource, action);

CREATE TABLE state_transition_event (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    chart TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    from_state TEXT,
    event TEXT NOT NULL,
    to_state TEXT NOT NULL,
    tier TEXT NOT NULL DEFAULT 'classical',
    model_ref TEXT NOT NULL DEFAULT '',
    started_at TEXT NOT NULL,
    ended_at TEXT,
    duration_s REAL
);
CREATE INDEX state_transition_entity ON state_transition_event (watch_id, chart, entity_key, id);
CREATE INDEX state_transition_started ON state_transition_event (watch_id, started_at);

-- name: active-pull-hold?
SELECT 1 AS held
FROM resource_event AS e
WHERE
    e.kind = 'pull_hold' AND e.resource = :resource AND e.action = 'acquire'
    AND (:holder IS NULL OR e.activation_id <> :holder)
    AND NOT EXISTS (
        SELECT 1
        FROM resource_event AS r
        WHERE
            r.activation_id = e.activation_id AND r.kind = e.kind
            AND r.resource = e.resource AND r.action = 'release' AND r.seq > e.seq
    )
ORDER BY e.seq LIMIT 1;

-- name: open-state-transition?
SELECT
    id,
    to_state,
    started_at
FROM state_transition_event
WHERE watch_id = :watch_id AND chart = :chart AND entity_key = :entity_key AND ended_at IS NULL
ORDER BY id DESC LIMIT 1;

-- name: close-state-transition!
UPDATE state_transition_event
SET
    ended_at = :ended_at,
    duration_s = MAX(0.0, (JULIANDAY(:ended_at) - JULIANDAY(started_at)) * 86400.0)
WHERE id = :id AND ended_at IS NULL;

-- name: insert-state-transition<!
INSERT INTO state_transition_event (
    watch_id, chart, entity_key, from_state, event, to_state,
    tier, model_ref, started_at, ended_at, duration_s
)
VALUES (
    :watch_id, :chart, :entity_key, :from_state, :event, :to_state,
    :tier, :model_ref, :started_at, :ended_at, :duration_s
);

-- name: state-transitions
SELECT
    id,
    watch_id,
    chart,
    entity_key,
    from_state,
    event,
    to_state,
    tier,
    model_ref,
    started_at,
    ended_at,
    duration_s
FROM state_transition_event
WHERE watch_id = :watch_id AND (:since IS NULL OR started_at >= :since OR ended_at IS NULL)
ORDER BY id;

-- name: migration_0034_task_slices_and_exemptions#
CREATE TABLE supervisor_task_slice (
    watch_id TEXT NOT NULL,
    task INTEGER NOT NULL,
    item TEXT NOT NULL,
    row_label TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    PRIMARY KEY (watch_id, task, item, row_label)
);
CREATE INDEX supervisor_task_slice_by_watch_base ON supervisor_task_slice (watch_id, base_ref, item);

CREATE TABLE ledger_row_exemption (
    watch_id TEXT NOT NULL,
    ref TEXT NOT NULL,
    ledger_name TEXT NOT NULL,
    row_label TEXT NOT NULL,
    consultation_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (watch_id, ref, ledger_name, row_label)
);
CREATE INDEX ledger_row_exemption_by_watch ON ledger_row_exemption (watch_id, ref, ledger_name);

-- name: insert-task-slice!
INSERT OR IGNORE INTO dispatch_task_slice (watch_id, task, item, row_label, base_ref)
VALUES (:watch_id, :task, :item, :row_label, :base_ref);

-- name: assigned-task-slice
-- This is the original reservation, including after the task closes or is superseded.
SELECT item, row_label
FROM dispatch_task_slice
WHERE watch_id = :watch_id AND task = :task
ORDER BY item, row_label
LIMIT :row_limit;

-- name: open-task-slices
SELECT
    s.watch_id,
    s.task,
    s.item,
    s.row_label,
    s.base_ref,
    t.pr,
    t.title
FROM dispatch_task_slice AS s
INNER JOIN dispatch_task AS t
    ON s.watch_id = t.watch_id AND s.task = t.task
WHERE s.watch_id = :watch_id AND t.state = 'open'
ORDER BY s.task, s.item, s.row_label;

-- name: all-open-task-slices
SELECT
    s.watch_id,
    s.task,
    s.item,
    s.row_label,
    s.base_ref,
    t.pr,
    t.title
FROM dispatch_task_slice AS s
INNER JOIN dispatch_task AS t
    ON s.watch_id = t.watch_id AND s.task = t.task
WHERE t.state = 'open'
ORDER BY s.watch_id, s.task, s.item, s.row_label;

-- name: all-dispatch-branches
SELECT
    watch_id,
    branch,
    base,
    sha,
    created_at
FROM dispatch_branch
ORDER BY branch, watch_id;

-- name: insert-ledger-row-exemption!
INSERT INTO ledger_row_exemption (watch_id, ref, ledger_name, row_label, consultation_id, reason, created_at)
VALUES (:watch_id, :ref, :ledger_name, :row_label, :consultation_id, :reason, :created_at)
ON CONFLICT (watch_id, ref, ledger_name, row_label) DO UPDATE SET
    consultation_id = excluded.consultation_id,
    reason = excluded.reason,
    created_at = excluded.created_at;

-- name: ledger-row-exemptions
SELECT
    ref,
    ledger_name,
    row_label,
    consultation_id,
    reason,
    created_at
FROM ledger_row_exemption
WHERE watch_id = :watch_id
ORDER BY ref, ledger_name, row_label;

-- name: convert-spare-search-finding!
UPDATE spare_search
SET task = :task
WHERE activation_id = :activation_id AND watch_id = :watch_id AND outcome IN ('slice', 'finding') AND task IS NULL;

-- name: reset-spare-searches-for-ref!
UPDATE spare_search
SET outcome = 'stale'
WHERE watch_id = :watch_id AND ref = :ref AND outcome IN ('none', 'inspected_none');

-- name: oplog-watch-cases
SELECT
    watch_id,
    pr,
    head_sha,
    attempt,
    state,
    verdict,
    detail,
    started_at,
    finished_at
FROM watch_case
WHERE started_at >= :since
ORDER BY started_at, attempt;

-- name: oplog-mend-cases
SELECT
    activation_id,
    watch_id,
    span,
    kind,
    state,
    pr,
    needs,
    detail,
    started_at,
    finished_at,
    attempt
FROM mend_case
WHERE started_at >= :since
ORDER BY started_at, attempt;

-- name: oplog-watch-rebases
SELECT
    watch_id,
    span,
    pr,
    state,
    activation_id,
    updated_at
FROM watch_rebase
WHERE updated_at >= :since
ORDER BY updated_at;

-- name: oplog-dispatch-tasks
SELECT
    watch_id,
    task,
    pr,
    state,
    created_at,
    closed_at
FROM dispatch_task;

-- name: oplog-ledger-samples
SELECT
    watch_id,
    ref,
    name,
    sampled_at,
    count
FROM ledger_sample
WHERE ref <> 'trunk'
ORDER BY sampled_at;

-- name: oplog-resource-events
SELECT
    seq,
    watch_id,
    activation_id,
    kind,
    resource,
    action
FROM resource_event
ORDER BY seq;

-- name: oplog-running-activations
SELECT activation_id FROM dispatch_head
WHERE state = 'running'
UNION
SELECT activation_id FROM mend_case
WHERE state = 'running'
UNION
SELECT activation_id FROM watch_case
WHERE state = 'running';

-- name: migration_0036_decision_traces#
CREATE TABLE decision_chart_definition (
    chart TEXT NOT NULL,
    digest TEXT NOT NULL,
    definition_json TEXT NOT NULL,
    PRIMARY KEY (chart, digest)
);

CREATE TABLE decision_chart_trace (
    id INTEGER PRIMARY KEY,
    watch_id TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    revision TEXT NOT NULL,
    phase TEXT NOT NULL,
    chart TEXT NOT NULL,
    digest TEXT NOT NULL,
    path TEXT NOT NULL,
    exit_kind TEXT NOT NULL,
    effect TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    FOREIGN KEY (chart, digest) REFERENCES decision_chart_definition (chart, digest)
);

CREATE INDEX decision_trace_entity ON decision_chart_trace (watch_id, chart, entity_key, phase, id);
CREATE INDEX decision_trace_observed ON decision_chart_trace (observed_at);

-- name: insert-decision-definition!
INSERT OR IGNORE INTO decision_chart_definition (chart, digest, definition_json)
VALUES (:chart, :digest, :definition_json);

-- name: migration_0037_decision_observations#
ALTER TABLE decision_chart_trace ADD COLUMN observation_json TEXT;

-- WatchStore normalizes observed_at and these cutoffs to UTC ISO-8601. Lexical comparisons
-- preserve microsecond boundaries and use decision_trace_observed without a function scan.
-- name: prune-decision-observations!
UPDATE decision_chart_trace SET observation_json = NULL
WHERE observed_at < :before AND observation_json IS NOT NULL;

-- name: replay-decision-observations
SELECT id, watch_id, entity_key, revision, phase, chart, digest, observed_at, observation_json
FROM decision_chart_trace
WHERE observed_at >= :since
  AND observation_json IS NOT NULL
ORDER BY observed_at, id;

-- name: begin-replay-snapshot!
BEGIN;

-- name: replay-observation-coverage?
SELECT COUNT(*) AS total, COUNT(observation_json) AS replayable
FROM decision_chart_trace
WHERE observed_at >= :since;

-- name: latest-decision-trace?
SELECT
    revision,
    digest,
    path,
    exit_kind,
    effect,
    observed_at,
    observation_json
FROM decision_chart_trace
WHERE watch_id = :watch_id AND chart = :chart AND entity_key = :entity_key AND phase = :phase
ORDER BY id DESC
LIMIT 1;

-- name: insert-decision-trace!
INSERT INTO decision_chart_trace (
    watch_id, entity_key, revision, phase, chart, digest, path, exit_kind, effect, observed_at, observation_json
)
VALUES (
    :watch_id, :entity_key, :revision, :phase, :chart, :digest, :path, :exit_kind, :effect, :observed_at, :observation_json
);

-- name: oplog-decision-definitions
SELECT
    chart,
    digest,
    definition_json
FROM decision_chart_definition;

-- name: oplog-decision-traces
SELECT
    watch_id,
    entity_key,
    revision,
    phase,
    chart,
    digest,
    path,
    exit_kind,
    effect,
    observed_at
FROM decision_chart_trace
WHERE observed_at >= :since
ORDER BY id;

-- name: oplog-has-decision-traces?
SELECT COUNT(*) AS present
FROM sqlite_master
WHERE type = 'table' AND name = 'decision_chart_trace';

-- name: review-continuation-receipts
SELECT t.phase, t.chart, t.observed_at, t.observation_json, d.definition_json
FROM decision_chart_trace AS t
JOIN decision_chart_definition AS d ON d.chart = t.chart AND d.digest = t.digest
WHERE t.watch_id = :watch_id AND t.entity_key = :entity_key
  AND t.observation_json IS NOT NULL
  AND (t.chart = 'review_continuation'
       OR (t.chart = 'review_publication' AND t.phase IN ('plan', 'settle'))
       OR json_extract(t.observation_json, '$.decision_slot') = 'landing')
ORDER BY t.id;
