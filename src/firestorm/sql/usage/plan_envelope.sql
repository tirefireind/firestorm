-- name: migration_0005_plan_envelope#
CREATE TABLE plan_envelope (
    root_id TEXT PRIMARY KEY,
    started_at REAL NOT NULL
);
CREATE TABLE plan_dispatch (
    dispatch_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL REFERENCES plan_envelope (root_id),
    kind TEXT NOT NULL,
    activation_id TEXT,
    started_at REAL NOT NULL,
    ended_at REAL
);
CREATE INDEX plan_dispatch_root ON plan_dispatch (root_id, kind);
CREATE INDEX plan_dispatch_activation ON plan_dispatch (activation_id);
CREATE TABLE plan_model_call (
    event_seq INTEGER PRIMARY KEY REFERENCES model_call (event_seq),
    root_id TEXT NOT NULL REFERENCES plan_envelope (root_id)
);
CREATE INDEX plan_model_call_root ON plan_model_call (root_id);
CREATE TABLE plan_cause (
    cause_id TEXT PRIMARY KEY,
    root_id TEXT NOT NULL REFERENCES plan_envelope (root_id)
);
CREATE TABLE plan_turn (
    activation_id TEXT PRIMARY KEY,
    dispatch_id TEXT NOT NULL REFERENCES plan_dispatch (dispatch_id)
);

-- name: plan-cause?
SELECT root_id FROM plan_cause WHERE cause_id = :cause_id;

-- name: bind-plan-cause!
INSERT INTO plan_cause (cause_id, root_id) VALUES (:cause_id, :root_id)
ON CONFLICT (cause_id) DO NOTHING;

-- name: plan-turn?
SELECT d.dispatch_id, d.root_id, d.ended_at
FROM plan_turn AS t INNER JOIN plan_dispatch AS d ON t.dispatch_id = d.dispatch_id
WHERE t.activation_id = :activation_id;

-- name: set-plan-turn!
INSERT INTO plan_turn (activation_id, dispatch_id) VALUES (:activation_id, :dispatch_id)
ON CONFLICT (activation_id) DO UPDATE SET dispatch_id = excluded.dispatch_id;

-- name: finish-plan-activation!
UPDATE plan_dispatch
SET ended_at = MAX(started_at, MIN(COALESCE(ended_at, :ended_at), :ended_at))
WHERE activation_id = :activation_id AND (ended_at IS NULL OR ended_at > :ended_at);

-- name: create-plan-envelope!
INSERT INTO plan_envelope (root_id, started_at) VALUES (:root_id, :started_at)
ON CONFLICT (root_id) DO NOTHING;

-- name: plan-dispatch?
SELECT * FROM plan_dispatch WHERE dispatch_id = :dispatch_id;

-- name: bind-plan-dispatch!
INSERT INTO plan_dispatch (dispatch_id, root_id, kind, activation_id, started_at)
VALUES (:dispatch_id, :root_id, :kind, :activation_id, :started_at);

-- name: finish-plan-dispatch!
UPDATE plan_dispatch
SET ended_at = MAX(started_at, MIN(COALESCE(ended_at, :ended_at), :ended_at))
WHERE dispatch_id = :dispatch_id AND (ended_at IS NULL OR ended_at > :ended_at);

-- name: bind-plan-model-call!
INSERT INTO plan_model_call (event_seq, root_id)
SELECT event_seq, :root_id FROM model_call WHERE event_seq = :event_seq
ON CONFLICT (event_seq) DO NOTHING;

-- name: plan-envelope-usage?
WITH work AS (
    SELECT
        activation_id,
        kind,
        started_at,
        ended_at,
        kind = 'activation' AND dispatch_id != :root_id AS descendant
    FROM plan_dispatch
    WHERE root_id = :root_id
), edges AS (
    SELECT started_at AS at, 1 AS change
    FROM work
    WHERE descendant AND (ended_at IS NULL OR started_at < ended_at)
    UNION ALL
    SELECT ended_at AS at, -1 AS change
    FROM work
    WHERE descendant AND started_at < ended_at
), counts AS (
    SELECT SUM(SUM(change)) OVER (ORDER BY at) AS concurrent
    FROM edges
    GROUP BY at
)
SELECT
    root.root_id,
    root.started_at,
    CASE WHEN EXISTS (SELECT 1 FROM work WHERE ended_at IS NULL) THEN NULL
         ELSE (SELECT MAX(ended_at) FROM work) END AS ended_at,
    (SELECT COUNT(*) FROM work WHERE descendant) AS descendant_activations,
    (SELECT COUNT(*) FROM work WHERE descendant AND ended_at IS NULL) AS concurrent_descendants,
    COALESCE((SELECT MAX(concurrent) FROM counts), 0) AS peak_concurrent_descendants,
    (SELECT COUNT(*) FROM work WHERE kind = 'message') AS message_fanout,
    (
        SELECT COUNT(*) FROM work AS w INNER JOIN agent_session AS s ON w.activation_id = s.id
        WHERE w.kind = 'activation' AND s.session_class = 'critic'
    ) AS review_activations,
    (SELECT COUNT(*) FROM work WHERE kind = 'review-repair') AS review_repair_turns,
    (SELECT COUNT(*) FROM plan_model_call AS p WHERE p.root_id = root.root_id) AS model_calls,
    COALESCE((
        SELECT SUM(m.cost_usd)
        FROM plan_model_call AS p INNER JOIN model_call AS m ON p.event_seq = m.event_seq
        WHERE p.root_id = root.root_id AND m.cost_usd > 0
    ), 0.0) AS cost_usd
FROM plan_envelope AS root
WHERE root.root_id = :root_id;
