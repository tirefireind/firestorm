-- name: migration_0033_goal_session_routing#
-- Canonical schema for the compiler and additive reconciliation. The web opener uses
-- the single-statement counterparts below to replace the live views and seed atomically.
CREATE TABLE IF NOT EXISTS goal_session_routing_v1 (
    session_class TEXT PRIMARY KEY NOT NULL,
    receiver INTEGER NOT NULL CHECK (receiver IN (0, 1)),
    lane TEXT,
    storm_authority INTEGER NOT NULL CHECK (storm_authority IN (0, 1))
);

-- Keep the existing view names and result shapes for previous-release readers.
DROP VIEW IF EXISTS parked_conversation_reply;
CREATE VIEW parked_conversation_reply AS
SELECT
    r.idempotency_key,
    c.job_id,
    s.session_class
FROM reply AS r
JOIN consultation AS c ON c.id = r.consultation_id
JOIN conversation AS chat ON chat.job_id = c.job_id
JOIN agent_session AS s ON s.id = COALESCE(r.delivery_session_id, c.session_id) AND s.job_id = c.job_id
JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE r.status = 'queued' AND s.task_ref = 'goal:' || c.job_id AND route.receiver
    AND (s.status = 'hibernated' OR (s.status = 'archived' AND s.id != c.session_id))
    AND (
        c.state IN ('response_queued', 'delivering', 'ignored')
        OR (c.state IN ('resolved', 'applied') AND c.decision_revision > 0)
    );

DROP VIEW IF EXISTS consultation_goal_receiver;
CREATE VIEW consultation_goal_receiver AS
SELECT s.id, s.job_id, s.started_at, s.rowid AS session_order
FROM agent_session AS s
JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE s.status = 'running' AND s.task_ref = 'goal:' || s.job_id AND route.receiver;

-- Single-statement mirrors of migration_0033 for the transactional web opener.
-- name: create-goal-session-routing!
CREATE TABLE IF NOT EXISTS goal_session_routing_v1 (
    session_class TEXT PRIMARY KEY NOT NULL,
    receiver INTEGER NOT NULL CHECK (receiver IN (0, 1)),
    lane TEXT,
    storm_authority INTEGER NOT NULL CHECK (storm_authority IN (0, 1))
);

-- name: drop-parked-conversation-reply-view!
DROP VIEW IF EXISTS parked_conversation_reply;

-- name: create-parked-conversation-reply-view!
CREATE VIEW parked_conversation_reply AS
SELECT
    r.idempotency_key,
    c.job_id,
    s.session_class
FROM reply AS r
JOIN consultation AS c ON c.id = r.consultation_id
JOIN conversation AS chat ON chat.job_id = c.job_id
JOIN agent_session AS s ON s.id = COALESCE(r.delivery_session_id, c.session_id) AND s.job_id = c.job_id
JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE r.status = 'queued' AND s.task_ref = 'goal:' || c.job_id AND route.receiver
    AND (s.status = 'hibernated' OR (s.status = 'archived' AND s.id != c.session_id))
    AND (
        c.state IN ('response_queued', 'delivering', 'ignored')
        OR (c.state IN ('resolved', 'applied') AND c.decision_revision > 0)
    );

-- name: drop-consultation-goal-receiver-view!
DROP VIEW IF EXISTS consultation_goal_receiver;

-- name: create-consultation-goal-receiver-view!
CREATE VIEW consultation_goal_receiver AS
SELECT s.id, s.job_id, s.started_at, s.rowid AS session_order
FROM agent_session AS s
JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE s.status = 'running' AND s.task_ref = 'goal:' || s.job_id AND route.receiver;

-- name: goal-session-routing-installed?
SELECT name FROM sqlite_schema WHERE type = 'table' AND name = 'goal_session_routing_v1';

-- name: goal-session-routing-facts
SELECT session_class, receiver, lane, storm_authority FROM goal_session_routing_v1;

-- name: seed-goal-session-routing!
INSERT INTO goal_session_routing_v1 (session_class, receiver, lane, storm_authority)
VALUES (:session_class, :receiver, :lane, :storm_authority)
ON CONFLICT (session_class) DO NOTHING;
