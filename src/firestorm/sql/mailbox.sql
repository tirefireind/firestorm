-- name: migration_mailbox#
CREATE TABLE IF NOT EXISTS actor_message (
    id TEXT PRIMARY KEY,
    correlation_id TEXT NOT NULL,
    parent_msg_id TEXT REFERENCES actor_message (id),
    from_actor TEXT NOT NULL,
    to_actor TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('request', 'notice', 'reply', 'escalation')),
    payload_json TEXT NOT NULL,
    state TEXT NOT NULL CHECK (
        state IN ('backpressured', 'queued', 'delivered', 'acknowledged', 'settled', 'rejected', 'dead_lettered')
    ),
    queued_at REAL NOT NULL,
    backpressured_at REAL,
    delivered_at REAL,
    acked_at REAL,
    settled_at REAL,
    backpressure_wait_s REAL NOT NULL DEFAULT 0,
    ttl_seconds REAL NOT NULL CHECK (ttl_seconds > 0),
    dead_letter_reason TEXT,
    plan_root_id TEXT,
    plan_accounted_at REAL
);
CREATE INDEX IF NOT EXISTS actor_message_target ON actor_message (to_actor, state, queued_at);
CREATE INDEX IF NOT EXISTS actor_message_sender ON actor_message (from_actor, state);
CREATE INDEX IF NOT EXISTS actor_message_correlation ON actor_message (correlation_id);
CREATE INDEX IF NOT EXISTS actor_message_pending ON actor_message (state, queued_at);
CREATE INDEX IF NOT EXISTS actor_message_plan_pending ON actor_message (plan_accounted_at)
WHERE plan_root_id IS NOT NULL AND plan_accounted_at IS NULL;
CREATE TABLE IF NOT EXISTS actor_mailbox_policy (
    actor TEXT PRIMARY KEY, name TEXT NOT NULL, accepts TEXT, send_to TEXT,
    primary_role TEXT NOT NULL DEFAULT 'supervisor',
    max_queue_depth INTEGER NOT NULL, max_outbound_parked INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS actor_mailbox_delivery (
    message_id TEXT PRIMARY KEY REFERENCES actor_message (id),
    session_id TEXT NOT NULL, input_sequence INTEGER, settled_sequence INTEGER, settled_at REAL
);
CREATE TABLE IF NOT EXISTS actor_mailbox_cursor (
    session_id TEXT PRIMARY KEY, sequence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS actor_mailbox_activity (
    session_id TEXT NOT NULL, sequence INTEGER NOT NULL, actor TEXT NOT NULL,
    at REAL NOT NULL, phase TEXT NOT NULL,
    PRIMARY KEY (session_id, sequence)
);
CREATE TABLE IF NOT EXISTS actor_mailbox_refusal (
    message_id TEXT NOT NULL REFERENCES actor_message (id), session_id TEXT NOT NULL,
    refused_at REAL NOT NULL, reason TEXT NOT NULL, PRIMARY KEY (message_id, session_id)
);
CREATE INDEX IF NOT EXISTS actor_mailbox_refusal_session ON actor_mailbox_refusal (session_id);
CREATE TABLE IF NOT EXISTS actor_mailbox_ended (
    session_id TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS actor_mailbox_recovery (
    message_id TEXT PRIMARY KEY REFERENCES actor_message (id)
);
CREATE TABLE IF NOT EXISTS actor_mailbox_failure (
    message_id TEXT PRIMARY KEY REFERENCES actor_message (id), handled_at REAL NOT NULL
);

-- name: begin_mailbox!
BEGIN TRANSACTION;

-- name: begin_mailbox_immediate!
BEGIN IMMEDIATE;

-- name: message^
SELECT * FROM actor_message
WHERE id = :id;

-- name: messages
SELECT
    rowid AS fifo,
    *
FROM actor_message
ORDER BY queued_at, rowid;

-- name: pending_messages
SELECT
    rowid AS fifo,
    *
FROM actor_message
WHERE state IN ('backpressured', 'queued', 'delivered', 'acknowledged')
ORDER BY queued_at, rowid;

-- name: has_pending_mail^
SELECT EXISTS (
    SELECT 1 FROM actor_message
    WHERE to_actor = :actor AND state IN ('backpressured', 'queued', 'delivered', 'acknowledged')
);

-- name: has_pending_outbound_mail^
SELECT EXISTS (
    SELECT 1 FROM actor_message
    WHERE from_actor = :actor AND state IN ('backpressured', 'queued', 'delivered', 'acknowledged')
);

-- name: parked_messages
SELECT * FROM actor_message
WHERE to_actor = :actor AND state = 'backpressured'
ORDER BY queued_at, rowid;

-- name: expired_parked
SELECT * FROM actor_message
WHERE state = 'backpressured' AND queued_at + ttl_seconds <= :now;

-- name: policy^
SELECT * FROM actor_mailbox_policy
WHERE actor = :actor;

-- name: set_policy!
INSERT INTO actor_mailbox_policy (actor, name, accepts, send_to, primary_role, max_queue_depth, max_outbound_parked)
VALUES (:actor, :name, :accepts, :send_to, :primary_role, :max_queue_depth, :max_outbound_parked)
ON CONFLICT (
    actor) DO UPDATE SET name = excluded.name, accepts = excluded.accepts, send_to = excluded.send_to,
max_queue_depth = excluded.max_queue_depth, max_outbound_parked = excluded.max_outbound_parked,
primary_role = excluded.primary_role;

-- name: active_depth^
SELECT COUNT(*) FROM actor_message
WHERE to_actor = :actor AND state IN ('queued', 'delivered', 'acknowledged');

-- name: parked_depth^
SELECT COUNT(*) FROM actor_message
WHERE from_actor = :actor AND state = 'backpressured';

-- name: insert_message!
INSERT INTO actor_message (
    id, correlation_id, parent_msg_id, from_actor, to_actor, kind, payload_json,
    state, queued_at, backpressured_at, ttl_seconds, plan_root_id
)
VALUES (
    :id, :correlation_id, :parent_msg_id, :from_actor, :to_actor, :kind, :payload_json,
    :state, :queued_at, :backpressured_at, :ttl_seconds, :plan_root_id
);

-- name: plan_messages
SELECT id, queued_at, settled_at, plan_root_id
FROM actor_message
WHERE plan_root_id IS NOT NULL AND plan_accounted_at IS NULL
ORDER BY rowid;

-- name: plan_accounted!
UPDATE actor_message SET plan_accounted_at = :at WHERE id = :id AND settled_at IS NOT NULL;

-- name: transition!
UPDATE actor_message SET
    state = :state,
    delivered_at = CASE WHEN :state = 'delivered' THEN COALESCE(delivered_at, :now) ELSE delivered_at END,
    acked_at = CASE WHEN :state = 'acknowledged' THEN COALESCE(acked_at, :now) ELSE acked_at END,
    settled_at = CASE WHEN :state IN ('settled', 'rejected', 'dead_lettered') THEN :now ELSE settled_at END,
    backpressure_wait_s
    = CASE WHEN state = 'backpressured' THEN MAX(0, :now - backpressured_at) ELSE backpressure_wait_s END,
    dead_letter_reason = :reason
WHERE id = :id AND state = :previous;

-- name: bind_delivery!
INSERT OR IGNORE INTO actor_mailbox_delivery (message_id, session_id) VALUES (:id, :session_id);

-- name: delivery^
SELECT * FROM actor_mailbox_delivery
WHERE message_id = :id;

-- name: deliveries
SELECT * FROM actor_mailbox_delivery
WHERE session_id = :session_id;

-- name: input_observed!
UPDATE actor_mailbox_delivery SET input_sequence = COALESCE(input_sequence, :sequence)
WHERE message_id = :id;

-- name: settlement_observed!
UPDATE actor_mailbox_delivery SET settled_sequence = :sequence, settled_at = :now
WHERE message_id = :id;

-- name: cursor^
SELECT sequence FROM actor_mailbox_cursor
WHERE session_id = :session_id;

-- name: advance_cursor!
INSERT INTO actor_mailbox_cursor (session_id, sequence) VALUES (:session_id, :sequence)
ON CONFLICT (session_id) DO UPDATE SET sequence = excluded.sequence;

-- name: last_activity^
SELECT phase FROM actor_mailbox_activity
WHERE session_id = :session_id
ORDER BY sequence DESC LIMIT 1;

-- name: record_activity!
INSERT OR IGNORE INTO actor_mailbox_activity (session_id, sequence, actor, at, phase)
VALUES (:session_id, :sequence, :actor, :at, :phase);

-- name: activities
SELECT * FROM actor_mailbox_activity
ORDER BY at, sequence;

-- name: unhandled_failures
SELECT m.* FROM actor_message AS m LEFT JOIN actor_mailbox_failure AS f ON m.id = f.message_id
WHERE m.state IN ('dead_lettered', 'rejected') AND f.message_id IS NULL
ORDER BY m.queued_at, m.rowid;

-- name: record_refusal!
INSERT OR REPLACE INTO actor_mailbox_refusal (message_id, session_id, refused_at, reason)
VALUES (:id, :session_id, :now, :reason);

-- name: protocol_refusals
SELECT * FROM actor_mailbox_refusal
ORDER BY refused_at;

-- name: unsupported^
SELECT session_id FROM actor_mailbox_refusal
WHERE session_id = :session_id
ORDER BY refused_at DESC, message_id LIMIT 1;

-- name: forget_unadmitted!
DELETE FROM actor_mailbox_delivery
WHERE message_id = :id AND input_sequence IS NULL;

-- name: requeue_unadmitted!
UPDATE actor_message SET state = 'queued', delivered_at = NULL
WHERE id = :id AND state = 'delivered' AND acked_at IS NULL;

-- name: ended^
SELECT session_id FROM actor_mailbox_ended
WHERE session_id = :session_id;

-- name: mark_ended!
INSERT OR IGNORE INTO actor_mailbox_ended (session_id) VALUES (:session_id);

-- name: recovery^
SELECT message_id FROM actor_mailbox_recovery
WHERE message_id = :id;

-- name: mark_recovery!
INSERT OR IGNORE INTO actor_mailbox_recovery (message_id) VALUES (:id);

-- name: failure_handled!
INSERT OR IGNORE INTO actor_mailbox_failure (message_id, handled_at) VALUES (:id, :now);
