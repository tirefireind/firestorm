-- name: migration-conversation-hibernation#
CREATE TABLE conversation_hibernation (
    session_id TEXT PRIMARY KEY NOT NULL REFERENCES agent_session (id),
    checkout TEXT,
    blocked_reason TEXT
);

-- name: conversation-hibernation?
SELECT
    checkout,
    blocked_reason
FROM conversation_hibernation
WHERE session_id = :session_id;

-- name: set-conversation-hibernation!
INSERT INTO conversation_hibernation (session_id, checkout, blocked_reason)
VALUES (:session_id, :checkout, :blocked_reason)
ON CONFLICT (session_id) DO UPDATE SET checkout = excluded.checkout, blocked_reason = excluded.blocked_reason;

-- name: forget-collected-checkouts!
DELETE FROM conversation_hibernation
WHERE session_id IN (
    SELECT id FROM agent_session
    WHERE job_id = :job_id
);
