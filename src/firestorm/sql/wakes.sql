-- name: migration_0002_agent_wakes#
CREATE TABLE agent_wake (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES job (id),
    conversation_id TEXT,
    session_id TEXT NOT NULL REFERENCES agent_session (id),
    wake_key TEXT NOT NULL,
    wake_at TEXT NOT NULL,
    reason TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'fired', 'cancelled')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    fired_at TEXT
);
CREATE UNIQUE INDEX one_pending_agent_wake ON agent_wake (job_id, wake_key) WHERE state = 'pending';
CREATE INDEX due_agent_wakes ON agent_wake (job_id, wake_at) WHERE state = 'pending';
CREATE INDEX queued_wake_messages ON session_message (session_id, idempotency_key)
WHERE status = 'queued' AND idempotency_key GLOB 'agent-wake:*';
CREATE INDEX agent_signal_events ON event (created_at) WHERE kind IN ('agent_notification', 'agent_wake_fired');

CREATE TABLE agent_wake_cancellation (
    id TEXT PRIMARY KEY,
    wake_key TEXT NOT NULL,
    cancelled INTEGER NOT NULL CHECK (cancelled IN (0, 1))
);

CREATE TABLE agent_notification (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES job (id),
    conversation_id TEXT,
    session_id TEXT NOT NULL REFERENCES agent_session (id),
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('info', 'warning', 'error')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    read_at TEXT
);
CREATE INDEX unread_agent_notifications ON agent_notification (created_at) WHERE read_at IS NULL;

-- name: migration_0026_pr_status_wakes#
ALTER TABLE agent_wake ADD COLUMN pr_status TEXT;

-- name: migration_0027_agent_notification_action_dedupe#
ALTER TABLE agent_notification ADD COLUMN action_needed TEXT NOT NULL DEFAULT '';
ALTER TABLE agent_notification ADD COLUMN dedupe_key TEXT;
CREATE UNIQUE INDEX unread_agent_notification_dedupe
ON agent_notification (dedupe_key) WHERE dedupe_key IS NOT NULL AND read_at IS NULL;

-- name: migration_0031_parent_notices#
-- A running parent may not have a head session yet. Stage by job until there is a
-- head to use the ordinary agent-wake outbox; that outbox keeps the stable receipt.
CREATE TABLE parent_notice (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES job (id),
    message TEXT NOT NULL
);
CREATE INDEX parent_notice_job ON parent_notice (job_id);

-- name: insert-parent-notice!
INSERT OR IGNORE INTO parent_notice (id, job_id, message)
SELECT :id, id, :message FROM job WHERE id = :parent_job_id AND state = 'running'
    AND NOT EXISTS (SELECT 1 FROM agent_wake WHERE id = :id);

-- name: pending-parent-notice?
SELECT 1 AS found FROM parent_notice WHERE job_id = :job_id LIMIT 1;

-- name: materialize-parent-notices!
INSERT OR IGNORE INTO agent_wake (id, job_id, conversation_id, session_id, wake_key, wake_at, reason, state)
SELECT n.id, n.job_id, c.id, s.id, n.id, :wake_at, n.message, 'pending'
FROM parent_notice AS n
JOIN agent_session AS s ON s.id = (
    SELECT a.id FROM agent_session AS a
    WHERE a.job_id = n.job_id AND a.task_ref = 'goal:' || n.job_id
    ORDER BY (a.status = 'running') DESC, a.rowid DESC LIMIT 1
)
LEFT JOIN conversation AS c ON c.job_id = n.job_id
WHERE n.job_id = :job_id;

-- name: clear-materialized-parent-notices!
DELETE FROM parent_notice WHERE job_id = :job_id AND id IN (SELECT id FROM agent_wake);

-- name: discard-parent-notices!
DELETE FROM parent_notice WHERE job_id = :job_id;

-- name: cancel-parent-wakes!
UPDATE agent_wake SET state = 'cancelled'
WHERE job_id = :job_id AND state = 'pending' AND id GLOB 'parent-notice:*';

-- name: reject-parent-wake-messages!
UPDATE session_message SET status = CASE WHEN status = 'queued' THEN 'rejected' ELSE 'cancelling' END
WHERE status IN ('queued', 'sending', 'uncertain') AND idempotency_key GLOB 'agent-wake:parent-notice:*'
    AND session_id IN (SELECT id FROM agent_session WHERE job_id = :job_id);

-- name: insert-pr-status-wake!
INSERT INTO agent_wake (id, job_id, conversation_id, session_id, wake_key, wake_at, reason, state, pr_status)
SELECT :id, c.job_id, c.id, s.id, :id, :wake_at, :reason, 'pending', :pr_status
FROM conversation AS c
JOIN job AS j ON j.id = c.job_id
JOIN agent_session AS s ON s.job_id = c.job_id AND s.task_ref = 'goal:' || c.job_id
WHERE c.job_id = :job_id AND j.state IN ('running', 'paused', 'needs_owner')
ORDER BY s.rowid DESC LIMIT 1
ON CONFLICT (id) DO NOTHING;

-- name: superseded-pr-wakes
SELECT id FROM agent_wake
WHERE job_id = :job_id AND state IN ('pending', 'fired') AND pr_status IS NOT NULL
    AND (:auto_close OR (
        json_extract(pr_status, '$.event_kind') IN ('ci_failure', 'merge_conflict')
        AND json_extract(pr_status, '$.forge') || '/' || json_extract(pr_status, '$.repo') = :repo
        AND json_extract(pr_status, '$.pr') = :pr
        AND (:state != 'open' OR json_extract(pr_status, '$.head_sha') != :head_sha)
    ))
    AND (state = 'pending' OR EXISTS (
        SELECT 1 FROM session_message WHERE idempotency_key = 'agent-wake:' || agent_wake.id
            AND status IN ('queued', 'sending', 'uncertain')
    ));

-- name: stale-finishing-pr-wakes
-- A terminal echo is not work. Keep actionable notices for an exact, still-open owned head.
-- A claim may be retried even if the previous RPC outcome is unknown.
SELECT w.id FROM agent_wake AS w
WHERE w.job_id = :job_id AND w.pr_status IS NOT NULL
    AND (w.state = 'pending' OR (w.state = 'fired' AND EXISTS (
        SELECT 1 FROM session_message
        WHERE idempotency_key = 'agent-wake:' || w.id AND status IN ('queued', 'sending', 'uncertain')
    )))
    AND (json_extract(w.pr_status, '$.event_kind') IN ('merged', 'closed') OR NOT EXISTS (
        SELECT 1 FROM pr_ownership AS p WHERE p.owner_job_id = w.job_id AND p.state = 'open'
            AND p.repo = json_extract(w.pr_status, '$.forge') || '/' || json_extract(w.pr_status, '$.repo')
            AND p.pr_number = json_extract(w.pr_status, '$.pr')
            AND p.head_sha = json_extract(w.pr_status, '$.head_sha')
    ));

-- name: retire-pr-wake-delivery!
-- A retired notice is no longer input but a previously sent RPC can still settle.
UPDATE session_message SET status = CASE WHEN status = 'queued' THEN 'rejected' ELSE 'cancelling' END
WHERE idempotency_key = :idempotency_key AND status IN ('queued', 'sending', 'uncertain');

-- name: agent-wake?
SELECT * FROM agent_wake WHERE id = :id;

-- name: insert-agent-wake!
INSERT INTO agent_wake (id, job_id, conversation_id, session_id, wake_key, wake_at, reason, state)
VALUES (:id, :job_id, :conversation_id, :session_id, :wake_key, :wake_at, :reason, 'pending');

-- name: replace-pending-agent-wake!
UPDATE agent_wake SET state = 'cancelled'
WHERE job_id = :job_id AND wake_key = :wake_key AND state = 'pending' AND pr_status IS NULL AND id NOT GLOB 'parent-notice:*';

-- name: cancel-agent-wake!
-- Prefer an exact ID (including a retired ID) over an identically named key.
UPDATE agent_wake SET state = 'cancelled'
WHERE job_id = :job_id AND state = 'pending' AND pr_status IS NULL AND id NOT GLOB 'parent-notice:*' AND id = COALESCE(
    (SELECT id FROM agent_wake WHERE job_id = :job_id AND id = :key),
    (SELECT id FROM agent_wake WHERE job_id = :job_id AND wake_key = :key AND state = 'pending')
);

-- name: agent-wake-cancellation?
SELECT wake_key, cancelled FROM agent_wake_cancellation WHERE id = :id;

-- name: record-agent-wake-cancellation!
INSERT INTO agent_wake_cancellation (id, wake_key, cancelled) VALUES (:id, :wake_key, :cancelled);

-- name: cancel-job-agent-wakes!
UPDATE agent_wake SET state = 'cancelled' WHERE job_id = :job_id AND state = 'pending';

-- name: has-pending-agent-wakes?
SELECT 1 AS found FROM agent_wake WHERE job_id = :job_id AND state = 'pending' LIMIT 1;

-- name: pending-agent-wakes
SELECT id, wake_key AS key, wake_at, reason FROM agent_wake
WHERE job_id = :job_id AND state = 'pending' AND pr_status IS NULL
ORDER BY wake_at, id;

-- name: due-agent-wakes
-- A queued (never claimed) message can follow its agent across runner retirement.
WITH due AS (
    SELECT w.* FROM agent_wake AS w
    WHERE w.job_id = :job_id AND w.state = 'pending' AND w.wake_at <= :now
    UNION ALL
    SELECT w.* FROM session_message AS m
    JOIN agent_wake AS w ON w.id = substr(m.idempotency_key, length('agent-wake:') + 1)
    JOIN agent_session AS s ON s.id = m.session_id
    WHERE s.job_id = :job_id AND s.status = 'archived' AND m.status = 'queued'
        AND m.idempotency_key GLOB 'agent-wake:*' AND w.state = 'fired'
)
SELECT w.id, w.wake_key, w.wake_at, w.reason, w.conversation_id, w.state, w.pr_status,
       origin.status AS origin_status, origin.task_ref = 'goal:' || w.job_id AS is_head,
       CASE WHEN origin.status = 'running' THEN origin.id ELSE (
           SELECT s.id FROM agent_session AS s
           LEFT JOIN agent_identity AS a ON a.session_id = s.id
           WHERE s.job_id = w.job_id AND s.status = 'running'
               AND (a.agent_id = owner.agent_id
                    OR (origin.task_ref = 'goal:' || w.job_id AND s.task_ref = origin.task_ref))
           ORDER BY s.started_at DESC, s.rowid DESC LIMIT 1
       ) END AS receiver
FROM due AS w
JOIN agent_session AS origin ON origin.id = w.session_id
LEFT JOIN agent_identity AS owner ON owner.session_id = origin.id
ORDER BY w.wake_at, w.id;

-- name: mark-agent-wake-fired!
UPDATE agent_wake SET state = 'fired', fired_at = :now
WHERE id = :id AND state = 'pending';

-- name: cancel-retired-agent-wake!
UPDATE agent_wake SET state = 'cancelled' WHERE id = :id AND state = 'pending';

-- name: move-queued-agent-wake-message!
UPDATE session_message SET session_id = :session_id
WHERE idempotency_key = :idempotency_key AND status = 'queued';

-- name: claim-agent-wake-message!
UPDATE session_message SET status = 'sending'
WHERE idempotency_key = :idempotency_key AND session_id = :session_id
    AND status IN ('queued', 'sending', 'uncertain')
    AND EXISTS (SELECT 1 FROM agent_session WHERE id = :session_id AND status = 'running');

-- name: retired-agent-wake-claims
SELECT m.idempotency_key, m.status, w.id AS wake_id, w.job_id, w.conversation_id, w.reason, w.pr_status
FROM session_message AS m
JOIN agent_session AS s ON s.id = m.session_id
JOIN agent_wake AS w ON w.id = substr(m.idempotency_key, length('agent-wake:') + 1)
WHERE m.session_id = :session_id
    AND (s.status = 'archived' OR (s.status = 'hibernating' AND m.status = 'cancelling'))
    AND m.status IN ('sending', 'uncertain', 'cancelling') AND m.idempotency_key GLOB 'agent-wake:*'
    AND w.state = 'fired';

-- name: reconcile-retired-agent-wake-claim!
UPDATE session_message SET status = CASE
    WHEN status = 'cancelling' AND :outcome = 'queued' THEN 'rejected'
    ELSE :outcome
END
WHERE idempotency_key = :idempotency_key AND session_id = :session_id
    AND status IN ('sending', 'uncertain', 'cancelling')
    AND EXISTS (
        SELECT 1 FROM agent_session AS s WHERE s.id = :session_id
            AND (s.status = 'archived' OR (s.status = 'hibernating' AND session_message.status = 'cancelling'))
    );

-- name: reject-job-agent-wake-messages!
-- Outstanding claims still need journal reconciliation, but may not be rerouted after explicit close.
UPDATE session_message SET status = CASE WHEN status = 'queued' THEN 'rejected' ELSE 'cancelling' END
WHERE status IN ('queued', 'sending', 'uncertain') AND idempotency_key GLOB 'agent-wake:*'
    AND session_id IN (SELECT id FROM agent_session WHERE job_id = :job_id);

-- name: unread-agent-notification-by-dedupe^
SELECT id FROM agent_notification
WHERE dedupe_key = :dedupe_key AND read_at IS NULL
LIMIT 1;

-- name: insert-agent-notification!
INSERT INTO agent_notification (id, job_id, conversation_id, session_id, title, body, severity, action_needed, dedupe_key)
VALUES (:id, :job_id, :conversation_id, :session_id, :title, :body, :severity, :action_needed, :dedupe_key)
ON CONFLICT (id) DO NOTHING;

-- name: unread-agent-notifications
SELECT id, job_id, session_id, title, body AS question, action_needed, dedupe_key, severity, created_at
FROM agent_notification WHERE read_at IS NULL ORDER BY created_at DESC, id;

-- name: read-agent-notification!
UPDATE agent_notification SET read_at = CURRENT_TIMESTAMP WHERE id = :id AND read_at IS NULL;

-- name: retire-job-agent-notifications!
UPDATE agent_notification SET read_at = CURRENT_TIMESTAMP
WHERE job_id = :job_id AND read_at IS NULL;

-- name: active-agent-child-jobs
-- Use the sidebar's parent link. Older chats may only identify their starter.
SELECT j.id, j.title, j.state, c.id AS conversation_id,
       (SELECT s.id FROM agent_session AS s WHERE s.job_id = j.id AND s.status = 'running'
        ORDER BY s.task_ref = 'goal:' || s.job_id DESC, s.started_at DESC, s.rowid DESC LIMIT 1) AS session_id
FROM job AS j
LEFT JOIN conversation AS c ON c.job_id = j.id
WHERE COALESCE(j.parent_job_id, json_extract(c.launch, '$.started_by')) = :job_id
    AND j.state NOT IN ('archived', 'done', 'stopped')
ORDER BY j.title, j.id;

-- name: active-agent-child-sessions
SELECT id, tasking AS title, status
FROM agent_session WHERE job_id = :job_id AND status = 'running' AND task_ref != 'goal:' || :job_id
ORDER BY started_at, id;

-- name: pending-agent-consultations
SELECT id, session_id, title, revision FROM consultation
WHERE job_id = :job_id AND state = 'awaiting_owner'
ORDER BY id;

-- name: agent-repair-subscriptions
SELECT o.repo, o.pr_number,
       COALESCE((SELECT r.state FROM pr_repair AS r WHERE r.owner_job_id = o.owner_job_id
                 AND r.repo = o.repo AND r.pr_number = o.pr_number AND r.state IN ('queued', 'active')
                 ORDER BY r.state LIMIT 1), 'watching') AS phase
FROM pr_ownership AS o
LEFT JOIN pr_repair_circuit AS circuit ON circuit.repo = o.repo AND circuit.pr_number = o.pr_number
WHERE o.owner_job_id = :job_id AND o.state = 'open' AND circuit.consultation_id IS NULL
ORDER BY o.repo, o.pr_number;
