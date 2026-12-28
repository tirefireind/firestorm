-- The owner's questions from agents, the replies and continuations sent back, and the owner's
-- incidents and notifications: what the console asks the owner and how it reaches them.

-- name: migration_0030_consultation_goal_receivers#
CREATE VIEW consultation_goal_receiver AS
SELECT id, job_id, started_at, rowid AS session_order FROM agent_session
WHERE status = 'running' AND task_ref = 'goal:' || job_id AND session_class IN ('supervisor', 'implementer');

-- name: active-job-consultation?
SELECT * FROM consultation
WHERE job_id = :job_id AND state IN ('awaiting_owner', 'response_queued', 'delivering', 'discussing')
ORDER BY rowid DESC LIMIT 1;

-- name: active-session-consultation?
SELECT * FROM consultation
WHERE
    (session_id = :session_id OR session_id IN (
        SELECT source_id FROM session_reload_chain WHERE target_id = :session_id
    )) AND state IN (
        'awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner',
        'response_queued', 'delivering', 'discussing'
    )
    AND (NOT :agent_only OR (
        json_extract(evidence_refs, '$[2]') IS NOT 'firestorm/acceptance'
        AND id NOT IN (SELECT consultation_id FROM pr_repair_circuit WHERE consultation_id IS NOT NULL)
    ))
ORDER BY rowid DESC LIMIT 1;

-- name: consultation?
SELECT * FROM consultation
WHERE id = :id;

-- name: active-session-consultations
SELECT * FROM consultation
WHERE
    (session_id = :session_id OR session_id IN (
        SELECT source_id FROM session_reload_chain WHERE target_id = :session_id
    )) AND state IN (
        'awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner',
        'response_queued', 'delivering', 'discussing'
    )
ORDER BY rowid DESC;

-- name: artifact?
SELECT * FROM artifact
WHERE id = :id;

-- name: unread-question-notification?
SELECT 1 AS found FROM notification
WHERE
    consultation_id = :consultation_id AND revision = :revision AND recipient = 'owner'
    AND channel = 'in_app' AND read_at IS NULL
LIMIT 1;  -- noqa: AM09

-- name: retire-question-notification!
UPDATE notification SET read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE consultation_id = :consultation_id AND revision = :revision AND recipient = 'owner' AND channel = 'in_app';

-- name: open-session-consultation?
-- A question of the session's still open, or a reply to one not yet delivered.
SELECT 1 AS found FROM consultation AS c
WHERE
    (c.session_id = :session_id OR c.session_id IN (
        SELECT source_id FROM session_reload_chain WHERE target_id = :session_id
    ))
    AND (c.state IN (
        'awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner', 'response_queued',
        'delivering', 'discussing'
    )
    OR EXISTS (
        SELECT 1
        FROM reply AS r
        WHERE
            r.consultation_id = c.id AND c.state NOT IN ('superseded', 'expired')
            AND r.status IN ('queued', 'sending', 'uncertain', 'rejected')
    ))
LIMIT 1;  -- noqa: AM09

-- name: session-awaiting-owner-input?
SELECT 1 AS found FROM consultation AS c
WHERE
    (c.session_id = :session_id OR c.session_id IN (
        SELECT source_id FROM session_reload_chain WHERE target_id = :session_id
    ))
    AND NOT EXISTS (SELECT 1 FROM pr_repair_circuit WHERE consultation_id = c.id)
    AND (
        c.state IN ('awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner', 'response_queued', 'delivering')
        OR EXISTS (
            SELECT 1
            FROM reply AS r
            WHERE
                r.consultation_id = c.id AND c.state NOT IN ('superseded', 'expired')
                AND r.status IN ('queued', 'sending', 'uncertain', 'rejected')
        )
    )
LIMIT 1;  -- noqa: AM09

-- name: last-settled-sequence?
SELECT
    CAST(json_extract(body, '$.runner_sequence') AS INTEGER) AS sequence,
    json_extract(body, '$.model_error_sequence') AS model_error_sequence
FROM event
WHERE session_id = :session_id AND kind = 'agent_settled'
ORDER BY seq DESC LIMIT 1;

-- name: input-after-sequence?
SELECT 1 AS found FROM event
WHERE
    session_id = :session_id AND kind IN ('activation_prompt', 'owner_message', 'firestorm_notice')
    AND CAST(json_extract(body, '$.runner_sequence') AS INTEGER) > :sequence
LIMIT 1;  -- noqa: AM09

-- name: queue-continuation!
INSERT OR IGNORE INTO continuation_command (command_id, session_id, settled_sequence, message)
VALUES (:command_id, :session_id, :settled_sequence, :message);

-- name: continuation-commands
SELECT command_id FROM continuation_command
WHERE session_id = :session_id
ORDER BY settled_sequence;

-- name: pending-continuations
SELECT * FROM continuation_command
WHERE session_id = :session_id AND status IN ('queued', 'sending', 'uncertain')
ORDER BY settled_sequence;

-- name: settled-owner-messages
-- Owner messages a session was given at least a minute ago, newest first.
SELECT
    json_extract(body, '$.command_id') AS command_id,
    seq,
    created_at
FROM event
WHERE
    session_id = :session_id AND kind = 'owner_message'
    AND datetime(created_at) <= datetime('now', '-1 minute')
ORDER BY seq DESC;

-- name: command-accepted?
SELECT 1 AS found FROM event
WHERE
    session_id = :session_id AND kind = 'command_result'
    AND json_extract(body, '$.command_id') = :command_id AND json_extract(body, '$.status') = 'accepted'
LIMIT 1;  -- noqa: AM09

-- name: turn-after?
SELECT 1 AS found FROM event
WHERE session_id = :session_id AND seq > :seq AND kind IN ('agent_start', 'agent_settled') LIMIT 1;  -- noqa: AM09

-- name: consultation-messages
SELECT * FROM consultation_message
WHERE consultation_id = :consultation_id
ORDER BY rowid;

-- name: consultation-applications
SELECT
    assignment_id,
    state,
    acknowledged_at
FROM consultation_application
WHERE consultation_id = :consultation_id AND decision_revision = :decision_revision
ORDER BY assignment_id;

-- name: pending-owner-questions
-- Questions awaiting the owner, newest first: who asks (the storm or conversation, and the asking
-- agent's session class), what they need decided, and when the owner was first told.
SELECT
    c.id AS consultation_id, c.job_id, c.session_id, c.title, COALESCE(chat.project, j.project) AS project,
    j.title AS job_title,
    s.session_class,
    c.decision_needed,
    (SELECT MIN(n.created_at) FROM notification AS n WHERE n.consultation_id = c.id) AS asked_at
FROM consultation AS c
INNER JOIN job AS j ON c.job_id = j.id
LEFT JOIN conversation AS chat ON c.job_id = chat.job_id
LEFT JOIN agent_session AS s ON c.session_id = s.id
WHERE c.state = 'awaiting_owner'
ORDER BY c.rowid DESC;

-- name: unread-owner-questions
SELECT
    n.*,
    c.job_id,
    c.session_id,
    c.title,
    c.question,
    c.state
FROM notification AS n
INNER JOIN consultation AS c ON n.consultation_id = c.id
WHERE
    n.recipient = 'owner' AND n.channel = 'in_app' AND n.read_at IS NULL
    AND c.state = 'awaiting_owner' AND n.revision = c.revision
ORDER BY n.rowid DESC;

-- name: unread-owner-incidents
SELECT * FROM owner_incident
WHERE read_at IS NULL
ORDER BY rowid DESC;

-- name: other-unread-incident?
SELECT 1 AS found FROM owner_incident
WHERE session_id = :session_id AND read_at IS NULL AND kind != 'activation_unknown' LIMIT 1;  -- noqa: AM09

-- name: read-incident!
UPDATE owner_incident SET read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE id = :id;

-- name: retire-job-owner-incidents!
UPDATE owner_incident SET read_at = CURRENT_TIMESTAMP
WHERE job_id = :job_id AND read_at IS NULL;

-- name: initial-prompt-incident?
SELECT 1 AS found FROM owner_incident
WHERE session_id = :session_id AND kind = 'initial_prompt_not_started' LIMIT 1;  -- noqa: AM09

-- name: record-owner-incident!
INSERT OR IGNORE INTO owner_incident (id, job_id, session_id, kind, dedupe_key)
VALUES (:id, :job_id, :session_id, :kind, :dedupe_key);

-- name: read-unknown-activation-incidents!
UPDATE owner_incident SET read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE session_id = :session_id AND kind = 'activation_unknown';

-- name: read-in-app-notification!
UPDATE notification SET read_at = CURRENT_TIMESTAMP
WHERE id = :id AND recipient = 'owner' AND channel = 'in_app';

-- name: owner-questions-for-jobs
-- The owner's current questions from jobs in a JSON list of job IDs.
SELECT
    n.consultation_id,
    n.revision,
    c.job_id,
    c.session_id,
    c.title,
    c.question
FROM notification AS n INNER JOIN consultation AS c ON n.consultation_id = c.id
WHERE
    n.recipient = 'owner' AND n.channel = 'in_app' AND c.state = 'awaiting_owner'
    AND n.revision = c.revision AND c.job_id IN (SELECT value FROM json_each(:job_ids))
ORDER BY n.rowid;

-- name: owner-incidents-for-jobs
SELECT
    id,
    job_id,
    session_id,
    kind
FROM owner_incident
WHERE job_id IN (SELECT value FROM json_each(:job_ids))
ORDER BY rowid;

-- name: queue-external-notification!
INSERT OR IGNORE INTO notification (id, consultation_id, revision, recipient, channel, delivery_state, payload)
VALUES (:id, :consultation_id, :revision, 'owner', :channel, 'ready', :payload);

-- name: supersede-stale-external-notifications!
-- A delivery whose question was answered, or whose incident is gone, is not sent.
UPDATE notification SET delivery_state = 'superseded'
WHERE
    channel = :channel AND delivery_state IN ('ready', 'retry')
    AND NOT EXISTS (
        SELECT 1
        FROM consultation AS c
        WHERE
            c.id = notification.consultation_id
            AND c.state = 'awaiting_owner' AND c.revision = notification.revision
    )
    AND NOT EXISTS (
        SELECT 1 FROM owner_incident AS i
        WHERE notification.consultation_id = 'incident:' || i.id
    );

-- name: due-external-notifications
SELECT n.* FROM notification AS n
LEFT JOIN consultation AS c ON n.consultation_id = c.id
LEFT JOIN owner_incident AS i ON n.consultation_id = 'incident:' || i.id
WHERE
    n.recipient = 'owner' AND n.channel = :channel AND n.delivery_state IN ('ready', 'retry')
    AND n.next_attempt_at <= :now
    AND (c.job_id IN (SELECT value FROM json_each(:job_ids)) OR i.job_id IN (SELECT value FROM json_each(:job_ids)))
ORDER BY n.rowid;

-- name: record-external-notification-attempt!
UPDATE notification SET
    attempts = attempts + 1, delivery_state = :delivery_state,
    next_attempt_at = :next_attempt_at, last_error = :last_error,
    delivered_at = CASE WHEN :delivered THEN CURRENT_TIMESTAMP ELSE delivered_at END
WHERE id = :id AND delivery_state IN ('ready', 'retry');

-- name: plan-item-last-asked?
-- First agent question from the newest consultation explicitly about this plan item.
SELECT MAX(asked) AS asked_at FROM (
    SELECT MIN(m.created_at) AS asked FROM consultation AS c
    INNER JOIN consultation_message AS m ON c.id = m.consultation_id
    WHERE
        c.job_id = :job_id AND m.role = 'agent' AND m.kind = 'question'
        AND EXISTS (
            SELECT 1 FROM json_each(c.evidence_refs) AS evidence
            WHERE evidence.value = :plan_ref
        )
    GROUP BY c.id
) AS first_messages;

-- name: job-unanswered-since?
-- How many of a job's questions to the director, asked since a time, expired or were ignored.
SELECT COUNT(*) AS unanswered FROM consultation AS c
WHERE
    c.job_id = :job_id AND c.state IN ('expired', 'ignored')
    AND (
        SELECT MIN(m.created_at) FROM consultation_message AS m
        WHERE m.consultation_id = c.id
    ) >= :since;

-- name: oplog-consultations
SELECT
    id,
    job_id,
    state,
    blocked_scope,
    evidence_refs
FROM consultation;

-- name: parked-asker-handoff?
-- The current head may revise or withdraw a parked asker's agent question only in its own lane.
SELECT 1 AS found FROM agent_session AS asker
JOIN agent_session AS head ON head.job_id = asker.job_id AND head.task_ref = asker.task_ref
JOIN goal_session_routing_v1 AS prior ON prior.session_class = asker.session_class
JOIN goal_session_routing_v1 AS current ON current.session_class = head.session_class AND current.lane = prior.lane
WHERE asker.id = :asker_id AND head.id = :session_id AND asker.job_id = :job_id
    AND asker.task_ref = 'goal:' || asker.job_id
    AND asker.status = 'hibernated' AND head.status = 'running' AND prior.receiver AND current.receiver;

-- name: active-consultation-owner-session?
SELECT id FROM consultation_goal_receiver WHERE job_id = :job_id
ORDER BY started_at DESC, session_order DESC LIMIT 1;

-- name: deliverable-replies
-- A claimed reply stays with its receiver for receipt reconciliation. Until claimed, ordinary
-- replies address the asker; acceptance replies address the running goal session.
SELECT r.* FROM reply AS r INNER JOIN consultation AS c ON r.consultation_id = c.id
WHERE
    :session_id = COALESCE(
        CASE WHEN r.status = 'queued' THEN (
            SELECT successor.id FROM session_reload_chain AS route
            JOIN agent_session AS successor ON successor.id = route.target_id AND successor.status = 'running'
            WHERE route.source_id = COALESCE(r.delivery_session_id, c.session_id)
            ORDER BY successor.rowid DESC LIMIT 1
        ) END,
        r.delivery_session_id, CASE WHEN json_extract(c.evidence_refs, '$[2]') = 'firestorm/acceptance' THEN (
        SELECT s.id FROM consultation_goal_receiver AS s WHERE s.job_id = c.job_id
        ORDER BY s.started_at DESC, s.session_order DESC LIMIT 1
    ) ELSE c.session_id END)
    AND r.status IN ('queued', 'sending', 'uncertain')
    AND (
        c.state IN ('response_queued', 'delivering')
        OR (c.state IN ('resolved', 'applied') AND c.decision_revision > 0)
        OR c.state = 'ignored'
    )
ORDER BY r.rowid;

-- name: reply?
SELECT * FROM reply
WHERE idempotency_key = :idempotency_key;

-- name: set-reply-status!
UPDATE reply SET status = :status
WHERE idempotency_key = :idempotency_key;

-- name: bind-reply-delivery!
UPDATE reply SET delivery_session_id = :session_id, status = 'sending'
WHERE idempotency_key = :idempotency_key;

-- name: finish-consultation-reply-delivery!
UPDATE reply SET status = :status
WHERE idempotency_key = :idempotency_key AND delivery_session_id = :session_id AND status = 'sending';

-- name: orphaned-consultation-deliveries
-- Keep live receivers, actual dynamic acceptance routes, and queued chat handoffs.
-- Structured decisions use a separate best-effort outbox and are already settled.
-- A sending/uncertain reply never moves away from the receiver that may already have taken it.
SELECT
    c.id,
    c.job_id,
    c.session_id,
    c.revision,
    c.state
FROM consultation AS c
WHERE c.state IN ('response_queued', 'delivering') AND NOT EXISTS (
    SELECT 1 FROM reply AS r
    LEFT JOIN agent_session AS s ON s.id = COALESCE(r.delivery_session_id, c.session_id) AND s.job_id = c.job_id
    WHERE r.consultation_id = c.id AND r.status IN ('queued', 'sending', 'uncertain') AND (
        (
            r.status = 'queued' AND r.delivery_session_id IS NULL
            AND json_extract(c.evidence_refs, '$[2]') = 'firestorm/acceptance'
            AND EXISTS (SELECT 1 FROM consultation_goal_receiver AS goal WHERE goal.job_id = c.job_id)
        )
        OR s.status IN ('running', 'unknown', 'hibernating')
        OR (r.status = 'queued' AND EXISTS (
            SELECT 1 FROM agent_session AS head
            LEFT JOIN session_reload AS reload ON reload.session_id = head.id
            WHERE (head.id = s.id OR head.id IN (SELECT target_id FROM session_reload_chain WHERE source_id = s.id))
                AND (head.status = 'running' OR
                    (head.status IN ('hibernating', 'hibernated')
                        AND reload.checkpoint IS NOT NULL AND reload.successor_id IS NULL))
        ))
        OR EXISTS (SELECT 1 FROM parked_conversation_reply AS p WHERE p.idempotency_key = r.idempotency_key)
    )
)
ORDER BY c.rowid;

-- name: cancel-orphaned-consultation-replies!
-- Cancellation retires the outbox entry; it is not evidence of non-delivery.
UPDATE reply SET status = 'cancelled'
WHERE consultation_id = :consultation_id AND status IN ('queued', 'sending', 'uncertain');

-- name: consultation-has-in-flight-reply?
SELECT 1 AS found FROM reply
WHERE consultation_id = :consultation_id AND status IN ('sending', 'uncertain')
LIMIT 1;

-- name: cancel-queued-consultation-replies!
UPDATE reply SET status = 'cancelled'
WHERE consultation_id = :consultation_id AND status = 'queued';

-- name: queue-reply!
INSERT INTO reply (idempotency_key, consultation_id, message, status, attachments)
VALUES (:idempotency_key, :consultation_id, :message, 'queued', :attachments);

-- name: queue-reply-once!
INSERT OR IGNORE INTO reply (idempotency_key, consultation_id, message, status, attachments)
VALUES (:idempotency_key, :consultation_id, :message, 'queued', '[]');

-- name: set-continuation-status!
UPDATE continuation_command SET status = :status
WHERE command_id = :command_id;

-- name: consultation-for-message?
SELECT consultation_id FROM consultation_message
WHERE idempotency_key = :idempotency_key;

-- name: insert-consultation-message!
INSERT INTO consultation_message (id, consultation_id, revision, role, kind, body, idempotency_key)
VALUES (:id, :consultation_id, :revision, :role, :kind, :body, :idempotency_key);

-- name: open-consultation!
INSERT INTO consultation (
    id, job_id, session_id, title, question, state, revision, decision_needed, understanding,
    options, unresolved_reason, evidence_refs, blocked_scope, independent_work, affected_assignments
)
VALUES (
    :id, :job_id, :session_id, :title, :question, :state, :revision, :decision_needed, :understanding,
    :options, :unresolved_reason, :evidence_refs, :blocked_scope, :independent_work, :affected_assignments
);

-- name: revise-consultation!
UPDATE consultation SET
    title = :title, question = :question, state = :state, revision = :revision,
    decision_needed = :decision_needed, understanding = :understanding, options = :options,
    unresolved_reason = :unresolved_reason, evidence_refs = :evidence_refs, blocked_scope = :blocked_scope,
    independent_work = :independent_work, affected_assignments = :affected_assignments
WHERE id = :id;

-- name: move-consultation!
UPDATE consultation SET state = :state
WHERE id = :id;

-- name: decide-consultation!
UPDATE consultation SET state = :state, decision = :decision, decision_revision = :decision_revision
WHERE id = :id;

-- name: notify-owner-of-question!
INSERT OR IGNORE INTO notification (id, consultation_id, revision, recipient, channel, delivery_state)
VALUES (:id, :consultation_id, :revision, 'owner', 'in_app', 'ready');

-- name: job-needs-owner!
-- A question never wakes a storm that is paused, stopped, done or archived.
UPDATE job SET state = 'needs_owner', updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id AND state NOT IN ('paused', 'stopped', 'done', 'archived', 'cancelled', 'failed');

-- name: overdue-owner-questions
-- Acceptance and review-repair decisions block a PR until the owner responds, not until a timer fires.
SELECT
    c.id,
    c.session_id,
    c.job_id,
    c.revision,
    c.title
FROM consultation AS c INNER JOIN notification AS n ON c.id = n.consultation_id AND c.revision = n.revision
WHERE
    c.state = 'awaiting_owner' AND n.recipient = 'owner' AND n.channel = 'in_app' AND n.created_at <= :cutoff
    AND json_extract(c.evidence_refs, '$[2]') IS NOT 'firestorm/acceptance'
    AND NOT EXISTS (SELECT 1 FROM pr_repair_circuit WHERE consultation_id = c.id);

-- name: expire-owner-question!
UPDATE consultation SET state = :state
WHERE id = :id AND revision = :revision AND state = 'awaiting_owner';

-- name: record-consultation-event!
INSERT INTO event (job_id, session_id, kind, body) VALUES (:job_id, :session_id, 'consultation', :body);

-- name: owner-held-jobs
SELECT id FROM job
WHERE state = 'needs_owner'
ORDER BY id;

-- name: resume-job-from-owner!
-- A separate decision may still hold the job. Check in the write, not a prior read.
UPDATE job SET state = 'running', updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id AND state = 'needs_owner' AND NOT EXISTS (
    SELECT 1 FROM consultation AS c
    WHERE c.job_id = :job_id AND (
        c.state = 'awaiting_owner'
        -- A saved acceptance answer belongs to the review workflow. Notifying its runner is optional.
        OR (c.state IN ('response_queued', 'delivering') AND json_extract(c.evidence_refs, '$[2]') IS NOT 'firestorm/acceptance')
    ) AND NOT EXISTS (SELECT 1 FROM pr_repair_circuit WHERE consultation_id = c.id)
);

-- name: session-message?
SELECT * FROM session_message
WHERE idempotency_key = :idempotency_key;

-- name: insert-session-message!
INSERT INTO session_message (idempotency_key, session_id, message, status, attachments, created_at)
VALUES (:idempotency_key, :session_id, :message, :status, :attachments, strftime('%Y-%m-%d %H:%M:%f', 'now'));

-- name: pending-session-messages
SELECT
    idempotency_key,
    message,
    attachments,
    status
FROM session_message
WHERE session_id = :session_id AND status IN ('queued', 'sending', 'uncertain')
ORDER BY rowid;

-- name: claim-session-message!
UPDATE session_message SET status = 'sending'
WHERE idempotency_key = :idempotency_key AND session_id = :session_id
    AND status IN ('queued', 'sending', 'uncertain')
    AND EXISTS (SELECT 1 FROM agent_session WHERE id = :session_id AND status = 'running');

-- name: finish-session-message-delivery!
UPDATE session_message SET status = :status
WHERE idempotency_key = :idempotency_key AND (:session_id IS NULL OR session_id = :session_id)
    AND (status = 'sending' OR (status = 'cancelling' AND :status IN ('accepted', 'rejected')));

-- name: set-session-message-status!
UPDATE session_message SET status = :status
WHERE idempotency_key = :idempotency_key;

-- name: director-chat-messages
-- Older outbox rows can recover their timestamp from the runner's observed owner-message event.
WITH recent AS (
    SELECT
        m.rowid AS ordinal,
        m.idempotency_key,
        m.session_id,
        m.message,
        m.created_at,
        s.started_at
    FROM session_message AS m INNER JOIN agent_session AS s ON m.session_id = s.id
    WHERE s.job_id = :job_id AND m.status NOT IN ('rejected', 'imported') AND trim(m.message) != ''
        AND m.idempotency_key NOT GLOB 'agent-wake:*'
    ORDER BY m.rowid DESC LIMIT :limit
)

SELECT
    m.session_id,
    m.message,
    COALESCE(NULLIF(m.created_at, ''), (
        SELECT e.created_at
        FROM event AS e
        WHERE
            e.session_id = m.session_id AND e.kind = 'owner_message'
            AND json_extract(e.body, '$.command_id') = m.idempotency_key
        ORDER BY e.seq
        LIMIT 1
    ), m.started_at) AS spoken_at
FROM recent AS m
ORDER BY spoken_at, m.ordinal;

-- name: recent-owner-consultation-decisions
SELECT
    c.id AS consultation_id,
    s.task_ref,
    c.state,
    c.revision,
    m.revision AS question_revision,
    m.kind,
    substr(json_extract(m.body, '$.message'), 1, 900) AS message,
    substr(json_extract(m.body, '$.option.id'), 1, 80) AS option,
    m.created_at
FROM consultation_message AS m
INNER JOIN consultation AS c ON m.consultation_id = c.id
INNER JOIN agent_session AS s ON c.session_id = s.id
WHERE c.job_id = :job_id AND m.role = 'owner' AND m.kind IN ('option', 'reply')
ORDER BY m.created_at DESC, m.id DESC LIMIT :limit;

-- name: director-consultation-directions
SELECT
    c.session_id,
    m.created_at,
    CASE WHEN json_valid(m.body) THEN json_extract(m.body, '$.option.label') END AS option_label,
    COALESCE(CASE WHEN json_valid(m.body) THEN json_extract(m.body, '$.message') END, r.message, '') AS message
FROM consultation_message AS m INNER JOIN consultation AS c ON m.consultation_id = c.id
INNER JOIN agent_session AS s ON c.session_id = s.id AND c.job_id = s.job_id
INNER JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
LEFT JOIN reply AS r ON m.idempotency_key = r.idempotency_key AND c.id = r.consultation_id
WHERE
    c.job_id = :job_id AND m.role = 'owner' AND m.revision = c.revision
    -- A task session cannot issue storm-wide guidance, even when it omits scope tags.
    AND route.storm_authority AND s.task_ref = 'goal:' || c.job_id
    AND COALESCE(TRIM(c.blocked_scope), '') = ''
    AND COALESCE(NULLIF(TRIM(c.affected_assignments), ''), '[]') = '[]'
    AND NOT EXISTS (
        SELECT 1 FROM json_each(c.evidence_refs) AS evidence
        WHERE evidence.value GLOB 'plan:*'
    )
    AND (
        (m.kind = 'option' AND c.state IN ('resolved', 'applied'))
        OR (m.kind = 'reply' AND r.status = 'accepted' AND c.state IN ('discussing', 'resolved', 'applied'))
    )
ORDER BY m.created_at DESC, m.rowid DESC LIMIT :limit;

-- name: owner-question-count?
SELECT COUNT(*) AS count FROM notification AS n
INNER JOIN consultation AS c ON n.consultation_id = c.id
WHERE
    c.job_id = :job_id AND n.recipient = 'owner' AND n.channel = 'in_app'
    AND (:since = '' OR julianday(n.created_at) >= julianday(:since));

-- name: record-artifact!
INSERT OR IGNORE INTO artifact (id, session_id, name, mime_type, size, sha256, path)
VALUES (:id, :session_id, :name, :mime_type, :size, :sha256, :path);

-- name: unsettled-job-discussions
-- An unclaimed acceptance note can wait for the next goal session after reopen.
SELECT * FROM consultation
WHERE job_id = :job_id AND (
    state IN ('delivering', 'discussing')
    OR (state = 'response_queued' AND json_extract(evidence_refs, '$[2]') IS NOT 'firestorm/acceptance')
);

-- name: list-consultations
-- UNION (not ALL) bounds traversal even if legacy parent data contains a cycle.
WITH RECURSIVE delegates (id) AS (
    SELECT id FROM job WHERE parent_job_id = :parent_job_id AND id <> :parent_job_id
    UNION
    SELECT j.id FROM job AS j JOIN delegates AS d ON j.parent_job_id = d.id
    WHERE :subtree AND j.id <> :parent_job_id
)
SELECT * FROM consultation
WHERE (:job_id IS NULL OR job_id = :job_id)
    AND (:parent_job_id IS NULL OR job_id IN (SELECT id FROM delegates))
    AND (:allowed_jobs IS NULL OR job_id IN (SELECT value FROM json_each(:allowed_jobs)))
    AND (:state IS NULL OR state = :state OR (
        :include_discussing AND :state = 'awaiting_owner' AND state = 'discussing'
    ))
ORDER BY rowid DESC
LIMIT :limit;
