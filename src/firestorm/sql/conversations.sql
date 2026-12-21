-- name: migration_0028_worktree_gc_indexes#
CREATE INDEX IF NOT EXISTS event_conversation_retention ON event (job_id, session_id)
WHERE kind IN ('conversation_auto_closed', 'conversation_legacy_retired');
CREATE INDEX IF NOT EXISTS agent_session_by_job_status ON agent_session (job_id, status);

-- name: migration_0029_parked_conversation_replies#
-- One definition of a reply that can wake a parked conversation and follow its next head.
-- A queued handoff is provisional until claimed: a replacement lost before claim can be replaced again.
CREATE VIEW parked_conversation_reply AS
SELECT
    r.idempotency_key,
    c.job_id,
    s.session_class
FROM reply AS r
JOIN consultation AS c ON c.id = r.consultation_id
JOIN conversation AS chat ON chat.job_id = c.job_id
JOIN agent_session AS s ON s.id = COALESCE(r.delivery_session_id, c.session_id) AND s.job_id = c.job_id
WHERE r.status = 'queued' AND s.task_ref = 'goal:' || c.job_id
    AND s.session_class IN ('supervisor', 'implementer')
    AND (s.status = 'hibernated' OR (s.status = 'archived' AND s.id != c.session_id))
    AND (
        c.state IN ('response_queued', 'delivering', 'ignored')
        OR (c.state IN ('resolved', 'applied') AND c.decision_revision > 0)
    );

-- An assignment is captured only at owner creation. Legacy rows without one stay unknown.
-- name: insert-original-assignment!
INSERT INTO job_assignment (job_id, original_assignment) VALUES (:job_id, :original_assignment);

-- name: original-assignment?
SELECT original_assignment FROM job_assignment WHERE job_id = :job_id;

-- name: pr-original-assignment?
SELECT p.owner_job_id, a.original_assignment
FROM pr_ownership AS p INNER JOIN job_assignment AS a ON p.owner_job_id = a.job_id
WHERE p.repo = :repo AND p.pr_number = :pr_number;

-- name: insert-conversation!
INSERT INTO conversation (id, job_id, project, forge, mode, launch)
VALUES (:id, :job_id, :project, :forge, :mode, :launch);

-- name: conversation?
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.title_pinned,
    j.star_order,
    j.state,
    j.parent_job_id
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
WHERE c.id = :id;

-- name: conversation-for-job?
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.title_pinned,
    j.star_order,
    j.state,
    j.parent_job_id
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
WHERE c.job_id = :job_id;

-- name: apex-conversations
-- Ignore stale Apex flags from before delegation stopped inheriting authority.
SELECT c.job_id FROM conversation AS c JOIN job AS j ON j.id = c.job_id
WHERE json_extract(c.launch, '$.options.apex') = 1
  AND NOT COALESCE(json_extract(c.launch, '$.bounded'), 0)
  AND COALESCE(j.parent_job_id, '') = ''
  AND (
    COALESCE(json_extract(c.launch, '$.started_by'), '') = ''
    OR (json_extract(c.launch, '$.started_by') = :mcp_owner AND json_extract(c.launch, '$.created_by') IS NULL)
  );

-- name: conversations
SELECT
    c.id,
    c.job_id,
    c.project,
    c.forge,
    c.mode,
    c.storm_id,
    c.created_at,
    j.title,
    j.title_pinned,
    j.star_order,
    j.state,
    j.parent_job_id
FROM conversation AS c INNER JOIN job AS j ON c.job_id = j.id
ORDER BY c.created_at DESC, c.id ASC;

-- name: title-conversation-from-compaction!
UPDATE job SET title = :title, updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id AND NOT title_pinned AND title != :title
    AND EXISTS (SELECT 1 FROM conversation WHERE job_id = :job_id)
    AND :session_id = (
        SELECT s.id FROM agent_session AS s
        JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
        WHERE s.job_id = :job_id AND route.receiver
        ORDER BY s.rowid DESC LIMIT 1
    );

-- name: legacy-goal-jobs
SELECT j.id FROM job AS j
WHERE j.tracker LIKE 'goal:%' AND NOT EXISTS (
    SELECT 1 FROM conversation AS c
    WHERE c.job_id = j.id
);

-- name: conversation-launch?
SELECT c.launch, j.parent_job_id FROM conversation AS c JOIN job AS j ON j.id = c.job_id
WHERE c.job_id = :job_id AND c.launch IS NOT NULL;

-- name: attach-conversation!
UPDATE conversation SET storm_id = :storm_id
WHERE id = :id;

-- name: update-conversation-launch!
UPDATE conversation SET launch = :launch
WHERE id = :id;

-- name: delete-conversation!
DELETE FROM conversation WHERE id = :id;

-- name: set-job-tracker!
UPDATE job SET tracker = :tracker, title = :title, updated_at = CURRENT_TIMESTAMP
WHERE id = :job_id;

-- name: carry-queued-conversation-messages!
-- Only move undelivered chat. In-flight inputs and PR repair prompts keep their runner binding.
UPDATE session_message SET session_id = :session_id
WHERE status = 'queued' AND session_id IN (
    SELECT old.id FROM agent_session AS old
    JOIN agent_session AS current ON current.job_id = old.job_id AND current.task_ref = old.task_ref
    JOIN goal_session_routing_v1 AS replacement ON replacement.session_class = current.session_class
    JOIN goal_session_routing_v1 AS prior ON prior.session_class = old.session_class AND prior.lane = replacement.lane
    JOIN conversation AS c ON c.job_id = current.job_id
    WHERE current.id = :session_id AND current.status = 'running'
        AND replacement.receiver AND prior.receiver AND old.status IN ('hibernated', 'archived')
)
AND idempotency_key NOT GLOB 'agent-wake:*'
AND NOT EXISTS (SELECT 1 FROM pr_repair WHERE message_key = session_message.idempotency_key);

-- name: carry-queued-conversation-replies!
-- Never move sending/uncertain replies: their command IDs are local to the original receiver.
UPDATE reply SET delivery_session_id = :session_id
WHERE idempotency_key IN (
    SELECT p.idempotency_key FROM parked_conversation_reply AS p
    JOIN goal_session_routing_v1 AS prior ON prior.session_class = p.session_class
    JOIN agent_session AS current ON current.job_id = p.job_id
    JOIN goal_session_routing_v1 AS replacement ON replacement.session_class = current.session_class
    WHERE current.id = :session_id AND current.status = 'running' AND current.task_ref = 'goal:' || current.job_id
        AND replacement.receiver AND replacement.lane = prior.lane
);

-- name: active-conversation-sessions
SELECT id FROM agent_session
WHERE job_id = :job_id AND status IN ('running', 'unknown')
ORDER BY id;

-- name: hibernated-conversation-head?
SELECT id FROM (
    SELECT id, status FROM agent_session
    WHERE job_id = :job_id
    ORDER BY rowid DESC LIMIT 1
)
WHERE status = 'hibernated';

-- name: legacy-retirement-head?
SELECT s.id, s.status, s.runner_cursor,
       EXISTS (SELECT 1 FROM agent_session AS other
               WHERE other.job_id = s.job_id AND other.id != s.id
                 AND other.status IN ('running', 'unknown', 'hibernating')) AS other_active,
       EXISTS (SELECT 1 FROM event AS e WHERE e.session_id = s.id AND e.kind = 'runner_stopped'
                 AND json_extract(e.body, '$.stop_command_id') IN ('hibernate:' || s.id, 'stop:' || s.id)
                 AND json_extract(e.body, '$.runner_sequence') = s.runner_cursor) AS parked_and_replayed
FROM agent_session AS s
WHERE s.job_id = :job_id AND s.task_ref = 'goal:' || :job_id
ORDER BY s.rowid DESC LIMIT 1;

-- name: conversation-finish-request?
-- Only the latest request on this activation counts. New work or an aborted run supersedes it
-- even if the journal arrived late. Dispatcher receipts and PR notices (including their
-- causal starts) are not new assignments. An explicitly scheduled timer still is input.
WITH latest AS (
    SELECT seq, body FROM event
    WHERE session_id = :session_id AND kind = 'conversation_finish_requested'
    ORDER BY seq DESC LIMIT 1
)
SELECT body FROM latest
WHERE NOT EXISTS (
    SELECT 1 FROM event AS e WHERE e.session_id = :session_id AND (
        (e.kind = 'conversation_auto_closed' AND e.seq > latest.seq)
        OR (
            (e.kind IN ('owner_message', 'activation_prompt')
                OR (e.kind = 'firestorm_notice'
                    AND json_extract(e.body, '$.command_id') GLOB 'agent-wake:*'
                    AND json_extract(e.body, '$.command_id') NOT GLOB 'agent-wake:pr-status:*')
                OR (e.kind = 'agent_settled' AND json_extract(e.body, '$.aborted'))
                OR (
                    e.kind = 'agent_start'
                    AND COALESCE(json_extract(e.body, '$.causal_command_id'), '') NOT GLOB 'wake:*'
                    AND COALESCE(json_extract(e.body, '$.causal_command_id'), '') NOT GLOB 'agent-wake:pr-status:*'
                    AND (
                        json_extract(e.body, '$.causal_command_id') IS NOT NULL
                        -- Only the first start before agent_settled opens a Pi run.
                        -- Later starts in that run include provider and overflow recovery.
                        OR (SELECT boundary.kind FROM event AS boundary
                            WHERE boundary.session_id = e.session_id AND boundary.seq < e.seq
                                AND boundary.kind IN ('agent_start', 'agent_settled')
                            ORDER BY boundary.seq DESC LIMIT 1) IS NOT 'agent_start'
                    )
                ))
            AND COALESCE(
                julianday(json_extract(e.body, '$.recorded_at'))
                >= julianday(json_extract(latest.body, '$.recorded_at')),
                e.seq > latest.seq
            )
        )
    )
)
AND (
    NOT :parked OR EXISTS (
        -- Parking has finished AND the journal, including any raced input, has been replayed.
        SELECT 1 FROM event AS e WHERE e.session_id = :session_id AND e.kind = 'runner_stopped'
            AND json_extract(e.body, '$.stop_command_id') IN ('hibernate:' || :session_id, 'stop:' || :session_id)
    )
);

-- name: conversation-has-open-children?
SELECT 1 AS found FROM job
WHERE parent_job_id = :job_id AND state NOT IN ('done', 'stopped', 'archived')
LIMIT 1;

-- name: conversation-has-pending-input?
SELECT 1 AS found FROM session_message AS m
JOIN agent_session AS s ON s.id = m.session_id
WHERE s.job_id = :job_id AND m.status IN ('queued', 'sending', 'uncertain')
LIMIT 1;

-- name: conversation-has-input-to-deliver?
-- Queued input can follow a replacement; in-flight or ambiguous receipts can
-- only be reconciled by the runner that originally received them.
SELECT 1 AS found FROM session_message AS m
JOIN agent_session AS s ON s.id = m.session_id
WHERE s.job_id = :job_id
    AND (m.status = 'queued' OR (s.status IN ('running', 'unknown') AND m.status IN ('sending', 'uncertain')))
LIMIT 1;

-- name: conversation-has-pending-reply?
-- An applied decision can still be waiting for runner delivery.
SELECT 1 AS found FROM reply AS r
JOIN consultation AS c ON c.id = r.consultation_id
WHERE c.job_id = :job_id AND r.status IN ('queued', 'sending', 'uncertain')
LIMIT 1;

-- name: conversation-has-pending-consultation?
SELECT 1 AS found FROM consultation
WHERE job_id = :job_id AND (
    state IN ('awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner', 'response_queued', 'delivering')
    OR (:include_discussing AND state = 'discussing')
)
LIMIT 1;

-- name: parked-head-needs-consultation-route?
-- Promotion removes the conversation row used to deliver replies to a parked asker.
SELECT 1 AS found FROM consultation AS c JOIN agent_session AS s ON s.id = c.session_id
JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE c.job_id = :job_id AND s.task_ref = 'goal:' || c.job_id
    AND route.receiver AND s.status IN ('hibernating', 'hibernated')
    AND json_extract(c.evidence_refs, '$[2]') IS NOT 'firestorm/acceptance'
    AND NOT EXISTS (SELECT 1 FROM pr_repair_circuit WHERE consultation_id = c.id)
    -- Both current and legacy host mailbox incidents are acknowledged without a runner.
    AND NOT (c.blocked_scope GLOB 'mailbox:*' AND (c.id GLOB 'mailbox-incident-*' OR c.id GLOB 'mailbox:*'))
    AND (
        c.state IN ('awaiting_lead', 'awaiting_orchestrator', 'awaiting_owner', 'response_queued', 'delivering', 'discussing')
        OR EXISTS (
            SELECT 1 FROM reply AS r WHERE r.consultation_id = c.id AND r.status = 'queued'
        )
    )
LIMIT 1;

-- name: reject-queued-conversation-messages!
UPDATE session_message SET status = 'rejected'
WHERE status = 'queued' AND session_id IN (
    SELECT id FROM agent_session
    WHERE job_id = :job_id
);

-- name: conversation-message-session?
SELECT id FROM agent_session
WHERE job_id = :job_id AND status IN ('running', 'hibernating', 'hibernated')
ORDER BY rowid DESC LIMIT 1;

-- name: request-parked-wake!
-- Journal the watch-only wake in the transaction that consumes its trigger.
UPDATE conversation SET wake_requested = 1
WHERE job_id = :job_id
    AND EXISTS (SELECT 1 FROM job WHERE id = :job_id AND state = 'running')
    AND (
        SELECT s.status FROM agent_session AS s
        WHERE s.job_id = :job_id AND s.status IN ('running', 'hibernating', 'hibernated')
        ORDER BY s.rowid DESC LIMIT 1
    ) IN ('hibernating', 'hibernated');

-- name: clear-conversation-wake!
UPDATE conversation SET wake_requested = 0 WHERE job_id = :job_id;

-- name: set-conversation-reopen-prompt!
UPDATE conversation SET reopen_prompt = :prompt WHERE job_id = :job_id;

-- name: conversation-reopen-prompt?
SELECT reopen_prompt FROM conversation WHERE job_id = :job_id;

-- name: conversation-wake-pending?
SELECT EXISTS (
    SELECT 1 FROM conversation AS c
    WHERE c.job_id = :job_id AND (
        c.wake_requested = 1 OR c.reopen_prompt IS NOT NULL OR EXISTS (
            SELECT 1 FROM session_message AS m INNER JOIN agent_session AS s ON m.session_id = s.id
            WHERE s.job_id = c.job_id AND s.status IN ('hibernated', 'archived') AND m.status = 'queued'
        ) OR EXISTS (
            SELECT 1 FROM parked_conversation_reply AS p WHERE p.job_id = c.job_id
        )
    )
) AS pending;

-- name: legacy-retirement-retains-workspace?
-- Normal runner teardown must honor the same retirement event as periodic GC.
SELECT 1 AS found FROM event
WHERE job_id = :job_id AND kind = 'conversation_legacy_retired'
LIMIT 1;

-- name: worktree-gc-candidates
SELECT j.id, j.state
FROM job AS j INNER JOIN conversation AS c ON j.id = c.job_id
WHERE j.worktree_collected_at IS NULL AND (:job_id IS NULL OR j.id = :job_id)
    AND (
        j.state = 'archived' OR (
            c.mode IN (SELECT value FROM json_each(:worktree_modes)) AND j.state IN ('done', 'stopped')
            AND unixepoch(COALESCE(j.state_changed_at, j.updated_at)) <= :cutoff
            -- Completion proves nothing about later local work. Guarded retirement
            -- and auto-close retain the workspace until explicit archive.
            AND NOT EXISTS (
                SELECT 1 FROM agent_session AS s INNER JOIN event AS e ON e.session_id = s.id
                WHERE s.job_id = j.id AND e.job_id = j.id
                  AND e.kind IN ('conversation_auto_closed', 'conversation_legacy_retired')
            )
        )
    )
    AND NOT EXISTS (
        SELECT 1 FROM agent_session AS s
        WHERE s.job_id = j.id AND s.status IN ('running', 'unknown', 'hibernating')
    )
ORDER BY j.id;

-- name: refresh-conversation-worktree-branch!
UPDATE conversation SET workspace_branch = :branch
WHERE job_id = :job_id AND mode IN (SELECT value FROM json_each(:worktree_modes)) AND workspace_branch IS NOT :branch
    AND EXISTS (SELECT 1 FROM job WHERE id = :job_id AND state NOT IN ('done', 'stopped', 'archived'));

-- name: remember-worktree-branch!
UPDATE conversation SET workspace_branch = :branch WHERE job_id = :job_id;

-- name: collected-worktree-branch?
SELECT workspace_branch FROM conversation WHERE job_id = :job_id;

-- name: mark-worktree-collected!
UPDATE job SET worktree_collected_at = :collected_at WHERE id = :job_id;

-- name: worktree-gc-summary?
SELECT
    COUNT(*) AS collected,
    MAX(worktree_collected_at) AS last_collected_at
FROM job
WHERE worktree_collected_at IS NOT NULL;

-- name: reject-queued-conversation-replies!
UPDATE reply SET status = 'rejected'
WHERE status = 'queued' AND consultation_id IN (
    SELECT id FROM consultation
    WHERE job_id = :job_id AND json_extract(evidence_refs, '$[2]') IS NOT 'firestorm/acceptance'
);

-- name: note-chat-model-choice!
INSERT INTO chat_model_choice (provider, model, chosen_at, turn)
VALUES (
    :provider, :model, strftime('%Y-%m-%dT%H:%M:%fZ', 'now'),
    (SELECT coalesce(max(turn), 0) + 1 FROM chat_model_choice)
)
ON CONFLICT (provider, model) DO UPDATE SET chosen_at = excluded.chosen_at, turn = excluded.turn;

-- name: recent-chat-model-choices
SELECT provider, model FROM chat_model_choice
ORDER BY turn DESC, chosen_at DESC
LIMIT :limit;
