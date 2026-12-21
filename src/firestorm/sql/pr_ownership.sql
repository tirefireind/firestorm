-- name: migration-pr-ownership#
CREATE TABLE pr_ownership (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    owner_job_id TEXT NOT NULL REFERENCES job (id),
    head_ref TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open', 'closed', 'merged')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (repo, pr_number)
);

CREATE TABLE pr_repair (
    owner_job_id TEXT NOT NULL REFERENCES job (id),
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    branch TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    patch_base_sha TEXT,
    validated_base_sha TEXT NOT NULL,
    publication TEXT NOT NULL,
    prompt TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'active', 'settled', 'superseded')),
    message_key TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at TEXT,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (owner_job_id, repo, pr_number, head_sha, branch, base_ref, base_sha),
    FOREIGN KEY (repo, pr_number) REFERENCES pr_ownership (repo, pr_number)
);

CREATE UNIQUE INDEX one_active_pr_repair_per_owner ON pr_repair (owner_job_id) WHERE state = 'active';

CREATE TABLE pr_repair_decision (
    repo TEXT NOT NULL,
    publication TEXT NOT NULL,
    watch_id TEXT NOT NULL,
    requires_standing_target INTEGER NOT NULL CHECK (requires_standing_target IN (0, 1)),
    policy_revision TEXT NOT NULL,
    facts TEXT NOT NULL,
    decision TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (repo, publication)
);

-- A dispatch survives the retirement or replacement of its mutable repair row.
CREATE TABLE pr_repair_dispatch (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    publication TEXT NOT NULL,
    PRIMARY KEY (repo, pr_number, publication)
);

CREATE TABLE pr_repair_circuit (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    extra_rounds INTEGER NOT NULL DEFAULT 0,
    consultation_id TEXT UNIQUE,
    repair TEXT,
    PRIMARY KEY (repo, pr_number),
    FOREIGN KEY (repo, pr_number) REFERENCES pr_ownership (repo, pr_number)
);

-- name: migration-pr-ownership-merge-ack#
ALTER TABLE pr_ownership ADD COLUMN merge_acknowledged INTEGER NOT NULL DEFAULT 0 CHECK (merge_acknowledged IN (0, 1));

-- name: migration-pr-ownership-head-sha#
ALTER TABLE pr_ownership ADD COLUMN head_sha TEXT NOT NULL DEFAULT '';

-- name: migration-pr-repair-policy-pin#
ALTER TABLE pr_repair ADD COLUMN policy_pin TEXT;

-- name: migration-pr-repair-receipt-retry#
ALTER TABLE pr_repair ADD COLUMN retry_of TEXT;
ALTER TABLE pr_repair_dispatch RENAME TO pr_repair_dispatch_history;
CREATE TABLE pr_repair_dispatch (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    publication TEXT NOT NULL,
    attempt_key TEXT NOT NULL,
    PRIMARY KEY (repo, pr_number, publication, attempt_key)
);
INSERT INTO pr_repair_dispatch (repo, pr_number, publication, attempt_key)
SELECT repo, pr_number, publication, '' FROM pr_repair_dispatch_history;
DROP TABLE pr_repair_dispatch_history;

-- name: repair-dispatch-columns
SELECT name, pk FROM pragma_table_info('pr_repair_dispatch') ORDER BY cid;

-- These single-statement queries mirror migration-pr-repair-receipt-retry for
-- startup reconciliation, which holds an explicit transaction across the rebuild.
-- name: rename-legacy-repair-dispatch!
ALTER TABLE pr_repair_dispatch RENAME TO pr_repair_dispatch_history;

-- name: create-rekeyed-repair-dispatch!
CREATE TABLE pr_repair_dispatch (
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    publication TEXT NOT NULL,
    attempt_key TEXT NOT NULL,
    PRIMARY KEY (repo, pr_number, publication, attempt_key)
);

-- name: copy-legacy-repair-dispatch!
INSERT INTO pr_repair_dispatch (repo, pr_number, publication, attempt_key)
SELECT repo, pr_number, publication, '' FROM pr_repair_dispatch_history;

-- name: drop-legacy-repair-dispatch!
DROP TABLE pr_repair_dispatch_history;

-- name: migration-legacy-repair-arbitrator#
-- Modern bindings record the function in their own content-addressed manifest.
CREATE TABLE legacy_repair_arbitrator (
    watch_id TEXT NOT NULL,
    binding_revision TEXT NOT NULL,
    policy_revision TEXT NOT NULL,
    reference TEXT NOT NULL,
    PRIMARY KEY (watch_id, binding_revision)
);

-- name: migration-pr-repair-arbitration#
CREATE TABLE pr_repair_arbitration (
    id INTEGER PRIMARY KEY,
    effect_key TEXT NOT NULL,
    watch_id TEXT NOT NULL,
    owner_job_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    publication TEXT NOT NULL,
    decision TEXT NOT NULL,
    outcome TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX pr_repair_arbitration_effect ON pr_repair_arbitration (effect_key, id);

-- name: record-pr-repair-arbitration!
INSERT INTO pr_repair_arbitration (effect_key, watch_id, owner_job_id, repo, pr_number, publication, decision, outcome)
VALUES (:effect_key, :watch_id, :owner_job_id, :repo, :pr_number, :publication, :decision, :outcome);

-- name: pr-repair-arbitration?
SELECT * FROM pr_repair_arbitration WHERE effect_key = :effect_key ORDER BY id DESC LIMIT 1;

-- name: migration-pr-repair-delivery-journal#
CREATE TABLE pr_repair_delivery_journal (
    id INTEGER PRIMARY KEY,
    message_key TEXT NOT NULL,
    phase TEXT NOT NULL,
    receipt TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX pr_repair_delivery_message ON pr_repair_delivery_journal (message_key, id);

-- name: record-pr-repair-delivery!
INSERT INTO pr_repair_delivery_journal (message_key, phase, receipt)
VALUES (:message_key, :phase, :receipt);

-- name: pr-repair-delivery-receipts
SELECT * FROM pr_repair_delivery_journal WHERE message_key = :message_key ORDER BY id;

-- name: legacy-repair-arbitrator?
SELECT policy_revision, reference FROM legacy_repair_arbitrator
WHERE watch_id = :watch_id AND binding_revision = :binding_revision;

-- name: pin-legacy-repair-arbitrator!
INSERT INTO legacy_repair_arbitrator (watch_id, binding_revision, policy_revision, reference)
VALUES (:watch_id, :binding_revision, :policy_revision, :reference)
ON CONFLICT DO NOTHING;

-- name: migration-pr-ownership-origin-task#
-- NULL means the claim predates provenance tracking; zero records a claim without a task.
ALTER TABLE pr_ownership ADD COLUMN origin_task INTEGER CHECK (origin_task >= 0);

-- name: pr-owner?
SELECT * FROM pr_ownership WHERE repo = :repo AND pr_number = :pr_number;

-- name: open-owned-prs
SELECT pr_number FROM pr_ownership WHERE repo = :repo AND state = 'open';

-- name: owned-pr-states
SELECT pr_number, state FROM pr_ownership WHERE repo = :repo AND owner_job_id = :owner_job_id;

-- name: terminal-owned-prs
-- The legacy column name also covers closures without a merge.
SELECT pr_number, state, merge_acknowledged AS acknowledged FROM pr_ownership
WHERE owner_job_id = :job_id AND state IN ('merged', 'closed')
ORDER BY pr_number;

-- name: acknowledge-terminal-owned-prs!
UPDATE pr_ownership SET merge_acknowledged = 1
WHERE owner_job_id = :job_id AND state IN ('merged', 'closed') AND merge_acknowledged = 0;

-- name: conversation-terminal-pr-candidates
SELECT DISTINCT c.id
FROM pr_ownership AS p
JOIN conversation AS c ON c.job_id = p.owner_job_id
JOIN job AS j ON j.id = c.job_id
WHERE p.repo = :repo AND p.state IN ('merged', 'closed') AND p.merge_acknowledged = 0
    AND c.mode IN (SELECT value FROM json_each(:worktree_modes))
    AND j.state NOT IN ('done', 'stopped', 'archived')
    AND json_extract(c.launch, '$.bounded') IS NOT 1
    AND NOT EXISTS (
        SELECT 1 FROM pr_ownership AS other
        WHERE other.owner_job_id = j.id AND other.state NOT IN ('merged', 'closed')
    );

-- name: conversation-has-unfinished-pulls?
SELECT 1 AS found FROM pr_ownership
WHERE owner_job_id = :job_id AND state NOT IN ('merged', 'closed')
LIMIT 1;

-- name: conversation-has-pending-repair?
SELECT 1 AS found FROM pr_repair
WHERE owner_job_id = :job_id AND state IN ('queued', 'active')
LIMIT 1;

-- name: open-pr-head-owners
SELECT DISTINCT p.owner_job_id FROM pr_ownership AS p JOIN job AS j ON j.id = p.owner_job_id
WHERE p.repo = :repo AND p.head_ref = :branch AND p.state = 'open' AND j.state != 'archived';

-- name: owned-pr-branches
SELECT DISTINCT head_ref FROM pr_ownership WHERE owner_job_id = :owner_job_id AND repo = :repo;

-- name: record-pr-owner!
INSERT INTO pr_ownership (repo, pr_number, owner_job_id, head_ref, base_ref, state, origin_task)
VALUES (:repo, :pr_number, :owner_job_id, :head_ref, :base_ref, :state, :origin_task)
ON CONFLICT (repo, pr_number) DO NOTHING;

-- name: update-owned-pr!
UPDATE pr_ownership
SET head_ref = :head_ref, base_ref = :base_ref, head_sha = :head_sha, state = :state, updated_at = CURRENT_TIMESTAMP,
    merge_acknowledged = CASE WHEN state != :state THEN 0 ELSE merge_acknowledged END
WHERE repo = :repo AND pr_number = :pr_number
    AND (head_ref != :head_ref OR base_ref != :base_ref OR head_sha != :head_sha OR state != :state);

-- name: repair-attempts?
-- Include prompt pickups from before the dispatch ledger existed, but not conflict rebases.
SELECT COUNT(*) AS attempts FROM (
    SELECT publication, attempt_key FROM pr_repair_dispatch WHERE repo = :repo AND pr_number = :pr_number
    UNION
    SELECT r.publication, COALESCE(r.retry_of, '') FROM pr_repair AS r
    JOIN session_message AS m ON m.idempotency_key = r.message_key
    WHERE r.repo = :repo AND r.pr_number = :pr_number AND m.status IN ('sending', 'accepted', 'uncertain')
) WHERE publication NOT GLOB 'conflict-rebase:*';

-- name: record-pr-repair-dispatch!
-- Replays of the same command or a pre-admission defer don't start another round.
-- A confirmed refusal can authorize a new round, keyed by the refused command.
INSERT INTO pr_repair_dispatch (repo, pr_number, publication, attempt_key)
VALUES (:repo, :pr_number, :publication, COALESCE(:retry_of, ''))
ON CONFLICT DO NOTHING;

-- name: open-pr-repair-circuit-numbers
SELECT pr_number FROM pr_repair_circuit WHERE repo = :repo AND consultation_id IS NOT NULL;

-- name: pr-repair-circuit?
SELECT * FROM pr_repair_circuit WHERE repo = :repo AND pr_number = :pr_number;

-- name: pr-repair-circuit-for-consultation?
SELECT * FROM pr_repair_circuit WHERE consultation_id = :consultation_id;

-- name: trip-pr-repair-circuit!
INSERT INTO pr_repair_circuit (repo, pr_number, consultation_id, repair)
VALUES (:repo, :pr_number, :consultation_id, :repair)
ON CONFLICT (repo, pr_number) DO UPDATE SET consultation_id = excluded.consultation_id, repair = excluded.repair
WHERE pr_repair_circuit.consultation_id IS NULL;

-- name: clear-pr-repair-circuit!
-- Reopening can trip a fresh circuit; retain the already granted round budget.
UPDATE pr_repair_circuit SET consultation_id = NULL, repair = NULL
WHERE repo = :repo AND pr_number = :pr_number;

-- name: extend-pr-repair-circuit!
UPDATE pr_repair_circuit SET extra_rounds = extra_rounds + :extra_rounds, consultation_id = NULL
WHERE consultation_id = :consultation_id;

-- name: pr-repair-resumptions
SELECT c.pr_number, c.repair, d.facts FROM pr_repair_circuit AS c
JOIN pr_repair_decision AS d ON d.repo = c.repo AND d.publication = json_extract(c.repair, '$.snapshot.publication')
WHERE c.repo = :repo AND c.consultation_id IS NULL AND d.watch_id = :watch_id
    AND (NOT d.requires_standing_target OR :trigger_bound);

-- name: consume-pr-repair-resumption!
UPDATE pr_repair_circuit SET repair = NULL
WHERE repo = :repo AND pr_number = :pr_number AND consultation_id IS NULL AND repair = :repair;

-- name: cancel-circuit-repair-messages!
-- A claimed command can briefly return to queued after a runner suspension.
UPDATE session_message SET status = 'rejected' WHERE status = 'queued' AND idempotency_key IN (
    SELECT r.message_key FROM pr_repair AS r WHERE r.repo = :repo AND r.pr_number = :pr_number AND r.state = 'active'
        AND NOT EXISTS (
            SELECT 1 FROM pr_repair_dispatch AS a
            WHERE a.repo = r.repo AND a.pr_number = r.pr_number AND a.publication = r.publication
                AND a.attempt_key = COALESCE(r.retry_of, '')
        )
);

-- name: supersede-circuit-repairs!
UPDATE pr_repair SET state = 'superseded', updated_at = CURRENT_TIMESTAMP
WHERE repo = :repo AND pr_number = :pr_number AND (
    state = 'queued' OR (state = 'active' AND message_key IN (
        SELECT idempotency_key FROM session_message WHERE status = 'rejected'
    ))
);

-- name: record-repair-decision!
INSERT INTO pr_repair_decision (repo, publication, watch_id, requires_standing_target, policy_revision, facts, decision)
VALUES (:repo, :publication, :watch_id, :requires_standing_target, :policy_revision, :facts, :decision)
ON CONFLICT (repo, publication) DO NOTHING;

-- name: repair-decision?
SELECT * FROM pr_repair_decision WHERE repo = :repo AND publication = :publication;

-- name: unsent-legacy-conflict-repair?
-- Called under the pickup lock; queued message status alone is insufficient
-- because a claimed command can briefly return to that state.
SELECT r.message_key FROM pr_repair AS r
WHERE r.repo = :repo AND r.pr_number = :pr_number AND r.publication = :publication
    AND r.owner_job_id = :owner_job_id AND r.head_sha = :head_sha AND r.branch = :branch
    AND r.base_ref = :base_ref AND r.base_sha = :base_sha AND r.retry_of IS NULL
    AND ((r.state = 'queued' AND r.message_key IS NULL) OR (r.state = 'active' AND EXISTS (
        SELECT 1 FROM session_message AS m WHERE m.idempotency_key = r.message_key AND m.status = 'queued'
    )))
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair_dispatch AS d
        WHERE d.repo = r.repo AND d.pr_number = r.pr_number AND d.publication = r.publication
    )
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair AS other
        WHERE other.repo = r.repo AND other.branch = r.branch AND other.state = 'active' AND other.rowid != r.rowid
    );

-- name: replace-legacy-conflict-decision!
UPDATE pr_repair_decision SET watch_id = :watch_id, requires_standing_target = :requires_standing_target,
    policy_revision = :policy_revision, facts = :facts, decision = :decision
WHERE repo = :repo AND publication = :publication
    AND (json_extract(facts, '$.conflict_selection.kind') IS NULL
        OR json_extract(facts, '$.conflict_selection.kind') = 'review_repair_v1');

-- name: pending-review-routes
SELECT * FROM pr_repair_decision
WHERE repo = :repo AND watch_id = :watch_id AND (NOT requires_standing_target OR :trigger_bound)
    AND json_extract(decision, '$.action') = 'pending_validation'
ORDER BY created_at, publication;

-- name: finish-pending-review-route!
UPDATE pr_repair_decision SET decision = :decision, facts = COALESCE(:recovered_facts, facts)
WHERE repo = :repo AND publication = :publication AND decision = :pending;

-- name: enqueue-pr-repair!
-- A new review after retargeting back can re-arm a superseded snapshot.
-- An approval may replace an earlier change request on the same snapshot
-- with a rebase prompt, but never while the owner is acting on it.
INSERT INTO pr_repair (
    owner_job_id, repo, pr_number, head_sha, branch, base_ref, base_sha, patch_base_sha,
    validated_base_sha, publication, prompt, policy_pin, state
)
VALUES (
    :owner_job_id, :repo, :pr_number, :head_sha, :branch, :base_ref, :base_sha, :patch_base_sha,
    :validated_base_sha, :publication, :prompt, :policy_pin, 'queued'
)
ON CONFLICT (owner_job_id, repo, pr_number, head_sha, branch, base_ref, base_sha) DO UPDATE SET
    publication = excluded.publication, prompt = excluded.prompt, policy_pin = excluded.policy_pin, state = 'queued',
    patch_base_sha = excluded.patch_base_sha, validated_base_sha = excluded.validated_base_sha,
    retry_of = CASE WHEN pr_repair.publication = excluded.publication THEN pr_repair.retry_of END,
    message_key = NULL, started_at = NULL, created_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
WHERE pr_repair.state = 'superseded'
    OR (excluded.publication GLOB 'conflict-rebase:*' AND pr_repair.state IN ('queued', 'settled'));

-- name: repair-at-pickup?
SELECT r.*, d.watch_id, d.requires_standing_target, d.facts, EXISTS (
    SELECT 1 FROM pr_repair_dispatch AS a
    WHERE a.repo = r.repo AND a.pr_number = r.pr_number AND a.publication = r.publication
        AND a.attempt_key = COALESCE(r.retry_of, '')
) AS dispatched
FROM pr_repair AS r JOIN pr_repair_decision AS d ON r.repo = d.repo AND r.publication = d.publication
WHERE r.message_key = :message_key;

-- name: pending-pr-repair-messages
SELECT r.*, d.watch_id, d.requires_standing_target, m.session_id, m.message, m.attachments, m.status
FROM pr_repair AS r
JOIN pr_repair_decision AS d ON r.repo = d.repo AND r.publication = d.publication
JOIN session_message AS m ON r.message_key = m.idempotency_key
WHERE r.state = 'active' AND m.status IN ('queued', 'sending', 'uncertain')
ORDER BY m.rowid;

-- name: outstanding-pr-repairs
SELECT r.*, d.watch_id, d.requires_standing_target FROM pr_repair AS r
JOIN pr_repair_decision AS d ON r.repo = d.repo AND r.publication = d.publication
WHERE r.repo = :repo AND r.state IN ('queued', 'active')
ORDER BY r.created_at, r.pr_number, r.head_sha;

-- name: outstanding-repair-on-head?
SELECT 1 FROM pr_repair WHERE repo = :repo AND pr_number = :pr AND head_sha = :head_sha
    AND state IN ('queued', 'active') LIMIT 1;

-- name: active-repair-on-branch?
-- A delivered or deliverable repair owns its branch even if the target has moved.
SELECT 1 FROM pr_repair WHERE repo = :repo AND branch = :branch AND state = 'active' LIMIT 1;

-- name: outstanding-pr-repairs-for-watch
SELECT r.* FROM pr_repair AS r
JOIN pr_repair_decision AS d ON r.repo = d.repo AND r.publication = d.publication
WHERE r.repo = :repo AND d.watch_id = :watch_id AND r.state IN ('queued', 'active')
    AND (NOT d.requires_standing_target OR :trigger_bound)
ORDER BY r.created_at, r.pr_number, r.head_sha;

-- name: next-pr-repairs
-- The publisher may offer its own repairs. Dependencies from all publishers are observations, not locks.
SELECT r.*, (
    SELECT json_group_array(json_object('pr', parent.pr_number, 'publication', parent.publication))
    FROM pr_repair AS parent
    WHERE parent.owner_job_id = r.owner_job_id AND parent.repo = r.repo AND parent.state = 'queued'
        AND parent.branch = r.base_ref AND parent.pr_number != r.pr_number
        AND NOT EXISTS (
            SELECT 1 FROM pr_repair_circuit AS c
            WHERE c.repo = parent.repo AND c.pr_number = parent.pr_number AND c.consultation_id IS NOT NULL
        )
) AS queued_parents
FROM pr_repair AS r
JOIN pr_repair_decision AS d ON r.repo = d.repo AND r.publication = d.publication
WHERE r.repo = :repo AND d.watch_id = :watch_id AND r.state = 'queued'
    AND (NOT d.requires_standing_target OR :trigger_bound)
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair_circuit AS c
        WHERE c.repo = r.repo AND c.pr_number = r.pr_number AND c.consultation_id IS NOT NULL
    )
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair AS active
        WHERE active.owner_job_id = r.owner_job_id AND active.state = 'active'
    )
ORDER BY r.created_at, r.pr_number, r.head_sha;

-- name: activate-pr-repair!
UPDATE pr_repair SET state = 'active', message_key = :message_key,
    started_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
WHERE owner_job_id = :owner_job_id AND repo = :repo AND pr_number = :pr_number AND head_sha = :head_sha
    AND branch = :branch AND base_ref = :base_ref AND base_sha = :base_sha AND publication = :publication
    AND state = 'queued'
    AND EXISTS (
        SELECT 1 FROM pr_repair_decision AS d
        WHERE d.repo = :repo AND d.publication = :publication AND d.watch_id = :watch_id
            AND (NOT d.requires_standing_target OR :trigger_bound)
    )
    AND policy_pin IS :policy_pin AND retry_of IS :retry_of AND prompt = :prompt
    AND validated_base_sha = :validated_base_sha
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair_circuit AS c
        WHERE c.repo = :repo AND c.pr_number = :pr_number AND c.consultation_id IS NOT NULL
    )
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair AS running WHERE running.owner_job_id = :owner_job_id AND running.state = 'active'
    );

-- name: pr-repair-attempted-receiver?
-- A retry needs a fresh receiver. Use the same evidence at offer and transactional start.
SELECT 1 AS attempted FROM session_message AS m
WHERE :retry_of IS NOT NULL AND m.session_id = :session_id
    AND (m.idempotency_key = :retry_of OR m.idempotency_key IN (
        SELECT d.attempt_key FROM pr_repair_dispatch AS d
        WHERE d.repo = :repo AND d.pr_number = :pr_number AND d.publication = :publication
    ))
LIMIT 1;

-- name: settle-blocked-pr-repair!
UPDATE pr_repair SET state = 'settled', updated_at = CURRENT_TIMESTAMP
WHERE owner_job_id = :owner_job_id AND repo = :repo AND pr_number = :pr_number AND head_sha = :head_sha
    AND branch = :branch AND base_ref = :base_ref AND base_sha = :base_sha AND publication = :publication
    AND state = 'queued' AND policy_pin IS :policy_pin AND retry_of = :retry_of
    AND validated_base_sha = :validated_base_sha
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair_circuit AS c
        WHERE c.repo = :repo AND c.pr_number = :pr_number AND c.consultation_id IS NOT NULL
    );

-- name: validate-pr-repair-base!
UPDATE pr_repair SET validated_base_sha = :validated_base_sha, updated_at = CURRENT_TIMESTAMP
WHERE owner_job_id = :owner_job_id AND repo = :repo AND pr_number = :pr_number AND head_sha = :head_sha
    AND branch = :branch AND base_ref = :base_ref AND base_sha = :base_sha AND publication = :publication
    AND state IN ('queued', 'active') AND message_key IS :message_key;

-- name: requeue-undelivered-conversation-repairs!
-- Closing a chat rejects its queued outbox messages, but not the repairs that produced them.
UPDATE pr_repair SET state = 'queued', message_key = NULL, started_at = NULL, updated_at = CURRENT_TIMESTAMP
WHERE owner_job_id = :job_id AND state = 'active' AND message_key IN (
    SELECT m.idempotency_key FROM session_message AS m
    JOIN agent_session AS s ON s.id = m.session_id
    WHERE s.job_id = :job_id AND m.status = 'queued'
);

-- name: requeue-undelivered-pr-repair!
UPDATE pr_repair SET state = 'queued', message_key = NULL, started_at = NULL, updated_at = CURRENT_TIMESTAMP
WHERE state = 'active' AND message_key = :message_key
    AND EXISTS (
        SELECT 1 FROM session_message WHERE idempotency_key = :message_key AND status = 'queued'
    )
    AND NOT EXISTS (
        SELECT 1 FROM pr_repair_dispatch AS a
        WHERE a.repo = pr_repair.repo AND a.pr_number = pr_repair.pr_number AND a.publication = pr_repair.publication
            AND a.attempt_key = COALESCE(pr_repair.retry_of, '')
    );

-- name: retry-refused-pr-repair!
UPDATE pr_repair SET
    state = 'queued', retry_of = message_key, message_key = NULL, started_at = NULL, updated_at = CURRENT_TIMESTAMP
WHERE state = 'active' AND message_key = :message_key;

-- name: remember-pr-repair-refusal!
UPDATE pr_repair SET retry_of = message_key
WHERE state = 'superseded' AND message_key = :message_key;

-- name: retire-pr-repair!
UPDATE pr_repair SET state = :state, updated_at = CURRENT_TIMESTAMP
WHERE owner_job_id = :owner_job_id AND repo = :repo AND pr_number = :pr_number AND head_sha = :head_sha
    AND branch = :branch AND base_ref = :base_ref AND base_sha = :base_sha AND publication = :publication
    AND state IN ('queued', 'active') AND message_key IS :message_key;

-- name: reject-undelivered-pr-repair!
UPDATE session_message SET status = 'rejected'
WHERE idempotency_key = :message_key AND status IN ('queued', 'sending', 'uncertain');

-- name: repair-message-turn-settled?
SELECT 1 AS settled FROM event AS input
JOIN event AS turn ON turn.session_id = input.session_id AND turn.seq > input.seq AND turn.kind = 'agent_settled'
WHERE input.session_id = :session_id AND input.kind = 'owner_message'
    AND json_extract(input.body, '$.command_id') = :message_key
LIMIT 1;
