-- The last completed sample supplies the cadence and hysteresis baseline across dispatcher restarts.
-- name: migration_tuner_cycle#
CREATE TABLE IF NOT EXISTS tuner_cycle (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    sampled_at INTEGER NOT NULL,
    policy_revision INTEGER NOT NULL,
    observations TEXT NOT NULL
);

-- Append-only advisory output. Nothing consuming the scheduler's settings reads this table.
-- name: migration_tuner_proposal#
CREATE TABLE IF NOT EXISTS tuner_proposal (
    id INTEGER PRIMARY KEY,
    target_id TEXT NOT NULL,
    param_name TEXT NOT NULL,
    sampled_at INTEGER NOT NULL,
    policy_revision INTEGER NOT NULL,
    before_value INTEGER NOT NULL,
    proposed_value INTEGER NOT NULL CHECK (proposed_value <> before_value),
    rollback_of INTEGER REFERENCES tuner_proposal (id),
    reason TEXT NOT NULL,
    evidence TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS tuner_proposal_target ON tuner_proposal (target_id, param_name, id DESC);

-- name: last-tuner-cycle?
SELECT sampled_at, policy_revision, observations FROM tuner_cycle WHERE id = 1;

-- name: put-tuner-cycle!
INSERT INTO tuner_cycle (id, sampled_at, policy_revision, observations)
VALUES (1, :sampled_at, :policy_revision, :observations)
ON CONFLICT (id) DO UPDATE SET
    sampled_at = excluded.sampled_at,
    policy_revision = excluded.policy_revision,
    observations = excluded.observations;

-- name: last-tuner-proposal?
SELECT * FROM tuner_proposal
WHERE target_id = :target_id AND param_name = :param_name
ORDER BY id DESC LIMIT 1;

-- name: insert-tuner-proposal!
INSERT INTO tuner_proposal
    (target_id, param_name, sampled_at, policy_revision, before_value, proposed_value, rollback_of, reason, evidence)
VALUES
    (:target_id, :param_name, :sampled_at, :policy_revision, :before_value, :proposed_value, :rollback_of, :reason, :evidence);
