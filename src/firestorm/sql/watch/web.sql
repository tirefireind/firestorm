-- Web-state half of a watch: what an agent or an outside caller handed to Firestorm.
-- name: migration_0001_watch_web#
CREATE TABLE pr_review_submission (
    command_id TEXT PRIMARY KEY,
    activation_id TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    verdict TEXT NOT NULL,
    body TEXT NOT NULL,
    summary TEXT NOT NULL,
    checks TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE watch_trigger (
    id TEXT PRIMARY KEY,
    watch_id TEXT NOT NULL,
    source TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    consumed_at TEXT
);
CREATE INDEX watch_trigger_pending ON watch_trigger (watch_id)
WHERE consumed_at IS NULL;

-- name: migration_0002_watch_trigger_retry#
ALTER TABLE watch_trigger ADD COLUMN retry TEXT NOT NULL DEFAULT '[]';

-- name: migration_0003_pr_review_ci_unrelated#
ALTER TABLE pr_review_submission ADD COLUMN ci_unrelated TEXT NOT NULL DEFAULT '[]';

-- name: migration_0004_repair_submission#
-- What a mender says became of the flake span it was given. The watch checks a claimed
-- pull request against the forge before it believes it.
CREATE TABLE repair_submission (
    command_id TEXT PRIMARY KEY,
    activation_id TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL,
    span INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    pr INTEGER,
    summary TEXT NOT NULL,
    root_cause TEXT NOT NULL,
    evidence TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- name: migration_0005_instance_bundle#
-- The instance policy's revisions: what the dispatcher runs at once, and in what order.
CREATE TABLE instance_bundle (
    revision INTEGER PRIMARY KEY,
    source TEXT NOT NULL,
    note TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- name: migration_0006_supervisor_command#
-- What a supervisor's head asked for, in the order it asked: written by the console when
-- the agent calls a tool, taken and carried out by the dispatcher on its next tick.
CREATE TABLE supervisor_command (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    "action" TEXT NOT NULL,
    payload TEXT NOT NULL,
    payload_hash TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    taken_at TEXT
);
CREATE INDEX supervisor_command_pending ON supervisor_command (job_id)
WHERE taken_at IS NULL;

-- name: migration_0007_supervisor_reservation#
CREATE TABLE supervisor_assignment_reservation (
    command_id TEXT PRIMARY KEY REFERENCES supervisor_command (id)
);

-- name: supervisor-assignment-reservations
SELECT
    id,
    action,
    payload
FROM supervisor_command
WHERE
    job_id = :job_id AND action IN ('spawn_task', 'spawn_supervisor')
    AND (taken_at IS NULL OR id IN (SELECT command_id FROM supervisor_assignment_reservation));

-- name: reserve-taken-assignment!
INSERT INTO supervisor_assignment_reservation (command_id)
SELECT id FROM supervisor_command
WHERE id = :id AND action IN ('spawn_task', 'spawn_supervisor');

-- name: settle-supervisor-command!
DELETE FROM supervisor_assignment_reservation
WHERE command_id = :id;

-- name: recover-supervisor-reservations!
DELETE FROM supervisor_assignment_reservation
WHERE command_id IN (
    SELECT id FROM supervisor_command
    WHERE job_id = :job_id
);

-- name: supervisor-command?
SELECT * FROM supervisor_command
WHERE id = :id;

-- name: insert-supervisor-command!
INSERT INTO supervisor_command (id, job_id, activation_id, action, payload, payload_hash)
VALUES (:id, :job_id, :activation_id, :action, :payload, :payload_hash);

-- name: pending-supervisor-commands
SELECT * FROM supervisor_command
WHERE job_id = :job_id AND taken_at IS NULL
ORDER BY rowid;

-- name: take-supervisor-command!
UPDATE supervisor_command SET taken_at = CURRENT_TIMESTAMP
WHERE id = :id AND taken_at IS NULL;

-- name: instance-bundle?
SELECT * FROM instance_bundle
WHERE revision = (SELECT MAX(latest.revision) FROM instance_bundle AS latest);

-- name: instance-bundle-at?
SELECT * FROM instance_bundle
WHERE revision = :revision;

-- name: instance-bundle-history
SELECT * FROM instance_bundle
WHERE (:before IS NULL OR revision < :before)
ORDER BY revision DESC LIMIT :limit;

-- name: insert-instance-bundle!
INSERT INTO instance_bundle (revision, source, note) VALUES (:revision, :source, :note);

-- name: repair-by-command?
SELECT * FROM repair_submission
WHERE command_id = :command_id;

-- name: repair-for-activation?
SELECT * FROM repair_submission
WHERE activation_id = :activation_id;

-- name: insert-repair!
INSERT INTO repair_submission (
    command_id, activation_id, job_id, span, outcome, pr, summary, root_cause, evidence, payload_hash
)
VALUES (:command_id, :activation_id, :job_id, :span, :outcome, :pr, :summary, :root_cause, :evidence, :payload_hash);

-- name: pr-review-by-command?
SELECT * FROM pr_review_submission
WHERE command_id = :command_id;

-- name: pr-review-for-activation?
SELECT * FROM pr_review_submission
WHERE activation_id = :activation_id;

-- name: insert-pr-review!
INSERT INTO pr_review_submission (
    command_id, activation_id, job_id, pr, head_sha, verdict, body, summary, checks, ci_unrelated, payload_hash, report
)
VALUES (
    :command_id,
    :activation_id,
    :job_id,
    :pr,
    :head_sha,
    :verdict,
    :body,
    :summary,
    :checks,
    :ci_unrelated,
    :payload_hash,
    :report
);

-- name: pending-watch-triggers
SELECT * FROM watch_trigger
WHERE watch_id = :watch_id AND consumed_at IS NULL
ORDER BY created_at, id;

-- name: insert-watch-trigger!
INSERT INTO watch_trigger (id, watch_id, source, reason, retry) VALUES (:id, :watch_id, :source, :reason, :retry);

-- name: consume-watch-trigger!
UPDATE watch_trigger SET consumed_at = CURRENT_TIMESTAMP
WHERE id = :id AND consumed_at IS NULL;

-- name: migration_0008_storm_configuration#
CREATE TABLE storm_configuration (
    job_id TEXT PRIMARY KEY REFERENCES job (id),
    revision INTEGER NOT NULL DEFAULT 1,
    source_name TEXT NOT NULL,
    kind TEXT NOT NULL,
    options TEXT NOT NULL,
    defaults TEXT NOT NULL,
    note TEXT NOT NULL
);

-- name: storm-configuration?
SELECT
    revision,
    source_name,
    kind,
    options,
    defaults
FROM storm_configuration
WHERE job_id = :job_id;

-- name: import-storm-configuration!
INSERT INTO storm_configuration (job_id, source_name, kind, options, defaults, note)
VALUES (:job_id, :source_name, :kind, :options, :defaults, 'Imported storm settings')
ON CONFLICT (job_id) DO NOTHING;

-- name: revise-storm-configuration!
UPDATE storm_configuration SET options = :options, revision = revision + 1, note = :note
WHERE job_id = :job_id AND revision = :expected_revision;

-- name: migration_0009_prime_duty_commands#
CREATE INDEX supervisor_command_by_time ON supervisor_command (job_id, created_at);

-- name: prime-duty-commands
SELECT
    created_at,
    activation_id,
    action,
    json_extract(payload, '$.grade') AS grade
FROM supervisor_command
WHERE job_id = :job_id AND created_at >= :since AND created_at < :until
ORDER BY created_at;

-- name: oplog-grade-commands
SELECT
    id,
    job_id,
    activation_id,
    payload,
    created_at
FROM supervisor_command
WHERE action = 'grade_turn' AND created_at >= :since
ORDER BY created_at;

-- name: oplog-repair-submissions
SELECT
    activation_id,
    outcome,
    summary,
    root_cause
FROM repair_submission;

-- name: migration_0010_pr_review_report#
ALTER TABLE pr_review_submission ADD COLUMN report TEXT;
