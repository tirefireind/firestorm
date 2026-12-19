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

-- name: reserve-taken-supervisor-command!
-- The table's historical name comes from capacity accounting. Reserve every
-- claimed command until its effects settle, but count only assignments above.
INSERT INTO supervisor_assignment_reservation (command_id) VALUES (:id);

-- name: has-claimed-supervisor-command?
SELECT 1 AS found
FROM supervisor_assignment_reservation AS r
JOIN supervisor_command AS c ON c.id = r.command_id
WHERE c.job_id = :job_id
LIMIT 1;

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

-- name: pr-ci-unrelated-at-head
SELECT DISTINCT job_id, ci_unrelated
FROM pr_review_submission
WHERE pr = :pr AND head_sha = :head_sha AND ci_unrelated != '[]';

-- name: historical-blocking-reviews
SELECT command_id, activation_id, job_id, pr, head_sha, summary, created_at
FROM pr_review_submission
WHERE verdict = 'request_changes'
    AND (:job_id IS NULL OR job_id = :job_id)
    AND (:pr IS NULL OR pr = :pr)
ORDER BY created_at DESC, command_id DESC
LIMIT :limit;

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

-- name: watch-jobs-with-pending-triggers
SELECT DISTINCT watch_id FROM watch_trigger WHERE consumed_at IS NULL;

-- name: pending-watch-trigger-ids
SELECT watch_id, id FROM watch_trigger WHERE consumed_at IS NULL;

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

-- name: apex-storms
-- The storms whose head is an apex session: the director's own, which may act on other storms.
SELECT job_id FROM storm_configuration WHERE json_extract(options, '$.apex') = 1;

-- name: legacy-storm-parents
SELECT job_id, json_extract(options, '$.parent') AS parent_job_id
FROM storm_configuration
WHERE json_type(options, '$.parent') = 'text' AND json_extract(options, '$.parent') != '';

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

-- name: feed-watch-web-events
WITH feed AS (
    SELECT
        'trigger:' || id AS id, created_at AS at, watch_id AS job_id, 'trigger' AS kind, 'watch_trigger' AS source,
        source || CASE WHEN reason = '' THEN '' ELSE ' · ' || reason END AS summary,
        NULL AS session_id, NULL AS pr, json_array('trigger', 'trigger:' || watch_id) AS nodes,
        json_object('source', source, 'reason', reason, 'consumed_at', consumed_at, 'retry', json(retry)) AS detail
    FROM watch_trigger
    UNION ALL
    SELECT
        'review-submission:' || command_id, created_at, job_id, 'verdict', 'review_submission',
        'Review submitted · ' || replace(verdict, '_', ' ') || ' · ' || summary,
        activation_id, pr, json_array('critic', 'actor:review', 'pr:' || pr),
        json_object('verdict', verdict, 'revision', head_sha, 'checks', json(checks))
    FROM pr_review_submission
    UNION ALL
    SELECT
        'repair-submission:' || command_id, created_at, job_id, 'verdict', 'repair_submission',
        'Repair reported · ' || replace(outcome, '_', ' ') || ' · ' || summary,
        activation_id, pr, json_array('mender', 'actor:mend', 'span:' || span, 'pr:' || pr),
        json_object('outcome', outcome, 'span', span, 'root_cause', substr(root_cause, 1, 600))
    FROM repair_submission
)
SELECT id, strftime('%Y-%m-%dT%H:%M:%fZ', at) AS at, job_id, kind, source, summary, session_id, pr, detail, nodes
FROM feed
WHERE (:job_id IS NULL OR job_id = :job_id)
AND (:jobs IS NULL OR job_id IN (SELECT value FROM json_each(:jobs)))
AND (:kind IS NULL OR kind = :kind)
AND (:node IS NULL OR EXISTS (SELECT 1 FROM json_each(feed.nodes) WHERE value = :node))
AND (:since IS NULL OR strftime('%Y-%m-%dT%H:%M:%fZ', feed.at) >= :since)
ORDER BY at DESC, id DESC LIMIT :limit;

-- name: feed-trigger-causes
SELECT id, watch_id, source, reason FROM watch_trigger
WHERE id IN (SELECT value FROM json_each(:ids));

-- name: migration_0010_pr_review_report#
ALTER TABLE pr_review_submission ADD COLUMN report TEXT;

-- name: migration_0011_pr_ci_unrelated_lookup#
CREATE INDEX pr_ci_unrelated_lookup ON pr_review_submission (pr, head_sha) WHERE ci_unrelated != '[]';
