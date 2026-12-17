-- Directions are advisory records, scoped by both forge and repository. Content and
-- anchors are immutable; terminal transitions retain the evidence for inspection.
-- name: migration_0010_directions#
CREATE TABLE direction (
    id INTEGER PRIMARY KEY,
    forge TEXT NOT NULL,
    project TEXT NOT NULL,
    role TEXT NOT NULL,
    topic TEXT NOT NULL,
    body TEXT NOT NULL,
    verified_at TEXT NOT NULL,
    anchor_path TEXT NOT NULL,
    anchor_symbol TEXT,
    state TEXT NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'expired', 'rejected')),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    retired_at TEXT,
    expired_at_sha TEXT,
    rejected_because TEXT,
    reconsider_if TEXT,
    CHECK ((state = 'active') = (retired_at IS NULL)),
    CHECK ((state = 'expired') = (expired_at_sha IS NOT NULL)),
    CHECK ((state = 'rejected') = (rejected_because IS NOT NULL)),
    CHECK (state = 'rejected' OR reconsider_if IS NULL)
);
CREATE INDEX direction_by_scope ON direction (forge, project, role, topic, state, id);

CREATE VIRTUAL TABLE direction_fts USING fts5(body, content='direction', content_rowid='id');
CREATE TRIGGER direction_fts_insert AFTER INSERT ON direction BEGIN
    INSERT INTO direction_fts (rowid, body) VALUES (NEW.id, NEW.body);
END;

-- name: migration_0011_direction_capture#
CREATE TABLE direction_capture (
    forge TEXT NOT NULL,
    project TEXT NOT NULL,
    request_id TEXT NOT NULL,
    source_kind TEXT NOT NULL CHECK (source_kind IN ('consultation', 'correction', 'recurring_note')),
    source_ref TEXT NOT NULL,
    source_revision INTEGER,
    fingerprint TEXT NOT NULL,
    direction_id INTEGER NOT NULL UNIQUE REFERENCES direction (id),
    PRIMARY KEY (forge, project, request_id)
);

-- name: direction-capture-by-request?
SELECT * FROM direction_capture WHERE forge = :forge AND project = :project AND request_id = :request_id;

-- name: insert-direction-capture!
INSERT INTO direction_capture (forge, project, request_id, source_kind, source_ref, source_revision, fingerprint, direction_id)
VALUES (:forge, :project, :request_id, :source_kind, :source_ref, :source_revision, :fingerprint, :direction_id);

-- name: project-has-recallable-directions?
SELECT 1 AS found FROM direction WHERE forge = :forge AND project = :project AND state IN ('active', 'rejected')
LIMIT 1;  -- noqa: AM09

-- name: resolved-direction-consultation?
SELECT c.job_id FROM consultation AS c
INNER JOIN job AS j ON c.job_id = j.id
LEFT JOIN conversation AS conv ON j.id = conv.job_id
WHERE c.id = :source_ref AND c.revision = :source_revision AND c.state IN ('resolved', 'applied')
    AND COALESCE(j.project, conv.project) = :project AND rtrim(COALESCE(j.project_forge, conv.forge), '/') = :forge
    AND EXISTS (
        SELECT 1 FROM consultation_message AS m
        LEFT JOIN reply AS r ON m.idempotency_key = r.idempotency_key AND c.id = r.consultation_id
        WHERE m.consultation_id = c.id AND m.revision = c.revision AND m.role = 'owner'
            AND (m.kind = 'option' OR (m.kind = 'reply' AND r.status = 'accepted'))
    );

-- name: delivered-direction-correction?
SELECT s.job_id FROM event AS e
INNER JOIN session_message AS m ON e.session_id = m.session_id AND json_extract(e.body, '$.command_id') = m.idempotency_key
INNER JOIN agent_session AS s ON m.session_id = s.id
INNER JOIN job AS j ON s.job_id = j.id
LEFT JOIN conversation AS conv ON j.id = conv.job_id
WHERE e.seq = :event_seq AND e.kind = 'owner_message' AND m.status = 'accepted' AND trim(m.message) != ''
    AND m.idempotency_key NOT LIKE 'review-repair:%'
    AND COALESCE(j.project, conv.project) = :project AND rtrim(COALESCE(j.project_forge, conv.forge), '/') = :forge;

-- name: insert-direction<!
INSERT INTO direction (forge, project, role, topic, body, verified_at, anchor_path, anchor_symbol)
VALUES (:forge, :project, :role, :topic, :body, :verified_at, :anchor_path, :anchor_symbol);

-- name: direction-by-id?
SELECT * FROM direction WHERE forge = :forge AND project = :project AND id = :id;

-- name: active-directions
SELECT * FROM direction
WHERE forge = :forge AND project = :project AND role = :role AND topic = :topic AND state = 'active'
ORDER BY id DESC;

-- name: active-project-directions
SELECT * FROM direction WHERE forge = :forge AND project = :project AND state = 'active'
ORDER BY id DESC;

-- name: match-directions
SELECT d.* FROM direction_fts
JOIN direction AS d ON d.id = direction_fts.rowid
WHERE d.forge = :forge AND d.project = :project AND d.role = :role AND d.topic = :topic
    AND d.state = :state AND direction_fts MATCH :phrase
ORDER BY d.id DESC;

-- name: expire-direction!
UPDATE direction SET state = 'expired', expired_at_sha = :commit_sha, retired_at = CURRENT_TIMESTAMP
WHERE forge = :forge AND project = :project AND id = :id AND state = 'active';

-- name: reject-direction!
UPDATE direction SET state = 'rejected', rejected_because = :rejected_because,
    reconsider_if = :reconsider_if, retired_at = CURRENT_TIMESTAMP
WHERE forge = :forge AND project = :project AND id = :id AND state = 'active';

-- name: direction-graveyard
SELECT * FROM direction
WHERE forge = :forge AND project = :project AND role = :role AND topic = :topic AND state = 'rejected'
ORDER BY id DESC;
