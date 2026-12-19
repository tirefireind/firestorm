-- name: migration-ingress-event#
CREATE TABLE ingress_event (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    project TEXT NOT NULL,
    forge TEXT NOT NULL,
    source TEXT NOT NULL,
    manifest_id TEXT NOT NULL,
    received_at TEXT NOT NULL,
    payload BLOB NOT NULL,
    completed_at TEXT,
    result_json TEXT,
    failure TEXT,
    CHECK (
        (completed_at IS NULL AND result_json IS NULL AND failure IS NULL)
        OR (completed_at IS NOT NULL AND (result_json IS NULL) <> (failure IS NULL))
    )
);

CREATE INDEX ingress_event_by_source ON ingress_event (project, forge, source, id);
CREATE INDEX ingress_event_pending ON ingress_event (id) WHERE completed_at IS NULL;

-- name: migration-ingress-event-headers#
ALTER TABLE ingress_event ADD COLUMN headers_json TEXT NOT NULL DEFAULT '{}';

-- name: record-ingress-event<!
INSERT INTO ingress_event (project, forge, source, manifest_id, received_at, payload, headers_json)
VALUES (:project, :forge, :source, :manifest_id, :received_at, :payload, :headers_json);

-- name: ingress-events-after
SELECT * FROM ingress_event
WHERE project = :project AND forge = :forge AND source = :source AND id > :after_id
ORDER BY id
LIMIT :batch_size;

-- name: pending-ingress-events
SELECT * FROM ingress_event
WHERE completed_at IS NULL
ORDER BY id
LIMIT :batch_size;

-- name: complete-ingress-event!
UPDATE ingress_event SET completed_at = :completed_at, result_json = :result_json, failure = :failure
WHERE id = :id AND completed_at IS NULL;
