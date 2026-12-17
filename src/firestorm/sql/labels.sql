-- Labels are operator annotations, not part of a subject's lifecycle. References can
-- name subjects outside the local database and annotations retain their snapshots.
-- name: migration_session_label#
CREATE TABLE session_label (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id TEXT,
    job_id TEXT,
    subject_kind TEXT NOT NULL,
    subject_ref TEXT NOT NULL,
    namespace TEXT NOT NULL,
    label TEXT NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}',
    labeled_by TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX session_label_by_session ON session_label (session_id, namespace);
CREATE INDEX session_label_by_subject ON session_label (subject_kind, subject_ref, namespace);
CREATE INDEX session_label_by_namespace ON session_label (namespace, label);

-- name: insert-label<!
INSERT INTO session_label (session_id, job_id, subject_kind, subject_ref, namespace, label, note, metadata_json, labeled_by)
VALUES (:session_id, :job_id, :subject_kind, :subject_ref, :namespace, :label, :note, :metadata_json, :labeled_by);

-- name: label-by-id?
SELECT * FROM session_label WHERE id = :id;

-- name: list-labels
SELECT * FROM session_label
WHERE (:session_id IS NULL OR session_id = :session_id)
    AND (:job_id IS NULL OR job_id = :job_id)
    AND (:subject_kind IS NULL OR subject_kind = :subject_kind)
    AND (:subject_ref IS NULL OR subject_ref = :subject_ref)
    AND (:namespace IS NULL OR namespace = :namespace)
    AND (:label IS NULL OR label = :label)
ORDER BY id DESC;

-- name: delete-label!
DELETE FROM session_label WHERE id = :id;
