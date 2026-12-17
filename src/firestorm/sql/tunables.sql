-- Runtime-only overrides, independent of the applied Stormfile and its revisions.

-- name: migration_tunable_override#
CREATE TABLE IF NOT EXISTS tunable_override (
    target_id TEXT NOT NULL REFERENCES job (id) ON DELETE CASCADE,
    param_name TEXT NOT NULL,
    value_json TEXT NOT NULL,
    updated_by TEXT NOT NULL,
    reason TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT,
    PRIMARY KEY (target_id, param_name)
);

-- name: active-tunable-overrides
SELECT
    param_name,
    value_json,
    updated_by,
    reason,
    updated_at,
    expires_at
FROM tunable_override
WHERE target_id = :target_id AND (expires_at IS NULL OR expires_at > :at)
ORDER BY param_name;

-- name: upsert-tunable-override!
INSERT INTO tunable_override (target_id, param_name, value_json, updated_by, reason, updated_at, expires_at)
VALUES (:target_id, :param_name, :value_json, :updated_by, :reason, :updated_at, :expires_at)
ON CONFLICT (target_id, param_name) DO UPDATE SET
    value_json = excluded.value_json,
    updated_by = excluded.updated_by,
    reason = excluded.reason,
    updated_at = excluded.updated_at,
    expires_at = excluded.expires_at;

-- name: delete-tunable-override!
DELETE FROM tunable_override
WHERE target_id = :target_id AND param_name = :param_name;
