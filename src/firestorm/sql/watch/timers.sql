-- name: migration_0040_timer_sources#
CREATE TABLE timer_checkpoint (
    scope TEXT NOT NULL,
    source_name TEXT NOT NULL,
    every_seconds INTEGER NOT NULL,
    through_tick INTEGER NOT NULL,
    PRIMARY KEY (scope, source_name)
);

CREATE TABLE timer_receipt (
    scope TEXT NOT NULL,
    source_name TEXT NOT NULL,
    tick INTEGER NOT NULL,
    observed_at TEXT NOT NULL,
    manifest_id TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    PRIMARY KEY (scope, source_name, tick)
);

-- name: timer-checkpoint?
SELECT every_seconds, through_tick
FROM timer_checkpoint
WHERE scope = :scope AND source_name = :source_name;

-- name: save-timer-checkpoint!
INSERT INTO timer_checkpoint (scope, source_name, every_seconds, through_tick)
VALUES (:scope, :source_name, :every_seconds, :through_tick)
ON CONFLICT (scope, source_name) DO UPDATE SET
    every_seconds = excluded.every_seconds,
    through_tick = excluded.through_tick;

-- name: insert-timer-receipt!
INSERT INTO timer_receipt (scope, source_name, tick, observed_at, manifest_id, payload_json, result_json)
VALUES (:scope, :source_name, :tick, :observed_at, :manifest_id, :payload_json, :result_json);

-- name: timer-receipts
SELECT tick, observed_at, manifest_id, payload_json, result_json
FROM timer_receipt
WHERE scope = :scope AND source_name = :source_name AND (:after_tick IS NULL OR tick > :after_tick)
ORDER BY tick
LIMIT :limit;
