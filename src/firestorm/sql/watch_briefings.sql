-- name: migration_0023_watch_briefing_merge_scope#
CREATE INDEX watch_briefing_merge_scope ON topic_event (project, event_key, id DESC)
WHERE kind = 'pr_merged' AND pr_detail IS NOT NULL;

-- name: migration_0024_watch_briefing_merge_confirmation#
CREATE VIEW briefing_verified_merge AS
SELECT id, forge, project, event_key, CAST(event_key AS INTEGER) AS pr, pr_detail AS detail
FROM topic_event
WHERE kind = 'pr_merged' AND pr_detail IS NOT NULL
AND json_extract(pr_detail, '$.outcome') = 'merged'
AND json_type(pr_detail, '$.merge_commit_sha') = 'text'
AND length(json_extract(pr_detail, '$.merge_commit_sha')) IN (40, 64)
AND json_extract(pr_detail, '$.merge_commit_sha') NOT GLOB '*[^0-9a-fA-F]*'
AND trim(json_extract(pr_detail, '$.merge_commit_sha'), '0') != '';

-- A branch-wide cursor must follow confirmation order, not topic insertion
-- order: an acknowledged merge can acquire its exact SHA after later merges.
-- No backfill: a new progress watch reports only confirmations after arming.
CREATE TABLE briefing_merge_confirmed (
    seq INTEGER PRIMARY KEY,
    topic_id INTEGER NOT NULL UNIQUE REFERENCES topic_event(id)
);
CREATE TRIGGER briefing_on_merge_insert AFTER INSERT ON topic_event
WHEN NEW.kind = 'pr_merged'
BEGIN
    INSERT INTO briefing_merge_confirmed (topic_id)
    SELECT id FROM briefing_verified_merge WHERE id = NEW.id;
END;
CREATE TRIGGER briefing_on_merge_complete AFTER UPDATE OF pr_detail ON topic_event
WHEN NEW.kind = 'pr_merged'
BEGIN
    INSERT OR IGNORE INTO briefing_merge_confirmed (topic_id)
    SELECT id FROM briefing_verified_merge WHERE id = NEW.id;
END;

-- A merge watch is exact and one-shot. Its initial cursor covers only a
-- *verified* merge of this PR: a topic row can acquire its merge SHA later.
-- name: briefing-merge?
SELECT id, forge, project, pr, detail FROM briefing_verified_merge
WHERE project = :project AND event_key = CAST(:pr AS TEXT)
AND (:forge IS NULL OR forge = :forge)
AND json_extract(detail, '$.repo') = :repo AND json_extract(detail, '$.base_ref') = :base_ref
AND (:after IS NULL OR id > :after)
ORDER BY id DESC LIMIT 1;

-- name: briefing-merge-tip?
SELECT COALESCE(MAX(seq), 0) AS tip FROM briefing_merge_confirmed;

-- name: briefing-new-merges
SELECT c.seq, m.id, m.project, m.pr, m.detail
FROM briefing_merge_confirmed AS c JOIN briefing_verified_merge AS m ON m.id = c.topic_id
WHERE c.seq > :after AND c.seq <= :through AND m.project = :project
AND (:pr IS NULL OR m.event_key = CAST(:pr AS TEXT))
AND (:forge IS NULL OR m.forge = :forge)
AND json_extract(m.detail, '$.repo') = :repo AND json_extract(m.detail, '$.base_ref') = :base_ref
ORDER BY c.seq LIMIT :limit;

-- name: briefing-circuit-tip?
SELECT COALESCE(MAX(seq), 0) AS tip FROM event;

-- name: briefing-circuits
SELECT
    e.seq AS id, e.kind AS source, CAST(json_extract(e.body, '$.pr') AS INTEGER) AS pr,
    json_set(e.body, '$.repo', json_extract(e.body, '$.project')) AS detail
FROM event AS e
WHERE e.kind = 'review_repair_circuit_open' AND e.seq > :after AND e.seq <= :through
AND json_type(e.body, '$.action_required') = 'true'
AND json_extract(e.body, '$.reason.code') = 'circuit_open'
AND json_type(e.body, '$.pr') = 'integer'
AND json_type(e.body, '$.project') = 'text'
AND json_type(e.body, '$.forge') = 'text'
AND json_type(e.body, '$.base_ref') = 'text'
AND (:project IS NULL OR json_extract(e.body, '$.project') = :project)
AND (:pr IS NULL OR json_extract(e.body, '$.pr') = :pr)
AND (:repo IS NULL OR json_extract(e.body, '$.project') = :repo)
AND (:base_ref IS NULL OR json_extract(e.body, '$.base_ref') = :base_ref)
AND (:forge IS NULL OR json_extract(e.body, '$.forge') = :forge)
ORDER BY e.seq LIMIT :limit;
