-- name: migration_0020_topics#
CREATE TABLE topic_event (
    id INTEGER PRIMARY KEY,
    forge TEXT NOT NULL,
    project TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('trunk_advanced', 'pr_merged', 'working_on', 'negative_finding')),
    source_job TEXT NOT NULL,
    event_key TEXT NOT NULL,
    summary TEXT NOT NULL,
    at TEXT NOT NULL,
    UNIQUE (forge, project, kind, source_job, event_key)
);
CREATE INDEX topic_event_recent ON topic_event (forge, project, at DESC, id DESC);

CREATE TABLE topic_ref (
    forge TEXT NOT NULL,
    project TEXT NOT NULL,
    ref TEXT NOT NULL,
    sha TEXT NOT NULL,
    generation INTEGER NOT NULL,
    PRIMARY KEY (forge, project, ref)
);

-- name: migration_0021_pr_merge_feed#
ALTER TABLE topic_event ADD COLUMN pr_detail TEXT;
CREATE INDEX topic_pr_merge_feed ON topic_event (project, at DESC, id DESC)
WHERE kind = 'pr_merged' AND pr_detail IS NOT NULL;

-- Use the same evidence check for reconciliation and delivery. Older writers
-- could store a non-null placeholder; a valid SHA can complete that topic.
-- name: record-pr-merge-topic!
INSERT INTO topic_event (forge, project, kind, source_job, event_key, summary, at, pr_detail)
VALUES (:forge, :project, 'pr_merged', '', :event_key, :summary, :at, :pr_detail)
ON CONFLICT (forge, project, kind, source_job, event_key) DO UPDATE SET
    pr_detail = CASE
        WHEN topic_event.pr_detail IS NULL THEN excluded.pr_detail
        ELSE json_set(topic_event.pr_detail, '$.merge_commit_sha', json_extract(excluded.pr_detail, '$.merge_commit_sha'))
    END
WHERE topic_event.pr_detail IS NULL OR (
    NOT EXISTS (SELECT 1 FROM briefing_verified_merge AS verified WHERE verified.id = topic_event.id)
    AND json_extract(excluded.pr_detail, '$.merge_commit_sha') IS NOT NULL
    AND json_extract(topic_event.pr_detail, '$.head_sha') = json_extract(excluded.pr_detail, '$.head_sha')
    AND json_extract(topic_event.pr_detail, '$.base_ref') = json_extract(excluded.pr_detail, '$.base_ref')
);

-- name: pending-pr-merge-topics
SELECT CAST(event_key AS INTEGER) AS pr FROM topic_event
WHERE forge = :forge AND project = :project AND kind = 'pr_merged' AND pr_detail IS NOT NULL
AND NOT EXISTS (SELECT 1 FROM briefing_verified_merge AS verified WHERE verified.id = topic_event.id);

-- name: feed-pr-merges
SELECT 'pr-merged:' || id AS id, strftime('%Y-%m-%dT%H:%M:%fZ', at) AS at,
    json_extract(pr_detail, '$.watch_id') AS job_id, 'lifecycle' AS kind, kind AS source,
    summary, CAST(event_key AS INTEGER) AS pr, project, pr_detail AS detail,
    json_array('actor:review', 'pr:' || event_key) AS nodes
FROM topic_event
WHERE kind = 'pr_merged' AND pr_detail IS NOT NULL
AND EXISTS (SELECT 1 FROM briefing_verified_merge AS verified WHERE verified.id = topic_event.id)
AND (:kind IS NULL OR :kind = 'lifecycle')
AND (:project IS NULL OR project = :project)
AND (:job_id IS NULL OR json_extract(pr_detail, '$.watch_id') = :job_id)
AND (:jobs IS NULL OR json_extract(pr_detail, '$.watch_id') IN (SELECT value FROM json_each(:jobs)))
AND (:node IS NULL OR :node IN ('actor:review', 'pr:' || event_key))
AND (:since IS NULL OR strftime('%Y-%m-%dT%H:%M:%fZ', at) >= :since)
ORDER BY strftime('%Y-%m-%dT%H:%M:%fZ', at) DESC, 'pr-merged:' || topic_event.id DESC LIMIT :limit;

-- name: insert-topic-event!
INSERT INTO topic_event (forge, project, kind, source_job, event_key, summary, at)
VALUES (:forge, :project, :kind, :source_job, :event_key, :summary, :at)
ON CONFLICT (forge, project, kind, source_job, event_key) DO NOTHING;

-- name: topic-ref?
SELECT * FROM topic_ref WHERE forge = :forge AND project = :project AND ref = :ref;

-- name: set-topic-ref!
INSERT INTO topic_ref (forge, project, ref, sha, generation) VALUES (:forge, :project, :ref, :sha, :generation)
ON CONFLICT (forge, project, ref) DO UPDATE SET sha = excluded.sha, generation = excluded.generation;

-- name: topic-job-scope?
SELECT project_forge AS forge, project FROM job
WHERE id = :job_id AND project_forge != '' AND project != '';

-- name: sibling-topic-events
SELECT topic_event.id, topic_event.forge, topic_event.project, topic_event.kind,
    topic_event.source_job, topic_event.event_key, topic_event.summary, topic_event.at
FROM job
JOIN topic_event ON topic_event.forge = job.project_forge AND topic_event.project = job.project
WHERE job.id = :job_id AND topic_event.at >= :since AND topic_event.source_job != job.id
ORDER BY topic_event.at DESC, topic_event.id DESC LIMIT :limit;
