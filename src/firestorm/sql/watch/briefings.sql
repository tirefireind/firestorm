-- name: migration_0050_pr_head_observation#
CREATE TABLE pr_head_observation (
    repo_key TEXT NOT NULL,
    pr INTEGER NOT NULL,
    head_sha TEXT NOT NULL,
    head_repo TEXT NOT NULL,
    head_ref TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    generation INTEGER NOT NULL,
    PRIMARY KEY (repo_key, pr)
);

-- name: briefing-observed-head?
SELECT head_sha, head_repo, head_ref, base_ref, generation FROM pr_head_observation
WHERE repo_key = :repo_key AND pr = :pr;

-- name: set-briefing-observed-head!
INSERT INTO pr_head_observation (repo_key, pr, head_sha, head_repo, head_ref, base_ref, generation)
VALUES (:repo_key, :pr, :head_sha, :head_repo, :head_ref, :base_ref, :generation)
ON CONFLICT (repo_key, pr) DO UPDATE SET
    head_sha = excluded.head_sha, head_repo = excluded.head_repo, head_ref = excluded.head_ref,
    base_ref = excluded.base_ref, generation = excluded.generation;

-- name: briefing-action-tip?
SELECT COALESCE(MAX(id), 0) AS tip FROM pr_feed_fact;

-- name: briefing-actions
SELECT id, source, pr, detail FROM pr_feed_fact
WHERE id > :after AND id <= :through
AND (
    (source = 'pr_action_required' AND json_type(detail, '$.action_required') = 'true'
        AND json_extract(detail, '$.outcome') = 'blocked'
        AND json_extract(detail, '$.reason.code') IN ('no_recorded_owner', 'no_eligible_owner', 'stack_guard'))
    OR (:include_pushes AND source = 'pr_head_changed' AND json_extract(detail, '$.outcome') = 'head_changed')
)
AND json_type(detail, '$.repo') = 'text'
AND json_type(detail, '$.forge') = 'text'
AND json_type(detail, '$.base_ref') = 'text'
AND (:project IS NULL OR COALESCE(json_extract(detail, '$.project'), json_extract(detail, '$.repo')) = :project)
AND (:pr IS NULL OR pr = :pr)
AND (:repo IS NULL OR json_extract(detail, '$.repo') = :repo)
AND (:base_ref IS NULL OR json_extract(detail, '$.base_ref') = :base_ref)
AND (:forge IS NULL OR json_extract(detail, '$.forge') = :forge)
ORDER BY id LIMIT :limit;

-- name: briefing-routine-tip?
SELECT COALESCE(MAX(seq), 0) AS tip FROM pr_routine_event;

-- name: briefing-routine-prs
-- Group before limiting so any number of transitions on one PR occupy only one row.
WITH ranked AS (
    SELECT seq, id, pr, source, detail,
        ROW_NUMBER() OVER (PARTITION BY repo_key, pr ORDER BY seq DESC) AS rank
    FROM pr_routine_event
    WHERE seq > :after AND seq <= :through
    AND (:pr IS NULL OR pr = :pr)
    AND (:base_ref IS NULL OR json_extract(detail, '$.base_ref') = :base_ref)
    AND (:project IS NULL OR COALESCE(json_extract(detail, '$.project') = :project,
         substr(repo_key, -length(:project) - 1) = '/' || :project))
    AND (:repo IS NULL OR substr(repo_key, -length(:repo) - 1) = '/' || :repo)
    AND (:forge IS NULL OR (substr(repo_key, 1, length(:forge) + 1) = :forge || '/'
         AND substr(repo_key, length(:forge) + 2) NOT GLOB '*/*/*'))
)
SELECT id, pr, source, detail FROM ranked WHERE rank = 1
ORDER BY seq DESC LIMIT :limit;
