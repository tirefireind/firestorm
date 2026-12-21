-- Fork provenance belongs to the execution owner, so promotion/demotion cannot erase it.
-- name: migration_0000_execution_fork#
CREATE TABLE execution_fork (
    job_id TEXT PRIMARY KEY,
    parent_job_id TEXT NOT NULL,
    forked_from_seq INTEGER NOT NULL,
    branch TEXT NOT NULL,
    branch_source TEXT NOT NULL,
    commit_sha TEXT NOT NULL
);

-- name: insert-execution-fork!
INSERT INTO execution_fork (job_id, parent_job_id, forked_from_seq, branch, branch_source, commit_sha)
VALUES (:job_id, :parent_job_id, :forked_from_seq, :branch, :branch_source, :commit_sha);

-- name: delete-fork-events!
DELETE FROM event WHERE job_id = :job_id;

-- name: delete-fork-transcript-slices!
DELETE FROM activation_transcript_slice
WHERE activation_id IN (
    SELECT id FROM agent_session
    WHERE job_id = :job_id
);

-- name: delete-fork-transcript-segments!
DELETE FROM transcript_segment
WHERE session_id IN (
    SELECT id FROM agent_session
    WHERE job_id = :job_id
);

-- name: delete-fork-sessions!
DELETE FROM agent_session WHERE job_id = :job_id;

-- name: delete-execution-fork!
DELETE FROM execution_fork WHERE job_id = :job_id;

-- name: delete-fork-job!
DELETE FROM job WHERE id = :job_id;

-- name: execution-fork?
SELECT parent_job_id, forked_from_seq, branch, branch_source, commit_sha
FROM execution_fork WHERE job_id = :job_id;

-- name: fork-cutoff?
SELECT MAX(seq) AS seq FROM event WHERE job_id = :job_id;

-- name: fork-event?
SELECT seq FROM event WHERE job_id = :job_id AND seq = :seq;

-- name: fork-session?
SELECT s.id FROM agent_session AS s INNER JOIN event AS e ON e.session_id = s.id
INNER JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE s.job_id = :job_id AND e.seq <= :seq AND route.receiver AND s.task_ref = :task_ref
ORDER BY e.seq DESC LIMIT 1;

-- name: fork-history
SELECT e.seq, e.session_id, e.kind, e.body FROM event AS e
INNER JOIN agent_session AS s ON e.session_id = s.id
INNER JOIN goal_session_routing_v1 AS route ON route.session_class = s.session_class
WHERE e.job_id = :job_id AND e.seq <= :seq AND route.receiver AND s.task_ref = :task_ref
ORDER BY e.seq;
