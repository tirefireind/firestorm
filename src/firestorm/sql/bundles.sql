-- A job's versioned workflow: its graph (the workflow's Starlark and which persona revision each
-- role uses) and each role's persona (model configuration and prompt template).

-- name: latest-persona-bundle?
SELECT * FROM persona_bundle
WHERE job_id = :job_id AND role = :role
ORDER BY revision DESC LIMIT 1;

-- name: persona-bundle?
SELECT * FROM persona_bundle
WHERE job_id = :job_id AND role = :role AND revision = :revision;

-- name: persona-bundle-history
-- A role's persona revisions, newest first, before a revision when one is given.
SELECT * FROM persona_bundle
WHERE job_id = :job_id AND role = :role AND (:before IS NULL OR revision < :before)
ORDER BY revision DESC;

-- name: insert-persona-bundle!
INSERT INTO persona_bundle (job_id, role, revision, config, template_source, note)
VALUES (:job_id, :role, :revision, :config, :template_source, :note);

-- name: seed-persona-bundle!
INSERT OR IGNORE INTO persona_bundle (job_id, role, revision, config, template_source, note)
VALUES (:job_id, :role, 1, :config, :template_source, 'Packaged baseline');

-- name: latest-graph-bundle?
SELECT * FROM graph_bundle
WHERE job_id = :job_id
ORDER BY revision DESC LIMIT 1;

-- name: graph-bundle?
SELECT * FROM graph_bundle
WHERE job_id = :job_id AND revision = :revision;

-- name: insert-graph-bundle!
INSERT INTO graph_bundle (job_id, revision, source, persona_refs, note)
VALUES (:job_id, :revision, :source, :persona_refs, :note);
