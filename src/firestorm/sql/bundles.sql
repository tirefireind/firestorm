-- A job's saved graph (Starlark and pinned actor revisions) and actor bundles.

-- name: latest-actor-bundle?
SELECT * FROM actor_bundle
WHERE job_id = :job_id AND role = :role
ORDER BY revision DESC LIMIT 1;

-- name: actor-bundle?
SELECT * FROM actor_bundle
WHERE job_id = :job_id AND role = :role AND revision = :revision;

-- name: actor-bundle-history
-- A role's revisions, newest first, before a revision when one is given.
SELECT * FROM actor_bundle
WHERE job_id = :job_id AND role = :role AND (:before IS NULL OR revision < :before)
ORDER BY revision DESC;

-- name: insert-actor-bundle!
INSERT INTO actor_bundle (job_id, role, revision, config, template_source, note)
VALUES (:job_id, :role, :revision, :config, :template_source, :note);

-- name: latest-graph-revision?
SELECT * FROM graph_revision
WHERE job_id = :job_id
ORDER BY revision DESC LIMIT 1;

-- name: graph-revision?
SELECT * FROM graph_revision
WHERE job_id = :job_id AND revision = :revision;

-- name: insert-graph-revision!
INSERT INTO graph_revision (job_id, revision, source, actor_refs, note)
VALUES (:job_id, :revision, :source, :actor_refs, :note);

-- Rolling-restart bridge. Copy both histories and install all four triggers in a single
-- IMMEDIATE transaction after schema reconciliation. The last trigger doubles as the
-- receipt for the whole transaction; non-migrating opens must not read before it exists.
-- Only INSERT needs bridging: both versions treat revisions as immutable and append-only.
-- name: saved-revision-bridge-ready?
SELECT name FROM sqlite_schema WHERE type = 'trigger' AND name = 'mirror_graphs_to_previous';

-- name: copy-saved-actors!
INSERT INTO actor_bundle (job_id, role, revision, config, template_source, note, created_at)
SELECT job_id, role, revision, config, template_source, note, created_at FROM persona_bundle;

-- name: copy-saved-graphs!
INSERT INTO graph_revision (job_id, revision, source, actor_refs, note, created_at)
SELECT job_id, revision, source, persona_refs, note, created_at FROM graph_bundle;

-- Paired inserts stop at the matching primary key, even with recursive triggers enabled.
-- name: mirror-actors-to-current!
CREATE TRIGGER mirror_actors_to_current AFTER INSERT ON persona_bundle
BEGIN
    INSERT INTO actor_bundle (job_id, role, revision, config, template_source, note, created_at)
    VALUES (NEW.job_id, NEW.role, NEW.revision, NEW.config, NEW.template_source, NEW.note, NEW.created_at)
    ON CONFLICT (job_id, role, revision) DO NOTHING;
END;

-- name: mirror-actors-to-previous!
CREATE TRIGGER mirror_actors_to_previous AFTER INSERT ON actor_bundle
BEGIN
    INSERT INTO persona_bundle (job_id, role, revision, config, template_source, note, created_at)
    VALUES (NEW.job_id, NEW.role, NEW.revision, NEW.config, NEW.template_source, NEW.note, NEW.created_at)
    ON CONFLICT (job_id, role, revision) DO NOTHING;
END;

-- name: mirror-graphs-to-current!
CREATE TRIGGER mirror_graphs_to_current AFTER INSERT ON graph_bundle
BEGIN
    INSERT INTO graph_revision (job_id, revision, source, actor_refs, note, created_at)
    VALUES (NEW.job_id, NEW.revision, NEW.source, NEW.persona_refs, NEW.note, NEW.created_at)
    ON CONFLICT (job_id, revision) DO NOTHING;
END;

-- name: mirror-graphs-to-previous!
CREATE TRIGGER mirror_graphs_to_previous AFTER INSERT ON graph_revision
BEGIN
    INSERT INTO graph_bundle (job_id, revision, source, persona_refs, note, created_at)
    VALUES (NEW.job_id, NEW.revision, NEW.source, NEW.actor_refs, NEW.note, NEW.created_at)
    ON CONFLICT (job_id, revision) DO NOTHING;
END;
