-- name: project-checkouts
SELECT path, stormfile_path FROM project_checkout
ORDER BY path;

-- name: add-project-checkout!
INSERT INTO project_checkout (path, stormfile_path) VALUES (:path, :stormfile_path);

-- name: update-project-stormfile!
UPDATE project_checkout SET stormfile_path = :stormfile_path WHERE path = :path;

-- name: remove-project-checkout!
DELETE FROM project_checkout WHERE path = :path;
