-- name: project-checkouts
SELECT path FROM project_checkout
ORDER BY path;

-- name: add-project-checkout!
INSERT INTO project_checkout (path) VALUES (:path);
