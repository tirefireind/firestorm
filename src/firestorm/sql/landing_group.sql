-- name: migration-landing-group#
CREATE TABLE landing_group (
    id TEXT PRIMARY KEY NOT NULL,
    forge TEXT NOT NULL CHECK (forge <> ''),
    repo TEXT NOT NULL CHECK (repo <> ''),
    target_ref TEXT NOT NULL CHECK (target_ref <> ''),
    state TEXT NOT NULL DEFAULT 'assembling' CHECK (state IN ('assembling', 'sealed')),
    land_when_ready INTEGER NOT NULL CHECK (land_when_ready IN (0, 1)),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    sealed_at TEXT,
    CHECK ((state = 'sealed') = (sealed_at IS NOT NULL)),
    UNIQUE (id, forge, repo)
);

-- A PR number is scoped to its base repository on its forge, not to a branch.
CREATE TABLE landing_group_member (
    group_id TEXT NOT NULL,
    forge TEXT NOT NULL,
    repo TEXT NOT NULL,
    pr_number INTEGER NOT NULL CHECK (pr_number > 0),
    PRIMARY KEY (forge, repo, pr_number),
    FOREIGN KEY (group_id, forge, repo) REFERENCES landing_group (id, forge, repo)
);

CREATE INDEX landing_group_member_by_group ON landing_group_member (group_id, pr_number);

-- name: create-landing-group!
INSERT INTO landing_group (id, forge, repo, target_ref, land_when_ready)
VALUES (:id, :forge, :repo, :target_ref, :land_when_ready);

-- name: landing-group-snapshot
SELECT g.id, g.forge, g.repo, g.target_ref, g.state, g.land_when_ready, g.created_at, g.sealed_at, m.pr_number
FROM landing_group AS g
LEFT JOIN landing_group_member AS m ON m.group_id = g.id
WHERE g.id = :id
ORDER BY m.pr_number;

-- name: landing-group-by-member?
SELECT group_id FROM landing_group_member WHERE forge = :forge AND repo = :repo AND pr_number = :pr_number;

-- name: add-landing-group-member!
INSERT INTO landing_group_member (group_id, forge, repo, pr_number)
VALUES (:group_id, :forge, :repo, :pr_number);

-- name: remove-landing-group-member!
DELETE FROM landing_group_member WHERE group_id = :group_id AND pr_number = :pr_number;

-- name: seal-landing-group!
UPDATE landing_group SET state = 'sealed', sealed_at = CURRENT_TIMESTAMP WHERE id = :id;

-- name: set-landing-group-land-when-ready!
UPDATE landing_group SET land_when_ready = :land_when_ready WHERE id = :id;
