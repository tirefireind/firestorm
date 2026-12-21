-- Tanks have a job identity, but no storm graph, conversation, or console agent sessions.
-- name: migration_0002_tank_schema#
CREATE TABLE tank (
    id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES job (id) ON DELETE CASCADE,
    project TEXT NOT NULL,
    forge TEXT NOT NULL,
    title TEXT NOT NULL,
    read_only INTEGER NOT NULL CHECK (read_only IN (0, 1)),
    max_rounds_per_prompt INTEGER NOT NULL CHECK (max_rounds_per_prompt BETWEEN 1 AND 10),
    state TEXT NOT NULL DEFAULT 'idle' CHECK (state IN ('idle', 'running', 'stopping')),
    prompt_seq INTEGER NOT NULL DEFAULT 0,
    round_num INTEGER NOT NULL DEFAULT 0,
    rounds_left INTEGER NOT NULL DEFAULT 0,
    round_spoke INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE tank_member (
    tank_id TEXT NOT NULL REFERENCES tank (id) ON DELETE CASCADE,
    name TEXT NOT NULL COLLATE nocase,
    position INTEGER NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    thinking TEXT NOT NULL,
    persona TEXT NOT NULL,
    session_id TEXT,
    state TEXT NOT NULL DEFAULT 'idle' CHECK (state IN ('idle', 'queued', 'working', 'passed', 'failed')),
    last_seen_seq INTEGER NOT NULL DEFAULT 0,
    delivery_seq INTEGER NOT NULL DEFAULT 0,
    started_at INTEGER,
    PRIMARY KEY (tank_id, name),
    UNIQUE (tank_id, position)
);

CREATE UNIQUE INDEX tank_one_floor ON tank_member (tank_id)
WHERE state = 'working';

CREATE TABLE tank_message (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tank_id TEXT NOT NULL REFERENCES tank (id) ON DELETE CASCADE,
    sender TEXT NOT NULL,
    sender_role TEXT NOT NULL CHECK (sender_role IN ('director', 'member', 'system')),
    body TEXT NOT NULL,
    mentions_json TEXT NOT NULL,
    round_num INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX tank_message_bus ON tank_message (tank_id, seq);

-- name: insert-tank!
INSERT INTO tank (id, job_id, project, forge, title, read_only, max_rounds_per_prompt)
VALUES (:id, :job_id, :project, :forge, :title, :read_only, :max_rounds_per_prompt);

-- name: insert-tank-member!
INSERT INTO tank_member (tank_id, name, position, provider, model, thinking, persona)
VALUES (:tank_id, :name, :position, :provider, :model, :thinking, :member_prompt);

-- name: tanks
SELECT * FROM tank
ORDER BY created_at DESC, id ASC;

-- name: active-tanks
SELECT id FROM tank
WHERE state != 'idle'
ORDER BY created_at, id;

-- name: tank?
SELECT * FROM tank
WHERE id = :id;

-- name: tank-members
-- One projection for the roster and its current floor holder.
SELECT
    tank_id, name, position, provider, model, thinking, persona AS member_prompt,
    session_id, state, last_seen_seq, delivery_seq, started_at
FROM tank_member
WHERE tank_id = :tank_id AND (:floor_only = 0 OR state = 'working')
ORDER BY position;

-- name: tank-next-member?
SELECT name FROM tank_member
WHERE tank_id = :tank_id AND state = 'queued'
ORDER BY position LIMIT 1;

-- name: tank-messages
SELECT * FROM tank_message
WHERE tank_id = :tank_id AND seq > :after AND seq <= :through
ORDER BY seq LIMIT :page_size;

-- name: tank-prompt?
SELECT * FROM tank_message
WHERE tank_id = :tank_id AND seq = :seq;

-- name: tank-last-seq?
SELECT CAST(COALESCE(MAX(seq), 0) AS INTEGER) AS seq FROM tank_message
WHERE tank_id = :tank_id;

-- name: append-tank-message!
INSERT INTO tank_message (tank_id, sender, sender_role, body, mentions_json, round_num)
VALUES (:tank_id, :sender, :sender_role, :body, :mentions_json, :round_num);

-- name: start-tank-round!
UPDATE tank SET
    state = 'running', prompt_seq = :prompt_seq, round_num = :round_num,
    rounds_left = :rounds_left, round_spoke = 0
WHERE id = :id;

-- name: queue-tank-members!
UPDATE tank_member SET
    state = CASE
        WHEN
            json_array_length(:mentions_json) = 0 OR name IN (SELECT value FROM json_each(:mentions_json))
            THEN 'queued'
        ELSE 'idle'
    END
WHERE tank_id = :tank_id;

-- name: claim-tank-member!
UPDATE tank_member SET
    state = 'working', session_id = :session_id, delivery_seq = :delivery_seq, started_at = :started_at
WHERE tank_id = :tank_id AND name = :name AND state = 'queued';

-- name: release-tank-member!
UPDATE tank_member SET
    state = :state, started_at = NULL,
    last_seen_seq = CASE WHEN :delivered THEN delivery_seq ELSE last_seen_seq END
WHERE tank_id = :tank_id AND session_id = :session_id AND state = 'working';

-- name: note-tank-speech!
UPDATE tank SET round_spoke = 1
WHERE id = :id;

-- name: clear-tank-queue!
UPDATE tank_member SET state = 'idle'
WHERE tank_id = :tank_id AND state = 'queued';

-- name: settle-tank!
UPDATE tank SET state = :state, rounds_left = 0
WHERE id = :id;
