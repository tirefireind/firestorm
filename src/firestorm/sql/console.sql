-- The console's schema: every table the web store owns, as it stands now. anosqlc's reconcile
-- brings a live database up to it on open, adding what is missing; nothing is versioned by hand.
-- Tables other query modules own (usage, lead, watch web) are declared in their own files.
-- name: migration_0000_console_schema#
CREATE TABLE job (
    id TEXT PRIMARY KEY, title TEXT NOT NULL, tracker TEXT NOT NULL,
    state TEXT NOT NULL, dispatch_managed INTEGER NOT NULL DEFAULT 0,
    project TEXT, project_forge TEXT,
    parent_job_id TEXT,
    title_pinned INTEGER NOT NULL DEFAULT 0,
    -- Its place in the sidebar's Starred section, in the order the director starred them; NULL when unstarred.
    star_order INTEGER,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    state_changed_at TEXT,
    worktree_collected_at TEXT
);
-- The models the director has chosen for a chat or a storm's head (at its start, or live since), each once, with when
-- it was last chosen: the model picker offers the newest first. `turn` orders them (a clock can give two choices the
-- same instant): each choice takes the next turn.
CREATE TABLE chat_model_choice (
    provider TEXT NOT NULL, model TEXT NOT NULL,
    chosen_at TEXT NOT NULL,
    turn INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (provider, model)
);
CREATE TABLE conversation (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL UNIQUE,
    project TEXT NOT NULL, forge TEXT NOT NULL, mode TEXT NOT NULL,
    storm_id TEXT, launch TEXT,
    wake_requested INTEGER NOT NULL DEFAULT 0,
    reopen_prompt TEXT, workspace_branch TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX conversation_by_storm ON conversation (storm_id);
-- Kept with the execution owner so promotion and demotion cannot replace it.
CREATE TABLE job_assignment (
    job_id TEXT PRIMARY KEY NOT NULL REFERENCES job (id),
    original_assignment TEXT NOT NULL
);
CREATE TABLE agent_session (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, persona TEXT NOT NULL,
    daemon TEXT NOT NULL,
    tasking TEXT NOT NULL, task_ref TEXT NOT NULL,
    control TEXT NOT NULL,
    status TEXT NOT NULL, runner_cursor INTEGER NOT NULL DEFAULT 0,
    -- At most one timestamp pending for a legacy runner's current call.
    runner_first_output_at TEXT,
    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ended_at TEXT,
    -- Nullable on INSERT so an older binary can omit it; the bridge fills it before commit.
    session_class TEXT
);
CREATE TABLE event (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL,
    session_id TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX event_by_session ON event (session_id, seq);
CREATE TABLE consultation (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, session_id TEXT NOT NULL,
    title TEXT NOT NULL, question TEXT NOT NULL, state TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,
    decision_needed TEXT NOT NULL DEFAULT '', understanding TEXT NOT NULL DEFAULT '',
    options TEXT NOT NULL DEFAULT '[]', unresolved_reason TEXT NOT NULL DEFAULT '',
    evidence_refs TEXT NOT NULL DEFAULT '[]', blocked_scope TEXT NOT NULL DEFAULT '',
    independent_work TEXT NOT NULL DEFAULT '[]', affected_assignments TEXT NOT NULL DEFAULT '[]',
    decision TEXT NOT NULL DEFAULT '{}', decision_revision INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE reply (
    idempotency_key TEXT PRIMARY KEY, consultation_id TEXT NOT NULL,
    message TEXT NOT NULL, status TEXT NOT NULL,
    attachments TEXT NOT NULL DEFAULT '[]', delivery_session_id TEXT
);
CREATE INDEX reply_by_status ON reply (status, consultation_id);
CREATE TABLE session_message (
    idempotency_key TEXT PRIMARY KEY, session_id TEXT NOT NULL,
    message TEXT NOT NULL, status TEXT NOT NULL,
    attachments TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL DEFAULT ''
);
CREATE TABLE artifact (
    id TEXT PRIMARY KEY, session_id TEXT NOT NULL, name TEXT NOT NULL,
    mime_type TEXT NOT NULL, size INTEGER NOT NULL, sha256 TEXT NOT NULL,
    path TEXT NOT NULL
);
CREATE TABLE consultation_message (
    id TEXT PRIMARY KEY, consultation_id TEXT NOT NULL, revision INTEGER NOT NULL,
    role TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL,
    idempotency_key TEXT UNIQUE, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE consultation_application (
    consultation_id TEXT NOT NULL, decision_revision INTEGER NOT NULL,
    assignment_id TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
    acknowledged_at TEXT, PRIMARY KEY (consultation_id, decision_revision, assignment_id)
);
CREATE TABLE notification (
    id TEXT PRIMARY KEY, consultation_id TEXT NOT NULL, revision INTEGER NOT NULL,
    recipient TEXT NOT NULL, channel TEXT NOT NULL, delivery_state TEXT NOT NULL,
    read_at TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload TEXT, attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL DEFAULT 0,
    last_error TEXT, delivered_at TEXT,
    UNIQUE (consultation_id, revision, recipient, channel)
);
CREATE TABLE owner_incident (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, session_id TEXT NOT NULL,
    kind TEXT NOT NULL, dedupe_key TEXT NOT NULL,
    read_at TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (session_id, kind, dedupe_key)
);
-- Keep both old table layouts intact while a previous release can still open this database.
-- The saved-revision bridge in bundles.sql mirrors appends until that rollback window closes.
CREATE TABLE persona_bundle (
    job_id TEXT NOT NULL, role TEXT NOT NULL, revision INTEGER NOT NULL,
    config TEXT NOT NULL, template_source TEXT NOT NULL,
    note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (job_id, role, revision)
);
CREATE TABLE graph_bundle (
    job_id TEXT NOT NULL, revision INTEGER NOT NULL,
    source TEXT NOT NULL, persona_refs TEXT NOT NULL,
    note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (job_id, revision)
);
CREATE TABLE actor_bundle (
    job_id TEXT NOT NULL, role TEXT NOT NULL, revision INTEGER NOT NULL,
    config TEXT NOT NULL, template_source TEXT NOT NULL,
    note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (job_id, role, revision)
);
CREATE TABLE graph_revision (
    job_id TEXT NOT NULL, revision INTEGER NOT NULL,
    source TEXT NOT NULL, actor_refs TEXT NOT NULL,
    note TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (job_id, revision)
);
CREATE TABLE assignment_proposal (
    command_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, activation_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL, tasks TEXT NOT NULL, rationale TEXT NOT NULL,
    state TEXT NOT NULL, result TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE continuation_command (
    command_id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
    settled_sequence INTEGER NOT NULL, message TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (session_id, settled_sequence)
);
CREATE TABLE agent_identity (
    session_id TEXT PRIMARY KEY,
    agent_id TEXT,
    agent_name TEXT NOT NULL,
    source TEXT NOT NULL,
    named_at TEXT NOT NULL
);
CREATE TABLE project_checkout (
    path TEXT PRIMARY KEY,
    stormfile_path TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
