-- Firestorm's per-model-call usage stamp. The runner event remains the source;
-- this index makes Chit-style efficacy windows cheap and attributable.
-- name: migration_0001_model_call#
-- Existing web tables are declared here for the compiled backfill query. The
-- web Store creates them before this migration runs.
CREATE TABLE IF NOT EXISTS agent_session (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, persona TEXT NOT NULL,
    daemon TEXT NOT NULL, tasking TEXT NOT NULL, task_ref TEXT NOT NULL,
    control TEXT NOT NULL, status TEXT NOT NULL,
    runner_cursor INTEGER NOT NULL DEFAULT 0,
    started_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, ended_at TEXT,
    session_class TEXT
);
CREATE TABLE IF NOT EXISTS event (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, job_id TEXT NOT NULL,
    session_id TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE model_call (
    event_seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    role TEXT NOT NULL,
    task_ref TEXT NOT NULL,
    response_id TEXT,
    recorded_at TEXT NOT NULL,
    provider TEXT,
    model TEXT,
    input_tokens INTEGER NOT NULL,
    cache_read_tokens INTEGER NOT NULL,
    cache_write_tokens INTEGER NOT NULL,
    output_tokens INTEGER NOT NULL,
    reasoning_tokens INTEGER NOT NULL,
    total_tokens INTEGER NOT NULL,
    context_tokens INTEGER NOT NULL,
    cost_usd REAL,
    UNIQUE (activation_id, response_id)
);
CREATE INDEX model_call_job_time ON model_call (job_id, recorded_at);
CREATE INDEX model_call_task_time ON model_call (job_id, task_ref, recorded_at);
CREATE TABLE campaign_observation (
    job_id TEXT NOT NULL,
    minute INTEGER NOT NULL,
    tracker_cursor INTEGER NOT NULL,
    scoped_tasks INTEGER NOT NULL,
    integrated INTEGER NOT NULL,
    ready INTEGER NOT NULL,
    blocked INTEGER NOT NULL,
    waiting_owner INTEGER NOT NULL,
    running_workers INTEGER NOT NULL,
    waiting_workers INTEGER NOT NULL,
    unknown_workers INTEGER NOT NULL,
    worker_slots INTEGER NOT NULL,
    admission_enabled INTEGER NOT NULL,
    PRIMARY KEY (job_id, minute)
);
CREATE INDEX campaign_observation_time ON campaign_observation (job_id, minute);
CREATE TABLE IF NOT EXISTS review_submission (
    command_id TEXT PRIMARY KEY, job_id TEXT NOT NULL, activation_id TEXT NOT NULL,
    payload_hash TEXT NOT NULL, summary TEXT NOT NULL,
    result TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS owner_incident (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, session_id TEXT NOT NULL,
    kind TEXT NOT NULL, dedupe_key TEXT NOT NULL,
    read_at TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS qualification_assignment (
    activation_id TEXT PRIMARY KEY, worker_activation_id TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL, task_ref TEXT NOT NULL, candidate_sha TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS qualification_verdict (
    command_id TEXT PRIMARY KEY, activation_id TEXT NOT NULL UNIQUE,
    worker_activation_id TEXT NOT NULL, job_id TEXT NOT NULL,
    task_ref TEXT NOT NULL, candidate_sha TEXT NOT NULL,
    verdict TEXT NOT NULL, rationale TEXT NOT NULL, evidence_refs TEXT NOT NULL,
    payload_hash TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
-- The insert's explicit column list names this projection.
-- noqa: disable=AL03
INSERT OR IGNORE INTO model_call (
    event_seq, job_id, activation_id, role, task_ref, response_id,
    recorded_at, provider, model, input_tokens, cache_read_tokens, cache_write_tokens,
    output_tokens, reasoning_tokens, total_tokens, context_tokens, cost_usd
)
SELECT
    e.seq,
    e.job_id,
    e.session_id,
    s.session_class,
    s.task_ref,
    json_extract(e.body, '$.message.responseId'),
    COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at),
    json_extract(e.body, '$.message.provider'),
    json_extract(e.body, '$.message.model'),
    COALESCE(json_extract(e.body, '$.message.usage.input'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.cacheRead'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.cacheWrite'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.output'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.reasoning'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.totalTokens'), 0),
    COALESCE(json_extract(e.body, '$.message.usage.input'), 0)
    + COALESCE(json_extract(e.body, '$.message.usage.cacheRead'), 0)
    + COALESCE(json_extract(e.body, '$.message.usage.cacheWrite'), 0),
    json_extract(e.body, '$.message.usage.cost.total')
FROM event AS e INNER JOIN agent_session AS s ON e.session_id = s.id
WHERE
    e.kind = 'message_end' AND json_extract(e.body, '$.message.role') = 'assistant'
    AND json_extract(e.body, '$.message.usage') IS NOT NULL;
-- noqa: enable=AL03

-- name: migration_0002_review_issue#
CREATE TABLE review_issue (
    id TEXT PRIMARY KEY, job_id TEXT NOT NULL, kind TEXT NOT NULL,
    signature TEXT NOT NULL, state TEXT NOT NULL, summary TEXT NOT NULL,
    recipient TEXT NOT NULL, requested_action TEXT NOT NULL,
    completion_trigger TEXT NOT NULL, evidence_refs TEXT NOT NULL,
    first_review_id TEXT NOT NULL, last_review_id TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TEXT, UNIQUE (job_id, kind, signature)
);
CREATE INDEX review_issue_job_state ON review_issue (job_id, state, updated_at);
CREATE TABLE review_issue_event (
    issue_id TEXT NOT NULL, review_id TEXT NOT NULL, state TEXT NOT NULL,
    detail_json TEXT NOT NULL, recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (issue_id, review_id)
);

-- name: record-model-call!
INSERT OR IGNORE INTO model_call (
    event_seq, job_id, activation_id, role, task_ref, response_id,
    recorded_at, provider, model, input_tokens, cache_read_tokens, cache_write_tokens,
    output_tokens, reasoning_tokens, total_tokens, context_tokens, cost_usd
)
VALUES (
    :event_seq, :job_id, :activation_id, :role, :task_ref, :response_id,
    :recorded_at, :provider, :model, :input_tokens, :cache_read_tokens, :cache_write_tokens,
    :output_tokens, :reasoning_tokens, :total_tokens, :context_tokens, :cost_usd
);

-- name: model-calls-since
SELECT * FROM model_call
WHERE job_id = :job_id AND julianday(recorded_at) >= julianday(:since)
ORDER BY recorded_at, event_seq;

-- name: model-calls-for-activation
SELECT * FROM model_call
WHERE activation_id = :activation_id
ORDER BY event_seq;

-- name: record-campaign-observation!
INSERT OR REPLACE INTO campaign_observation (
    job_id, minute, tracker_cursor, scoped_tasks, integrated,
    ready, blocked, waiting_owner, running_workers, waiting_workers, unknown_workers, worker_slots, admission_enabled
)
VALUES (
    :job_id, :minute, :tracker_cursor, :scoped_tasks, :integrated, :ready, :blocked,
    :waiting_owner, :running_workers, :waiting_workers, :unknown_workers, :worker_slots, :admission_enabled
);

-- name: campaign-observations-since
SELECT * FROM campaign_observation
WHERE job_id = :job_id AND minute >= :since_minute
ORDER BY minute;

-- name: latest-integrated-change?
SELECT
    minute,
    integrated,
    tracker_cursor
FROM (
    SELECT
        minute,
        integrated,
        tracker_cursor,
        LAG(integrated) OVER (ORDER BY minute) AS previous_integrated
    FROM campaign_observation
    WHERE job_id = :job_id
) AS integrated_changes
WHERE previous_integrated IS NOT NULL AND integrated > previous_integrated
ORDER BY minute DESC LIMIT 1;

-- name: latest-cursor-change?
SELECT
    minute,
    tracker_cursor
FROM (
    SELECT
        minute,
        tracker_cursor,
        LAG(tracker_cursor) OVER (ORDER BY minute) AS previous_cursor
    FROM campaign_observation
    WHERE job_id = :job_id
) AS cursor_changes
WHERE previous_cursor IS NOT NULL AND tracker_cursor != previous_cursor
ORDER BY minute DESC LIMIT 1;

-- name: first-campaign-observation?
SELECT
    minute,
    tracker_cursor,
    integrated
FROM campaign_observation
WHERE job_id = :job_id
ORDER BY minute LIMIT 1;

-- name: latest-qualified-delivery?
SELECT
    activation_id,
    task_ref,
    created_at
FROM qualification_verdict
WHERE job_id = :job_id AND verdict = 'approved'
ORDER BY created_at DESC, activation_id DESC LIMIT 1;

-- name: recent-review-submissions
SELECT
    activation_id,
    summary,
    created_at,
    result
FROM review_submission
WHERE job_id = :job_id
ORDER BY created_at DESC, command_id DESC LIMIT :limit;

-- name: recent-system-incidents
SELECT
    id,
    session_id,
    kind,
    dedupe_key,
    read_at,
    created_at
FROM owner_incident
WHERE
    job_id = :job_id AND kind IN (
        'runner_loss', 'initial_prompt_not_started',
        'reply_delivery_failed', 'drive_delivery_failed', 'control_role_failed',
        'reconciliation_required', 'qualification_infrastructure', 'launch_deferred',
        'accepted_input_stalled', 'activation_unknown'
    )
ORDER BY created_at DESC, id DESC LIMIT :limit;

-- name: qualification-incident-dispositions
SELECT
    i.id,
    i.session_id AS worker_activation_id,
    i.dedupe_key AS original_qualifier_id,
    i.created_at,
    i.read_at,
    COALESCE(original.task_ref, "current".task_ref) AS task_ref,
    COALESCE(original.candidate_sha, "current".candidate_sha) AS candidate_sha,
    original_verdict.verdict AS original_verdict,
    original_verdict.rationale AS original_rationale,
    "current".activation_id AS current_qualifier_id,
    current_verdict.verdict AS current_verdict,
    current_verdict.created_at AS current_verdict_at
FROM owner_incident AS i
LEFT JOIN qualification_assignment AS original ON i.dedupe_key = original.activation_id
LEFT JOIN qualification_verdict AS original_verdict ON i.dedupe_key = original_verdict.activation_id
LEFT JOIN qualification_assignment AS "current" ON i.session_id = "current".worker_activation_id
LEFT JOIN qualification_verdict AS current_verdict ON "current".activation_id = current_verdict.activation_id
WHERE i.job_id = :job_id AND i.kind = 'qualification_infrastructure'
ORDER BY i.created_at DESC, i.id DESC LIMIT :limit;

-- name: review-issue?
SELECT * FROM review_issue
WHERE id = :issue_id;

-- name: review-issue-by-signature?
SELECT * FROM review_issue
WHERE job_id = :job_id AND signature = :signature
ORDER BY updated_at DESC, id DESC LIMIT 1;

-- name: review-system-incident?
SELECT
    id,
    job_id,
    session_id,
    kind,
    dedupe_key,
    read_at,
    created_at
FROM owner_incident
WHERE id = :incident_id;

-- name: upsert-review-issue!
INSERT INTO review_issue (
    id, job_id, kind, signature, state, summary, recipient,
    requested_action, completion_trigger, evidence_refs, first_review_id, last_review_id, resolved_at
)
VALUES (
    :id, :job_id, :kind, :signature, :state, :summary, :recipient,
    :requested_action, :completion_trigger, :evidence_refs, :review_id, :review_id,
    CASE WHEN :state = 'resolved' THEN CURRENT_TIMESTAMP END
)
ON CONFLICT (
    id) DO UPDATE SET kind = excluded.kind, state = excluded.state, summary = excluded.summary,
recipient = excluded.recipient, requested_action = excluded.requested_action,
completion_trigger = excluded.completion_trigger, evidence_refs = excluded.evidence_refs,
last_review_id = excluded.last_review_id, updated_at = CURRENT_TIMESTAMP,
resolved_at = excluded.resolved_at;

-- name: insert-review-issue-event!
INSERT INTO review_issue_event (issue_id, review_id, state, detail_json)
VALUES (:issue_id, :review_id, :state, :detail_json);

-- name: open-review-issues
SELECT
    id,
    kind,
    signature,
    summary,
    recipient,
    requested_action,
    completion_trigger,
    evidence_refs,
    first_review_id,
    last_review_id,
    created_at,
    updated_at
FROM review_issue
WHERE job_id = :job_id AND state = 'open'
ORDER BY updated_at DESC, id DESC LIMIT :limit;

-- name: recent-review-issues
SELECT
    id,
    kind,
    signature,
    state,
    summary,
    recipient,
    requested_action,
    completion_trigger,
    evidence_refs,
    first_review_id,
    last_review_id,
    created_at,
    updated_at,
    resolved_at
FROM review_issue
WHERE job_id = :job_id
ORDER BY updated_at DESC, id DESC LIMIT :limit;

-- name: review-issue-events
SELECT
    issue_id,
    review_id,
    state,
    detail_json,
    recorded_at
FROM review_issue_event
WHERE issue_id = :issue_id
ORDER BY recorded_at DESC, review_id DESC LIMIT :limit;

-- name: insert-review-system-notification!
INSERT INTO owner_incident (id, job_id, session_id, kind, dedupe_key)
VALUES (:id, :job_id, :session_id, 'system_review', :issue_id)
ON CONFLICT (id) DO UPDATE SET session_id = excluded.session_id, read_at = NULL;

-- name: retire-review-system-notification!
UPDATE owner_incident SET read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE job_id = :job_id AND kind = 'system_review' AND dedupe_key = :issue_id;

-- name: retire-routed-landing-reconciliation!
UPDATE owner_incident SET read_at = COALESCE(read_at, CURRENT_TIMESTAMP)
WHERE
    session_id = :worker_activation_id AND kind = 'reconciliation_required'
    AND dedupe_key = 'landing' AND read_at IS NULL;

-- name: pi-session-identity?
SELECT
    json_extract(body, '$.pi.sessionId') AS session_id,
    json_extract(body, '$.pi.sessionFile') AS session_file
FROM event
WHERE
    session_id = :activation_id AND kind IN ('runner_ready', 'pi_session_imported')
    AND json_extract(body, '$.pi.sessionId') IS NOT NULL
ORDER BY seq DESC LIMIT 1;

-- name: latest-chat-model?
WITH last_call AS (
    SELECT
        provider,
        model,
        thinking_level AS thinking,
        event_seq AS seq
    FROM model_call
    -- A compaction can use its own model; it is spend, not a chat model selection.
    WHERE
        activation_id = :activation_id AND provider IS NOT NULL AND model IS NOT NULL
        AND stop_reason IS NOT 'compaction'
    ORDER BY event_seq DESC LIMIT 1
),

runner_model AS (
    SELECT
        coalesce(json_extract(body, '$.chat_model.provider'), json_extract(body, '$.pi.model.provider')) AS provider,
        coalesce(json_extract(body, '$.chat_model.model'), json_extract(body, '$.pi.model.id')) AS model,
        coalesce(json_extract(body, '$.chat_model.thinking'), json_extract(body, '$.pi.thinkingLevel')) AS thinking,
        seq
    FROM event
    WHERE session_id = :activation_id AND (
        (kind = 'runner_ready' AND json_extract(body, '$.pi.model.id') IS NOT NULL)
        OR (kind = 'chat_model_changed' AND json_extract(body, '$.chat_model.model') IS NOT NULL)
    )
    ORDER BY seq DESC LIMIT 1
),

observed AS (
    SELECT
        provider,
        model,
        thinking,
        seq
    FROM last_call
    UNION ALL
    SELECT
        provider,
        model,
        thinking,
        seq
    FROM runner_model
)

SELECT
    observed.provider,
    observed.model,
    coalesce(observed.thinking, runner_model.thinking) AS thinking
FROM observed
LEFT JOIN runner_model ON observed.provider = runner_model.provider AND observed.model = runner_model.model
ORDER BY observed.seq DESC LIMIT 1;

-- name: worker-lineage-candidates
SELECT
    id,
    started_at
FROM agent_session
WHERE job_id = :job_id AND session_class = 'worker' AND task_ref = :task_ref
ORDER BY started_at DESC, id DESC LIMIT 12;

-- name: latest-context-estimate?
SELECT
    m.context_tokens AS tokens,
    m.event_seq,
    (
        SELECT coalesce(json_extract(e.body, '$.context_window'), json_extract(e.body, '$.pi.model.contextWindow'))
        FROM event AS e
        WHERE e.session_id = :activation_id AND e.kind IN ('runner_ready', 'chat_model_changed') AND e.seq <= m.event_seq
        ORDER BY e.seq DESC LIMIT 1
    ) AS context_window,
    (
        SELECT MAX(e.seq) FROM event AS e
        WHERE e.session_id = :activation_id AND e.kind = 'compaction_end'
    ) AS compaction_seq
FROM model_call AS m
-- The compaction prompt itself is not the next turn's chat context.
WHERE m.activation_id = :activation_id AND m.stop_reason IS NOT 'compaction' AND NOT EXISTS (
    SELECT 1 FROM event AS e
    WHERE e.session_id = :activation_id AND e.kind = 'chat_model_changed' AND e.seq > m.event_seq
)
ORDER BY m.event_seq DESC LIMIT 1;

-- name: migration_0003_usage_detail#
-- Who each session's agent is, everything Pi reports about a model call, the provider's quota
-- headers, and what each model's tokens cost in credits. Backfilled from the events the console
-- already holds, which remain the source.
CREATE TABLE IF NOT EXISTS agent_identity (
    session_id TEXT PRIMARY KEY,
    agent_id TEXT,
    agent_name TEXT NOT NULL,
    source TEXT NOT NULL,
    named_at TEXT NOT NULL
);
-- The insert's explicit column list names this projection.
-- noqa: disable=AL03
INSERT OR REPLACE INTO agent_identity (session_id, agent_id, agent_name, source, named_at)
SELECT
    e.session_id,
    json_extract(e.body, '$.agent_id'),
    json_extract(e.body, '$.name'),
    COALESCE(json_extract(e.body, '$.source'), 'pi'),
    COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at)
FROM event AS e
WHERE e.kind = 'agent_named' AND json_extract(e.body, '$.name') IS NOT NULL
ORDER BY e.seq;
-- noqa: enable=AL03
ALTER TABLE model_call ADD COLUMN duration_ms INTEGER;
ALTER TABLE model_call ADD COLUMN stop_reason TEXT;
ALTER TABLE model_call ADD COLUMN thinking_level TEXT;
ALTER TABLE model_call ADD COLUMN api TEXT;
ALTER TABLE model_call ADD COLUMN cost_input_usd REAL;
ALTER TABLE model_call ADD COLUMN cost_output_usd REAL;
ALTER TABLE model_call ADD COLUMN cost_cache_read_usd REAL;
ALTER TABLE model_call ADD COLUMN cost_cache_write_usd REAL;
ALTER TABLE model_call ADD COLUMN cost_from_provider INTEGER;
UPDATE model_call SET
    duration_ms = (
        SELECT json_extract(body, '$.message.durationMs') FROM event
        WHERE seq = model_call.event_seq
    ),
    stop_reason = (
        SELECT json_extract(body, '$.message.stopReason') FROM event
        WHERE seq = model_call.event_seq
    ),
    thinking_level = (
        SELECT json_extract(body, '$.message.thinkingLevel') FROM event
        WHERE seq = model_call.event_seq
    ),
    api = (
        SELECT json_extract(body, '$.message.api') FROM event
        WHERE seq = model_call.event_seq
    ),
    cost_input_usd
    = (
        SELECT json_extract(body, '$.message.usage.cost.input') FROM event
        WHERE seq = model_call.event_seq
    ),
    cost_output_usd
    = (
        SELECT json_extract(body, '$.message.usage.cost.output') FROM event
        WHERE seq = model_call.event_seq
    ),
    cost_cache_read_usd
    = (
        SELECT json_extract(body, '$.message.usage.cost.cacheRead') FROM event
        WHERE seq = model_call.event_seq
    ),
    cost_cache_write_usd
    = (
        SELECT json_extract(body, '$.message.usage.cost.cacheWrite') FROM event
        WHERE seq = model_call.event_seq
    ),
    cost_from_provider = (
        SELECT json_extract(body, '$.message.usage.cost.totalFromProvider') FROM event
        WHERE seq = model_call.event_seq
    );
CREATE TABLE rate_limit_sample (
    event_seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    agent_id TEXT,
    recorded_at TEXT NOT NULL,
    status INTEGER,
    primary_used_percent REAL,
    primary_window_minutes INTEGER,
    primary_resets_at TEXT,
    secondary_used_percent REAL,
    secondary_window_minutes INTEGER,
    secondary_resets_at TEXT,
    credits_has INTEGER,
    credits_unlimited INTEGER,
    credits_balance REAL,
    headers TEXT NOT NULL
);
CREATE INDEX rate_limit_sample_time ON rate_limit_sample (recorded_at);
-- The insert's explicit column list names this projection.
-- noqa: disable=AL03
INSERT OR IGNORE INTO rate_limit_sample (
    event_seq, job_id, activation_id, agent_id, recorded_at, status,
    primary_used_percent, primary_window_minutes, primary_resets_at,
    secondary_used_percent, secondary_window_minutes, secondary_resets_at,
    credits_has, credits_unlimited, credits_balance, headers
)
SELECT
    e.seq,
    e.job_id,
    e.session_id,
    (
        SELECT agent_id FROM agent_identity
        WHERE session_id = e.session_id
    ),
    COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at),
    json_extract(e.body, '$.entry.data.status'),
    CAST(json_extract(e.body, '$.entry.data.headers."x-codex-primary-used-percent"') AS REAL),
    CAST(json_extract(e.body, '$.entry.data.headers."x-codex-primary-window-minutes"') AS INTEGER),
    strftime(
        '%Y-%m-%dT%H:%M:%S+00:00',
        CAST(json_extract(e.body, '$.entry.data.headers."x-codex-primary-reset-at"') AS INTEGER),
        'unixepoch'
    ),
    CAST(json_extract(e.body, '$.entry.data.headers."x-codex-secondary-used-percent"') AS REAL),
    CAST(json_extract(e.body, '$.entry.data.headers."x-codex-secondary-window-minutes"') AS INTEGER),
    strftime(
        '%Y-%m-%dT%H:%M:%S+00:00',
        CAST(json_extract(e.body, '$.entry.data.headers."x-codex-secondary-reset-at"') AS INTEGER),
        'unixepoch'
    ),
    CASE json_extract(e.body, '$.entry.data.headers."x-codex-credits-has-credits"')
        WHEN 'true' THEN 1 WHEN 'false' THEN 0
    END,
    CASE json_extract(e.body, '$.entry.data.headers."x-codex-credits-unlimited"')
        WHEN 'true' THEN 1 WHEN 'false' THEN 0
    END,
    CAST(json_extract(e.body, '$.entry.data.headers."x-codex-credits-balance"') AS REAL),
    json(json_extract(e.body, '$.entry.data.headers'))
FROM event AS e
WHERE e.kind = 'entry_appended' AND json_extract(e.body, '$.entry.customType') = 'firestorm_rate_limit';
-- noqa: enable=AL03
-- Credits per million tokens, by model, from when a price took effect. Uncached input, cached
-- input and output (reasoning included) are priced apart.
CREATE TABLE model_price (
    model TEXT NOT NULL,
    effective_from TEXT NOT NULL,
    input_per_million REAL NOT NULL,
    cached_per_million REAL NOT NULL,
    output_per_million REAL NOT NULL,
    unit TEXT NOT NULL,
    PRIMARY KEY (model, effective_from)
);
INSERT INTO model_price VALUES ('gpt-6.1-sol', '2026-11-01T00:00:00Z', 100, 10, 500, 'credits');
INSERT INTO model_price VALUES ('gpt-6.2-sol', '2026-12-01T00:00:00Z', 100, 10, 500, 'credits');
INSERT INTO model_price VALUES ('gpt-6.3-astra', '2026-12-01T00:00:00Z', 100, 10, 500, 'credits');

-- name: record-agent-identity!
INSERT OR REPLACE INTO agent_identity (session_id, agent_id, agent_name, source, named_at)
VALUES (:session_id, :agent_id, :agent_name, :source, :named_at);

-- name: record-model-call-detail!
UPDATE model_call SET
    duration_ms = :duration_ms, stop_reason = :stop_reason, thinking_level = :thinking_level,
    api = :api, cost_input_usd = :cost_input_usd, cost_output_usd = :cost_output_usd,
    cost_cache_read_usd = :cost_cache_read_usd, cost_cache_write_usd = :cost_cache_write_usd,
    cost_from_provider = :cost_from_provider
WHERE event_seq = :event_seq;

-- name: record-rate-limit-sample!
INSERT OR IGNORE INTO rate_limit_sample (
    event_seq, job_id, activation_id, agent_id, recorded_at, status,
    primary_used_percent, primary_window_minutes, primary_resets_at,
    secondary_used_percent, secondary_window_minutes, secondary_resets_at,
    credits_has, credits_unlimited, credits_balance, headers
)
VALUES (
    :event_seq, :job_id, :activation_id, :agent_id, :recorded_at, :status,
    :primary_used_percent, :primary_window_minutes, :primary_resets_at,
    :secondary_used_percent, :secondary_window_minutes, :secondary_resets_at,
    :credits_has, :credits_unlimited, :credits_balance, :headers
);

-- name: usage-credits
-- Each job's calls by model since a time, their tokens, and their credits at the price in effect
-- when each was made; a model with no price has no credits.
SELECT
    c.job_id,
    c.model,
    COUNT(*) AS calls,
    SUM(c.input_tokens) AS input_tokens,
    SUM(c.cache_read_tokens) AS cache_read_tokens,
    SUM(c.output_tokens) AS output_tokens,
    SUM((SELECT (
        c.input_tokens * p.input_per_million + c.cache_read_tokens * p.cached_per_million
        + c.output_tokens * p.output_per_million
    ) / 1e6
    FROM model_price AS p
    WHERE p.model = c.model AND julianday(p.effective_from) <= julianday(c.recorded_at)
    ORDER BY p.effective_from DESC LIMIT 1)) AS credits
FROM model_call AS c
WHERE julianday(c.recorded_at) >= julianday(:since)
GROUP BY c.job_id, c.model
ORDER BY credits DESC;

-- name: latest-rate-limit-sample?
SELECT *
FROM rate_limit_sample
WHERE primary_used_percent IS NOT NULL
ORDER BY recorded_at DESC, event_seq DESC
LIMIT 1;

-- name: activation-spend?
-- What one activation has spent: its calls, tokens, cost, model and peak context.
SELECT
    COUNT(*) AS calls,
    COALESCE(SUM(input_tokens), 0) AS input,
    COALESCE(SUM(cache_read_tokens), 0) AS cached,
    COALESCE(SUM(output_tokens), 0) AS output,
    ROUND(COALESCE(SUM(cost_usd), 0), 4) AS cost_usd,
    MAX(model) AS model,
    MAX(context_tokens) AS peak_context
FROM model_call
WHERE activation_id = :activation_id;

-- name: migration_0004_backpressure#
-- The backpressure the provider puts on Pi: each retry Pi starts after a failed request, the HTTP
-- status and error code that caused it, how long it backed off, and how its run of retries ended.
CREATE TABLE provider_retry (
    event_seq INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL,
    activation_id TEXT NOT NULL,
    agent_id TEXT,
    started_at TEXT NOT NULL,
    attempt INTEGER,
    max_attempts INTEGER,
    delay_ms INTEGER,
    status INTEGER,
    code TEXT,
    message TEXT NOT NULL,
    ended_at TEXT,
    success INTEGER
);
CREATE INDEX provider_retry_time ON provider_retry (started_at);
-- The insert's explicit column list names this projection.
-- noqa: disable=AL03
INSERT OR IGNORE INTO provider_retry (
    event_seq, job_id, activation_id, agent_id, started_at, attempt, max_attempts,
    delay_ms, status, code, message
)
SELECT
    e.seq,
    e.job_id,
    e.session_id,
    (
        SELECT agent_id FROM agent_identity
        WHERE session_id = e.session_id
    ),
    COALESCE(json_extract(e.body, '$.recorded_at'), e.created_at),
    json_extract(e.body, '$.attempt'),
    json_extract(e.body, '$.maxAttempts'),
    json_extract(e.body, '$.delayMs'),
    CASE WHEN instr(e.m, 'error (') > 0 THEN CAST(substr(e.m, instr(e.m, 'error (') + 7, 3) AS INTEGER) END,
    CASE
        WHEN instr(e.m, '{') > 0 AND json_valid(substr(e.m, instr(e.m, '{')))
            THEN json_extract(substr(e.m, instr(e.m, '{')), '$.code')
    END,
    COALESCE(substr(e.m, 1, 500), '')
FROM (
    SELECT
        seq,
        job_id,
        session_id,
        created_at,
        body,
        json_extract(body, '$.errorMessage') AS m
    FROM event
    WHERE kind = 'auto_retry_start'
) AS e;
-- noqa: enable=AL03
UPDATE provider_retry SET
    ended_at = (
        SELECT COALESCE(json_extract(x.body, '$.recorded_at'), x.created_at) FROM event AS x
        WHERE
            x.kind = 'auto_retry_end' AND x.session_id = provider_retry.activation_id
            AND x.seq > provider_retry.event_seq
        ORDER BY x.seq
        LIMIT 1
    ),
    success = (
        SELECT json_extract(x.body, '$.success') FROM event AS x
        WHERE
            x.kind = 'auto_retry_end' AND x.session_id = provider_retry.activation_id
            AND x.seq > provider_retry.event_seq
        ORDER BY x.seq
        LIMIT 1
    );

-- name: record-provider-retry!
INSERT OR IGNORE INTO provider_retry (
    event_seq, job_id, activation_id, agent_id, started_at, attempt, max_attempts,
    delay_ms, status, code, message
)
VALUES (
    :event_seq,
    :job_id,
    :activation_id,
    :agent_id,
    :started_at,
    :attempt,
    :max_attempts,
    :delay_ms,
    :status,
    :code,
    :message
);

-- name: close-provider-retries!
-- A run of retries ended: every retry of the activation's that is still open ended with it.
UPDATE provider_retry SET ended_at = :ended_at, success = :success
WHERE activation_id = :activation_id AND ended_at IS NULL;

-- name: backpressure
-- Each job's provider backpressure since a time, by cause: retries, runs of retries, time backed
-- off, and how many runs recovered or gave up. A cause is the provider's error code, or what it
-- said when it gave none (an overload, a dropped connection, a timeout).
SELECT
    job_id,
    status,
    code,
    COALESCE(code, substr(message, 1, 120)) AS cause,
    COUNT(*) AS retries,
    SUM(attempt = 1) AS episodes,
    COALESCE(SUM(delay_ms), 0) AS backoff_ms,
    SUM(attempt = 1 AND success = 1) AS recovered,
    SUM(attempt = 1 AND success = 0) AS gave_up,
    MAX(started_at) AS last_at
FROM provider_retry
WHERE started_at >= :since
GROUP BY job_id, status, cause
ORDER BY retries DESC;

-- name: oplog-activation-costs
SELECT
    activation_id,
    COALESCE(SUM(cost_usd), 0.0) AS cost_usd
FROM model_call
GROUP BY activation_id;

-- name: scoreboard-spend
-- What model calls cost, all jobs, in each UTC hour since :since, for the scoreboard.
SELECT substr(recorded_at, 1, 13) AS hour, COALESCE(SUM(cost_usd), 0.0) AS cost_usd, COUNT(*) AS calls
FROM model_call
WHERE recorded_at >= :since
GROUP BY hour
ORDER BY hour;

-- name: migration_0006_model_call_window#
-- recorded_at can be ISO with offsets or SQLite UTC text. Index the same instant used by the range query.
CREATE INDEX model_call_window ON model_call (julianday(recorded_at));

-- name: scoreboard-model-traffic
-- Pi has already normalized provider usage into disjoint uncached, cache-read and cache-write
-- input buckets. Reasoning, when reported, is a subset of output, not a fourth traffic bucket.
SELECT
    provider,
    model,
    SUM(input_tokens + cache_read_tokens + cache_write_tokens) AS tokens_up,
    SUM(output_tokens) AS tokens_down,
    SUM(cache_read_tokens) AS cache_read_tokens,
    SUM(cache_write_tokens) AS cache_write_tokens,
    SUM(reasoning_tokens) AS reasoning_tokens
FROM model_call
WHERE julianday(recorded_at) BETWEEN julianday(:since) AND julianday(:until)
GROUP BY provider, model
ORDER BY tokens_up DESC, tokens_down DESC, provider ASC, model ASC;
