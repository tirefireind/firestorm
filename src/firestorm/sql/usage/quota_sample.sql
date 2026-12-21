-- name: migration_0007_quota_sample#
-- Subscription quotas and balances, read on a timer by pi-usage through a headless Pi rather than
-- from the headers of whatever a worker happened to call. One row per provider per sample, whether
-- or not the reading succeeded, so a lapsed login shows as an error, not as a gap. `account` is
-- pi-usage's SHA-256 fingerprint of the login, never a credential.
CREATE TABLE quota_sample (
    sample_id INTEGER PRIMARY KEY,
    sampled_at TEXT NOT NULL,
    provider TEXT NOT NULL,
    family TEXT NOT NULL,
    account TEXT,
    plan TEXT,
    error TEXT,
    details TEXT NOT NULL DEFAULT '[]'
);
CREATE INDEX quota_sample_provider_time ON quota_sample (provider, sampled_at);
-- Each quota window a reading reported: how much of it is used and when it resets.
CREATE TABLE quota_window_sample (
    sample_id INTEGER NOT NULL REFERENCES quota_sample (sample_id),
    window_id TEXT,
    label TEXT NOT NULL,
    window_group TEXT,
    used_percent REAL NOT NULL,
    resets_at TEXT
);
CREATE INDEX quota_window_sample_sample ON quota_window_sample (sample_id);
-- Each prepaid balance or credit count a reading reported.
CREATE TABLE quota_balance_sample (
    sample_id INTEGER NOT NULL REFERENCES quota_sample (sample_id),
    label TEXT NOT NULL,
    amount REAL NOT NULL,
    currency TEXT NOT NULL
);
CREATE INDEX quota_balance_sample_sample ON quota_balance_sample (sample_id);

-- name: record-quota-sample<!
INSERT INTO quota_sample (sampled_at, provider, family, account, plan, error, details)
VALUES (:sampled_at, :provider, :family, :account, :plan, :error, :details);

-- name: record-quota-window!
INSERT INTO quota_window_sample (sample_id, window_id, label, window_group, used_percent, resets_at)
VALUES (:sample_id, :window_id, :label, :window_group, :used_percent, :resets_at);

-- name: record-quota-balance!
INSERT INTO quota_balance_sample (sample_id, label, amount, currency)
VALUES (:sample_id, :label, :amount, :currency);

-- name: latest-quota-samples
-- Each provider's most recent reading, with its windows and balances as JSON arrays.
SELECT
    s.sample_id,
    s.sampled_at,
    s.provider,
    s.family,
    s.account,
    s.plan,
    s.error,
    s.details,
    (
        SELECT json_group_array(json_object(
            'id', w.window_id, 'label', w.label, 'group', w.window_group,
            'used_percent', w.used_percent, 'resets_at', w.resets_at
        ))
        FROM quota_window_sample AS w WHERE w.sample_id = s.sample_id
    ) AS windows,
    (
        SELECT json_group_array(json_object('label', b.label, 'amount', b.amount, 'currency', b.currency))
        FROM quota_balance_sample AS b WHERE b.sample_id = s.sample_id
    ) AS balances
FROM quota_sample AS s
-- Group history once, then fetch only the latest committed row per provider.
-- Errors are readings too, and insertion order wins even if the clock went back.
WHERE s.sample_id IN (SELECT MAX(q.sample_id) FROM quota_sample AS q GROUP BY q.provider)
ORDER BY s.provider;
