-- Phase 7: who may call the gateway, and how much.
CREATE TABLE api_keys (
    id                 TEXT PRIMARY KEY,               -- public id, e.g. key_3f9a...; safe to log
    name               TEXT        NOT NULL,
    key_hash           TEXT        NOT NULL UNIQUE,    -- SHA-256 of the key. The key itself is never stored.
    key_prefix         TEXT        NOT NULL,           -- first characters, so people can recognise a key
    rpm                INT,                            -- requests per minute    (null = no limit)
    tpm                INT,                            -- LLM tokens per minute  (null = no limit)
    monthly_budget_usd NUMERIC(14, 8),                 -- per UTC calendar month (null = no limit)
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at         TIMESTAMPTZ
);

-- Running totals for budgets. request_log can't serve here: it drops rows under pressure, by design.
CREATE TABLE api_key_usage (
    key_id    TEXT           NOT NULL REFERENCES api_keys (id),
    month     TEXT           NOT NULL,                 -- UTC, e.g. 2026-12
    requests  BIGINT         NOT NULL DEFAULT 0,       -- answered by a model; cache hits are free and not counted
    tokens    BIGINT         NOT NULL DEFAULT 0,
    spent_usd NUMERIC(18, 9) NOT NULL DEFAULT 0,
    PRIMARY KEY (key_id, month)
);

CREATE INDEX request_log_api_key_idx ON request_log (api_key_id, created_at DESC);
