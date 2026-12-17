-- One row per request that reached the chat pipeline: the source of truth for
-- cost reports, debugging and (Phase 5) cache savings. Metrics in Prometheus are
-- aggregates; this table keeps every individual request.
CREATE TABLE request_log (
    id                UUID PRIMARY KEY,
    created_at        TIMESTAMPTZ  NOT NULL,
    api_key_id        TEXT,                       -- filled in from Phase 7
    requested_model   TEXT,                       -- what the client sent in "model"
    model_id          TEXT,                       -- catalog id it resolved to (null if unknown)
    provider          TEXT         NOT NULL,      -- ollama | groq | gemini | gateway (failed before choosing)
    upstream_model    TEXT,                       -- the provider's own model id
    stream            BOOLEAN      NOT NULL,
    outcome           TEXT         NOT NULL,      -- success | error | stream_error | client_disconnect
    http_status       INT          NOT NULL,
    error_code        TEXT,
    error_message     TEXT,
    finish_reason     TEXT,
    prompt_tokens     INT,
    completion_tokens INT,
    cost_usd          NUMERIC(14, 8),             -- null when the model has no price
    latency_ms        BIGINT       NOT NULL,
    ttft_ms           BIGINT,                     -- time to first token, streams only
    cache             TEXT         NOT NULL DEFAULT 'none'  -- none | exact | semantic (Phase 5)
);

CREATE INDEX request_log_created_at_idx ON request_log (created_at DESC);
CREATE INDEX request_log_model_created_at_idx ON request_log (model_id, created_at DESC);
CREATE INDEX request_log_errors_idx ON request_log (created_at DESC) WHERE outcome <> 'success';
