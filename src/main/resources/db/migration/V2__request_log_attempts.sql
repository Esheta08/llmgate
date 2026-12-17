-- Phase 4: a request may now try several models (retries, fallbacks).
ALTER TABLE request_log
    ADD COLUMN attempts       INT  NOT NULL DEFAULT 1,  -- calls made, including retries and fallbacks
    ADD COLUMN fallback_from  TEXT,                     -- the model the client asked for, if another one answered
    ADD COLUMN attempt_detail TEXT;                     -- e.g. "gpt-oss-20b:error(rate_limit_exceeded,152ms), gemini-flash-lite:success(812ms)"

CREATE INDEX request_log_fallback_idx ON request_log (created_at DESC) WHERE fallback_from IS NOT NULL;
