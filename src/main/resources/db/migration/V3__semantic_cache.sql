-- Phase 5: semantic cache (pgvector) and cache facts in request_log.

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE semantic_cache (
    id              UUID PRIMARY KEY,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    -- Vectors from different embedding models are not comparable: lookups filter on the model.
    embedding_model TEXT NOT NULL,
    -- Only answers for the same model, system prompt and sampling settings may be reused.
    model_id        TEXT NOT NULL,
    context_hash    TEXT NOT NULL,
    -- Numbers, names and quoted text of the prompt (PromptGuard): must match exactly, so
    -- "capital of France" never gets the answer for "capital of Germany".
    guard_key       TEXT NOT NULL,
    prompt          TEXT NOT NULL,
    embedding       vector(768) NOT NULL,
    answer          JSONB NOT NULL,
    hits            INT NOT NULL DEFAULT 0,
    last_hit_at     TIMESTAMPTZ
);

-- Most lookups narrow to a handful of rows by these columns, then compare vectors exactly.
CREATE INDEX semantic_cache_scope ON semantic_cache (embedding_model, model_id, context_hash, guard_key);
-- For scopes with many rows: approximate nearest neighbour by cosine distance.
CREATE INDEX semantic_cache_embedding ON semantic_cache USING hnsw (embedding vector_cosine_ops);
CREATE INDEX semantic_cache_expires ON semantic_cache (expires_at);

-- With a WHERE filter, a plain HNSW scan can return fewer rows than exist (it filters after picking
-- its candidates). pgvector 0.8's iterative scan keeps searching until the filter is satisfied.
DO $$
BEGIN
    EXECUTE format('ALTER DATABASE %I SET hnsw.iterative_scan = relaxed_order', current_database());
END $$;

ALTER TABLE request_log
    ADD COLUMN cache_similarity REAL,
    ADD COLUMN cost_saved_usd   NUMERIC(14, 8);

-- "How much did the cache save today?"
CREATE INDEX request_log_cache_hits ON request_log (created_at) WHERE cache LIKE 'hit-%';
