-- Adaptive per-message timeout deadlines (replaces static LLM thresholds)

ALTER TYPE lifecycle_status ADD VALUE IF NOT EXISTS 'GENERATION_HEARTBEAT';

ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS workload_profile JSONB DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS stage_deadline_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS stream_max_deadline_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS timeout_budget_ms INT,
  ADD COLUMN IF NOT EXISTS timeout_strategy VARCHAR(32),
  ADD COLUMN IF NOT EXISTS last_heartbeat_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS heartbeat_extension_count INT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS observed_avg_inter_chunk_ms INT,
  ADD COLUMN IF NOT EXISTS chunks_received_count INT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_messages_stage_deadline
  ON messages(stage_deadline_at)
  WHERE stage_deadline_at IS NOT NULL
    AND stream_completed_at IS NULL
    AND current_status NOT IN ('FAILED', 'TIMEOUT', 'STREAM_COMPLETE');

-- Rolling stage latency percentiles for historical adaptive timeouts
CREATE TABLE IF NOT EXISTS stage_latency_stats (
  id              SERIAL PRIMARY KEY,
  stage_key       VARCHAR(64) NOT NULL UNIQUE,
  p50_ms          INT NOT NULL,
  p95_ms          INT NOT NULL,
  p99_ms          INT NOT NULL,
  sample_count    INT NOT NULL,
  computed_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON COLUMN messages.stage_deadline_at IS 'Adaptive per-message deadline; recalculated on workload, chunk, heartbeat events';
COMMENT ON COLUMN messages.workload_profile IS 'prompt_tokens, rag_doc_count etc. from backend at PROCESSING_STARTED';
