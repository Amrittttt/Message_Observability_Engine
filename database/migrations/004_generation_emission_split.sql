-- Separate generation (PROCESSING_COMPLETED) from emission (EMISSION_STARTED/COMPLETED)

ALTER TYPE lifecycle_status ADD VALUE IF NOT EXISTS 'EMISSION_STARTED';
ALTER TYPE lifecycle_status ADD VALUE IF NOT EXISTS 'EMISSION_COMPLETED';

ALTER TYPE failure_stage ADD VALUE IF NOT EXISTS 'EMISSION_FAILURE';
ALTER TYPE failure_stage ADD VALUE IF NOT EXISTS 'EMISSION_NEVER_STARTED';

ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS chunks_generated_count INT,
  ADD COLUMN IF NOT EXISTS chunks_emitted_count INT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS processing_completed_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS emission_started_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS emission_completed_at TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_messages_emission_gap
  ON messages(processing_completed_at)
  WHERE processing_completed_at IS NOT NULL
    AND emission_started_at IS NULL
    AND current_status NOT IN ('FAILED', 'TIMEOUT');

COMMENT ON COLUMN messages.chunks_generated_count IS 'Chunks materialized in backend memory at PROCESSING_COMPLETED';
COMMENT ON COLUMN messages.chunks_emitted_count IS 'Chunks successfully published to Redis at EMISSION_COMPLETED';
