-- Stream-aware lifecycle: unknown chunk count until STREAM_COMPLETE

ALTER TYPE lifecycle_status ADD VALUE IF NOT EXISTS 'STREAMING';
ALTER TYPE lifecycle_status ADD VALUE IF NOT EXISTS 'STREAM_COMPLETE';

ALTER TYPE failure_stage ADD VALUE IF NOT EXISTS 'STREAM_STALL';
ALTER TYPE failure_stage ADD VALUE IF NOT EXISTS 'INCOMPLETE_STREAM';
ALTER TYPE failure_stage ADD VALUE IF NOT EXISTS 'MISSING_FINAL_CHUNK';

-- Stream state on message registry
ALTER TABLE messages
  ADD COLUMN IF NOT EXISTS stream_open BOOLEAN NOT NULL DEFAULT FALSE,
  ADD COLUMN IF NOT EXISTS final_chunk_count INT,
  ADD COLUMN IF NOT EXISTS last_chunk_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS stream_completed_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS finish_reason VARCHAR(32);

CREATE INDEX IF NOT EXISTS idx_messages_stream_open
  ON messages(stream_open, last_chunk_at)
  WHERE stream_open = TRUE;

CREATE INDEX IF NOT EXISTS idx_messages_stream_complete_pending
  ON messages(stream_completed_at, final_chunk_count)
  WHERE stream_completed_at IS NOT NULL AND current_status != 'FAILED';

-- Track highest chunk sequence seen per message for gap detection
ALTER TABLE chunks
  ADD COLUMN IF NOT EXISTS is_final BOOLEAN DEFAULT FALSE;

ALTER TABLE chunks ALTER COLUMN total_chunks DROP NOT NULL;

COMMENT ON COLUMN messages.stream_open IS 'TRUE between first chunk and STREAM_COMPLETE';
COMMENT ON COLUMN messages.final_chunk_count IS 'Authoritative count set only by STREAM_COMPLETE event';
COMMENT ON COLUMN messages.last_chunk_at IS 'Timestamp of most recent chunk activity; used for inter-chunk idle detection';
