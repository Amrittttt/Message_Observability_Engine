-- Message Health Score persistence

CREATE TABLE IF NOT EXISTS message_health_scores (
  id                  BIGSERIAL PRIMARY KEY,
  message_id          UUID NOT NULL,
  conversation_id     UUID NOT NULL,
  score               NUMERIC(5,1) NOT NULL CHECK (score >= 0 AND score <= 100),
  grade               CHAR(1) NOT NULL CHECK (grade IN ('A','B','C','D','F')),
  alert_priority      VARCHAR(4) NOT NULL DEFAULT 'none',
  is_final            BOOLEAN NOT NULL DEFAULT FALSE,
  breakdown           JSONB NOT NULL DEFAULT '{}'::jsonb,
  factors             JSONB NOT NULL DEFAULT '[]'::jsonb,
  e2e_latency_ms      INT,
  computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_health_message ON message_health_scores(message_id, computed_at DESC);
CREATE INDEX IF NOT EXISTS idx_health_conversation ON message_health_scores(conversation_id, computed_at DESC);
CREATE INDEX IF NOT EXISTS idx_health_score ON message_health_scores(score, computed_at DESC);
CREATE INDEX IF NOT EXISTS idx_health_grade ON message_health_scores(grade, computed_at DESC)
  WHERE is_final = TRUE;

-- Latest score per message (materialized for fast fleet queries)
CREATE UNIQUE INDEX IF NOT EXISTS idx_health_latest ON message_health_scores(message_id, computed_at DESC);
