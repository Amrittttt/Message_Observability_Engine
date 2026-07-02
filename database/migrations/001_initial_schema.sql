-- Message Observability Engine - PostgreSQL Schema
-- Chosen over ClickHouse/Kafka/ES for: ACID guarantees on lifecycle state,
-- rich relational queries for failure detection, mature ops tooling, and
-- sufficient write throughput for chatbot-scale event tracking (~10K events/sec).

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pg_trgm";

-- Enum types for lifecycle tracking
DO $$ BEGIN
  CREATE TYPE lifecycle_status AS ENUM (
    'RECEIVED_BY_GATEWAY',
    'PUBLISHED_TO_QUEUE',
    'CONSUMED_BY_BACKEND',
    'PROCESSING_STARTED',
    'PROCESSING_COMPLETED',
    'CHUNK_CREATED',
    'CHUNK_EMITTED',
    'DELIVERED_TO_GATEWAY',
    'DELIVERED_TO_CLIENT',
    'ACK_RECEIVED',
    'FAILED',
    'TIMEOUT'
  );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE entity_type AS ENUM ('MESSAGE', 'CHUNK');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE failure_stage AS ENUM (
    'GATEWAY_RECEIVE',
    'GATEWAY_PUBLISH',
    'BACKEND_CONSUME',
    'BACKEND_PROCESSING',
    'CHUNK_EMISSION',
    'GATEWAY_DELIVERY',
    'CLIENT_DELIVERY',
    'ACK_MISSING',
    'UNKNOWN'
  );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE retry_status AS ENUM (
    'PENDING',
    'IN_PROGRESS',
    'COMPLETED',
    'EXHAUSTED',
    'DLQ'
  );
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

-- Core message registry (one row per user message)
CREATE TABLE IF NOT EXISTS messages (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  message_id          UUID NOT NULL UNIQUE,
  conversation_id     UUID NOT NULL,
  total_expected_chunks INT DEFAULT 0,
  current_status      lifecycle_status NOT NULL DEFAULT 'RECEIVED_BY_GATEWAY',
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at        TIMESTAMPTZ,
  metadata            JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_messages_conversation ON messages(conversation_id);
CREATE INDEX IF NOT EXISTS idx_messages_status ON messages(current_status);
CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_messages_stuck ON messages(current_status, updated_at)
  WHERE current_status NOT IN ('ACK_RECEIVED', 'FAILED', 'TIMEOUT', 'PROCESSING_COMPLETED');

-- Chunk registry (one row per AI response chunk)
CREATE TABLE IF NOT EXISTS chunks (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  chunk_id            UUID NOT NULL UNIQUE,
  message_id          UUID NOT NULL REFERENCES messages(message_id) ON DELETE CASCADE,
  conversation_id     UUID NOT NULL,
  chunk_sequence      INT NOT NULL,
  total_chunks        INT NOT NULL,
  current_status      lifecycle_status NOT NULL DEFAULT 'CHUNK_CREATED',
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  ack_received_at     TIMESTAMPTZ,
  metadata            JSONB DEFAULT '{}'::jsonb,
  UNIQUE(message_id, chunk_sequence)
);

CREATE INDEX IF NOT EXISTS idx_chunks_message ON chunks(message_id);
CREATE INDEX IF NOT EXISTS idx_chunks_status ON chunks(current_status);
CREATE INDEX IF NOT EXISTS idx_chunks_stuck ON chunks(current_status, updated_at)
  WHERE current_status NOT IN ('ACK_RECEIVED', 'FAILED', 'TIMEOUT');

-- Append-only lifecycle event log (source of truth for audit trail)
CREATE TABLE IF NOT EXISTS lifecycle_events (
  id                  BIGSERIAL PRIMARY KEY,
  event_id            UUID NOT NULL DEFAULT uuid_generate_v4(),
  conversation_id     UUID NOT NULL,
  message_id          UUID NOT NULL,
  chunk_id            UUID,
  entity_type         entity_type NOT NULL,
  status              lifecycle_status NOT NULL,
  source_service      VARCHAR(64) NOT NULL,
  idempotency_key     VARCHAR(256),
  metadata            JSONB DEFAULT '{}'::jsonb,
  event_timestamp     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idempotency
  ON lifecycle_events(idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_message ON lifecycle_events(message_id, event_timestamp);
CREATE INDEX IF NOT EXISTS idx_events_chunk ON lifecycle_events(chunk_id) WHERE chunk_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_events_status ON lifecycle_events(status, event_timestamp);
CREATE INDEX IF NOT EXISTS idx_events_conversation ON lifecycle_events(conversation_id, event_timestamp);

-- Detected failures with root-cause stage
CREATE TABLE IF NOT EXISTS failures (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  conversation_id     UUID NOT NULL,
  message_id          UUID NOT NULL,
  chunk_id            UUID,
  entity_type         entity_type NOT NULL,
  failure_stage       failure_stage NOT NULL,
  rule_name           VARCHAR(128) NOT NULL,
  last_seen_status    lifecycle_status NOT NULL,
  expected_status     lifecycle_status NOT NULL,
  detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  resolved_at         TIMESTAMPTZ,
  metadata            JSONB DEFAULT '{}'::jsonb,
  UNIQUE(message_id, chunk_id, failure_stage, rule_name)
);

CREATE INDEX IF NOT EXISTS idx_failures_stage ON failures(failure_stage, detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_failures_unresolved ON failures(detected_at DESC)
  WHERE resolved_at IS NULL;

-- Retry queue with exponential backoff
CREATE TABLE IF NOT EXISTS retry_queue (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  message_id          UUID NOT NULL,
  chunk_id            UUID,
  conversation_id     UUID NOT NULL,
  failure_stage       failure_stage NOT NULL,
  retry_count         INT NOT NULL DEFAULT 0,
  max_retries         INT NOT NULL DEFAULT 5,
  next_retry_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  status              retry_status NOT NULL DEFAULT 'PENDING',
  last_error          TEXT,
  payload             JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_retry_pending ON retry_queue(next_retry_at)
  WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS idx_retry_message ON retry_queue(message_id);

-- Dead letter queue for exhausted retries
CREATE TABLE IF NOT EXISTS dead_letter_queue (
  id                  UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  message_id          UUID NOT NULL,
  chunk_id            UUID,
  conversation_id     UUID NOT NULL,
  failure_stage       failure_stage NOT NULL,
  original_payload    JSONB NOT NULL,
  retry_count         INT NOT NULL,
  final_error         TEXT,
  moved_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  metadata            JSONB DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_dlq_moved ON dead_letter_queue(moved_at DESC);

-- Client acknowledgments
CREATE TABLE IF NOT EXISTS client_acks (
  id                  BIGSERIAL PRIMARY KEY,
  conversation_id     UUID NOT NULL,
  message_id          UUID NOT NULL,
  chunk_id            UUID NOT NULL,
  client_id           VARCHAR(256) NOT NULL,
  ack_timestamp       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE(chunk_id, client_id)
);

CREATE INDEX IF NOT EXISTS idx_acks_message ON client_acks(message_id);

-- Pipeline latency snapshots (materialized for dashboard queries)
CREATE TABLE IF NOT EXISTS pipeline_latency (
  id                  BIGSERIAL PRIMARY KEY,
  message_id          UUID NOT NULL,
  chunk_id            UUID,
  stage_from          lifecycle_status NOT NULL,
  stage_to            lifecycle_status NOT NULL,
  latency_ms          INT NOT NULL,
  recorded_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_latency_recorded ON pipeline_latency(recorded_at DESC);
CREATE INDEX IF NOT EXISTS idx_latency_stages ON pipeline_latency(stage_from, stage_to);

-- Updated_at trigger
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
  NEW.updated_at = NOW();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS messages_updated_at ON messages;
CREATE TRIGGER messages_updated_at
  BEFORE UPDATE ON messages FOR EACH ROW EXECUTE PROCEDURE update_updated_at();

DROP TRIGGER IF EXISTS chunks_updated_at ON chunks;
CREATE TRIGGER chunks_updated_at
  BEFORE UPDATE ON chunks FOR EACH ROW EXECUTE PROCEDURE update_updated_at();

DROP TRIGGER IF EXISTS retry_queue_updated_at ON retry_queue;
CREATE TRIGGER retry_queue_updated_at
  BEFORE UPDATE ON retry_queue FOR EACH ROW EXECUTE PROCEDURE update_updated_at();
