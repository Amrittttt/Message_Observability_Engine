/**
 * Lifecycle states — three backend phases for precise root-cause attribution:
 *
 * 1. GENERATION:  PROCESSING_STARTED → STREAMING → PROCESSING_COMPLETED
 * 2. EMISSION:    EMISSION_STARTED → CHUNK_EMITTED (per chunk) → EMISSION_COMPLETED
 * 3. DELIVERY:    DELIVERED_TO_GATEWAY → DELIVERED_TO_CLIENT → ACK_RECEIVED
 *
 * STREAM_COMPLETE is the client-facing stream boundary (final_chunk_count).
 * CHUNK_CREATED = single chunk materialized in backend memory (generation sub-step).
 */
export enum LifecycleStatus {
  RECEIVED_BY_GATEWAY = 'RECEIVED_BY_GATEWAY',
  PUBLISHED_TO_QUEUE = 'PUBLISHED_TO_QUEUE',
  CONSUMED_BY_BACKEND = 'CONSUMED_BY_BACKEND',
  // --- Generation phase (LLM / RAG) ---
  PROCESSING_STARTED = 'PROCESSING_STARTED',
  STREAMING = 'STREAMING',
  GENERATION_HEARTBEAT = 'GENERATION_HEARTBEAT',
  /** All response chunks materialized in backend memory; generation succeeded */
  PROCESSING_COMPLETED = 'PROCESSING_COMPLETED',
  // --- Emission phase (backend → Redis/socket adapter) ---
  /** Backend begins publishing chunks to Redis */
  EMISSION_STARTED = 'EMISSION_STARTED',
  /** All chunks published to Redis; emission succeeded */
  EMISSION_COMPLETED = 'EMISSION_COMPLETED',
  // --- Stream boundary ---
  STREAM_COMPLETE = 'STREAM_COMPLETE',
  // --- Per-chunk sub-states ---
  /** Chunk generated in backend memory (generation) */
  CHUNK_CREATED = 'CHUNK_CREATED',
  /** Chunk published to Redis (emission) */
  CHUNK_EMITTED = 'CHUNK_EMITTED',
  // --- Delivery phase ---
  DELIVERED_TO_GATEWAY = 'DELIVERED_TO_GATEWAY',
  DELIVERED_TO_CLIENT = 'DELIVERED_TO_CLIENT',
  ACK_RECEIVED = 'ACK_RECEIVED',
  FAILED = 'FAILED',
  TIMEOUT = 'TIMEOUT',
}

/** Backend-declared reason the stream ended */
export type StreamFinishReason = 'stop' | 'length' | 'error' | 'cancelled';

/** Failure stage classification for root-cause analysis */
export enum FailureStage {
  GATEWAY_RECEIVE = 'GATEWAY_RECEIVE',
  GATEWAY_PUBLISH = 'GATEWAY_PUBLISH',
  BACKEND_CONSUME = 'BACKEND_CONSUME',
  BACKEND_PROCESSING = 'BACKEND_PROCESSING',
  /** Generation done but emission never began (crash between phases) */
  EMISSION_NEVER_STARTED = 'EMISSION_NEVER_STARTED',
  /** Emission began but did not complete all chunks */
  EMISSION_FAILURE = 'EMISSION_FAILURE',
  CHUNK_EMISSION = 'CHUNK_EMISSION',
  GATEWAY_DELIVERY = 'GATEWAY_DELIVERY',
  CLIENT_DELIVERY = 'CLIENT_DELIVERY',
  ACK_MISSING = 'ACK_MISSING',
  /** Inter-chunk gap exceeded while stream still open (no STREAM_COMPLETE) */
  STREAM_STALL = 'STREAM_STALL',
  /** STREAM_COMPLETE received but emitted/delivered chunk count < final_chunk_count */
  INCOMPLETE_STREAM = 'INCOMPLETE_STREAM',
  /** Specific chunk sequence missing after stream closed */
  MISSING_FINAL_CHUNK = 'MISSING_FINAL_CHUNK',
  UNKNOWN = 'UNKNOWN',
}

export enum EntityType {
  MESSAGE = 'MESSAGE',
  CHUNK = 'CHUNK',
}

export enum RetryStatus {
  PENDING = 'PENDING',
  IN_PROGRESS = 'IN_PROGRESS',
  COMPLETED = 'COMPLETED',
  EXHAUSTED = 'EXHAUSTED',
  DLQ = 'DLQ',
}

export interface TrackEventPayload {
  conversation_id: string;
  message_id: string;
  chunk_id?: string | null;
  entity_type: EntityType;
  status: LifecycleStatus;
  total_expected_chunks?: number;
  chunk_sequence?: number;
  metadata?: Record<string, unknown>;
  idempotency_key?: string;
  source_service: string;
  timestamp?: string;
}

export interface AckPayload {
  conversation_id: string;
  message_id: string;
  chunk_id: string;
  client_id: string;
  timestamp?: string;
}

export interface UserMessagePayload {
  conversation_id: string;
  message_id: string;
  content: string;
  client_id: string;
  timestamp?: string;
}

export interface ChunkPayload {
  conversation_id: string;
  message_id: string;
  chunk_id: string;
  /** Monotonic sequence; total count unknown until STREAM_COMPLETE */
  chunk_sequence: number;
  /** Only present after STREAM_COMPLETE; omit during live streaming */
  total_chunks?: number;
  /** True on the last chunk when backend knows it's final before STREAM_COMPLETE event */
  is_final?: boolean;
  content: string;
}

export interface StreamCompletePayload {
  conversation_id: string;
  message_id: string;
  final_chunk_count: number;
  finish_reason: StreamFinishReason;
  metadata?: Record<string, unknown>;
}

export interface PubSubEnvelope {
  type: 'USER_MESSAGE';
  payload: UserMessagePayload;
  trace_id: string;
  published_at: string;
}

export interface FailureDetectionRule {
  name: string;
  from_status: LifecycleStatus;
  missing_status: LifecycleStatus;
  timeout_ms: number;
  failure_stage: FailureStage;
  entity_type: EntityType;
}

export const FAILURE_DETECTION_RULES: FailureDetectionRule[] = [
  {
    name: 'gateway_publish_timeout',
    from_status: LifecycleStatus.RECEIVED_BY_GATEWAY,
    missing_status: LifecycleStatus.PUBLISHED_TO_QUEUE,
    timeout_ms: 2000,
    failure_stage: FailureStage.GATEWAY_PUBLISH,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'backend_consume_timeout',
    from_status: LifecycleStatus.PUBLISHED_TO_QUEUE,
    missing_status: LifecycleStatus.CONSUMED_BY_BACKEND,
    timeout_ms: 5000,
    failure_stage: FailureStage.BACKEND_CONSUME,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'backend_first_chunk_timeout',
    from_status: LifecycleStatus.PROCESSING_STARTED,
    missing_status: LifecycleStatus.STREAMING,
    timeout_ms: 0, // adaptive — see TimeoutManager; 0 = skip static rule
    failure_stage: FailureStage.BACKEND_PROCESSING,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'consumed_not_processed',
    from_status: LifecycleStatus.CONSUMED_BY_BACKEND,
    missing_status: LifecycleStatus.PROCESSING_STARTED,
    timeout_ms: 5000,
    failure_stage: FailureStage.BACKEND_PROCESSING,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'emission_never_started',
    from_status: LifecycleStatus.PROCESSING_COMPLETED,
    missing_status: LifecycleStatus.EMISSION_STARTED,
    timeout_ms: 5000,
    failure_stage: FailureStage.EMISSION_NEVER_STARTED,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'emission_incomplete',
    from_status: LifecycleStatus.EMISSION_STARTED,
    missing_status: LifecycleStatus.EMISSION_COMPLETED,
    timeout_ms: 10_000,
    failure_stage: FailureStage.EMISSION_FAILURE,
    entity_type: EntityType.MESSAGE,
  },
  {
    name: 'chunk_emission_timeout',
    from_status: LifecycleStatus.CHUNK_CREATED,
    missing_status: LifecycleStatus.CHUNK_EMITTED,
    timeout_ms: 3000,
    failure_stage: FailureStage.CHUNK_EMISSION,
    entity_type: EntityType.CHUNK,
  },
  {
    name: 'gateway_delivery_timeout',
    from_status: LifecycleStatus.CHUNK_EMITTED,
    missing_status: LifecycleStatus.DELIVERED_TO_GATEWAY,
    timeout_ms: 2000,
    failure_stage: FailureStage.GATEWAY_DELIVERY,
    entity_type: EntityType.CHUNK,
  },
  {
    name: 'client_delivery_timeout',
    from_status: LifecycleStatus.DELIVERED_TO_GATEWAY,
    missing_status: LifecycleStatus.DELIVERED_TO_CLIENT,
    timeout_ms: 3000,
    failure_stage: FailureStage.CLIENT_DELIVERY,
    entity_type: EntityType.CHUNK,
  },
  {
    name: 'ack_missing_timeout',
    from_status: LifecycleStatus.DELIVERED_TO_CLIENT,
    missing_status: LifecycleStatus.ACK_RECEIVED,
    timeout_ms: 10000,
    failure_stage: FailureStage.ACK_MISSING,
    entity_type: EntityType.CHUNK,
  },
];

/** Pipeline stage order for latency measurement */
export const LIFECYCLE_ORDER: LifecycleStatus[] = [
  LifecycleStatus.RECEIVED_BY_GATEWAY,
  LifecycleStatus.PUBLISHED_TO_QUEUE,
  LifecycleStatus.CONSUMED_BY_BACKEND,
  LifecycleStatus.PROCESSING_STARTED,
  LifecycleStatus.STREAMING,
  LifecycleStatus.PROCESSING_COMPLETED,
  LifecycleStatus.EMISSION_STARTED,
  LifecycleStatus.CHUNK_CREATED,
  LifecycleStatus.CHUNK_EMITTED,
  LifecycleStatus.EMISSION_COMPLETED,
  LifecycleStatus.DELIVERED_TO_GATEWAY,
  LifecycleStatus.DELIVERED_TO_CLIENT,
  LifecycleStatus.ACK_RECEIVED,
  LifecycleStatus.STREAM_COMPLETE,
];

/** Generation phase terminal states */
export const GENERATION_PHASE_STATES = [
  LifecycleStatus.PROCESSING_STARTED,
  LifecycleStatus.STREAMING,
  LifecycleStatus.GENERATION_HEARTBEAT,
  LifecycleStatus.PROCESSING_COMPLETED,
] as const;

/** Emission phase states */
export const EMISSION_PHASE_STATES = [
  LifecycleStatus.EMISSION_STARTED,
  LifecycleStatus.CHUNK_EMITTED,
  LifecycleStatus.EMISSION_COMPLETED,
] as const;

/**
 * @deprecated Use ADAPTIVE_TIMEOUT_CONFIG + TimeoutCalculator for LLM stages.
 * Retained as post-complete delivery bound only.
 */
export const STREAM_DETECTION_CONFIG = {
  post_complete_delivery_ms: 15_000,
  max_stream_duration_ms: 600_000,
} as const;
