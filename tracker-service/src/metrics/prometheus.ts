import { Registry, Counter, Histogram, Gauge, collectDefaultMetrics } from 'prom-client';

export const register = new Registry();
collectDefaultMetrics({ register });

export const eventsIngestedTotal = new Counter({
  name: 'moe_events_ingested_total',
  help: 'Total lifecycle events ingested',
  labelNames: ['status', 'source_service', 'entity_type'] as const,
  registers: [register],
});

export const eventsIngestDuration = new Histogram({
  name: 'moe_events_ingest_duration_seconds',
  help: 'Event ingestion latency',
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [register],
});

export const failuresDetectedTotal = new Counter({
  name: 'moe_failures_detected_total',
  help: 'Total failures detected by failure detector',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const failuresByStage = new Counter({
  name: 'moe_failures_by_stage_total',
  help: 'Failures grouped by pipeline stage',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const timeoutsDetectedTotal = new Counter({
  name: 'moe_timeouts_detected_total',
  help: 'Timeout events detected',
  labelNames: ['rule'] as const,
  registers: [register],
});

export const droppedMessagesTotal = new Counter({
  name: 'moe_dropped_messages_total',
  help: 'Messages/chunks confirmed dropped',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const pipelineLatencyMs = new Histogram({
  name: 'moe_pipeline_latency_ms',
  help: 'End-to-end pipeline stage latency in milliseconds',
  labelNames: ['stage_from', 'stage_to'] as const,
  buckets: [10, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000],
  registers: [register],
});

export const deliveryCompletionRate = new Gauge({
  name: 'moe_delivery_completion_rate',
  help: 'DELIVERED_TO_CLIENT / expected_chunks across finalized messages (last hour)',
  registers: [register],
});

export const ackCompletionRate = new Gauge({
  name: 'moe_ack_completion_rate',
  help: 'ACK_RECEIVED / expected_chunks across finalized messages (last hour)',
  registers: [register],
});

/** @deprecated Use moe_delivery_completion_rate and moe_ack_completion_rate */
export const chunkCompletionRate = new Gauge({
  name: 'moe_chunk_completion_rate',
  help: 'Deprecated: alias of moe_ack_completion_rate',
  registers: [register],
});

export const activeStuckMessages = new Gauge({
  name: 'moe_active_stuck_messages',
  help: 'Messages currently in non-terminal stuck state',
  registers: [register],
});

export const retriesAttemptedTotal = new Counter({
  name: 'moe_retries_attempted_total',
  help: 'Retry attempts dispatched',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const retriesExhaustedTotal = new Counter({
  name: 'moe_retries_exhausted_total',
  help: 'Retries exhausted (moved to DLQ)',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const dlqMessagesTotal = new Counter({
  name: 'moe_dlq_messages_total',
  help: 'Messages moved to dead letter queue',
  labelNames: ['stage'] as const,
  registers: [register],
});

export const acksReceivedTotal = new Counter({
  name: 'moe_acks_received_total',
  help: 'Client acknowledgments received',
  registers: [register],
});

export const messageHealthScore = new Histogram({
  name: 'moe_message_health_score',
  help: 'Message health score distribution (0-100)',
  labelNames: ['grade', 'is_final'] as const,
  buckets: [0, 10, 25, 50, 75, 90, 95, 100],
  registers: [register],
});

export const fleetHealthScoreP50 = new Gauge({
  name: 'moe_fleet_health_score_p50',
  help: 'Fleet median message health score (last hour)',
  registers: [register],
});

export const fleetHealthScoreP95 = new Gauge({
  name: 'moe_fleet_health_score_p95',
  help: 'Fleet p95 message health score (last hour)',
  registers: [register],
});

export const messagesByHealthGrade = new Gauge({
  name: 'moe_messages_by_health_grade',
  help: 'Message count by health grade in last hour',
  labelNames: ['grade'] as const,
  registers: [register],
});

export const messagesByAlertPriority = new Gauge({
  name: 'moe_messages_by_alert_priority',
  help: 'Message count by SRE alert priority derived from health score',
  labelNames: ['priority'] as const,
  registers: [register],
});
