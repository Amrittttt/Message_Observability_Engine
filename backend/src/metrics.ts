import { Registry, Counter, Histogram, Gauge, collectDefaultMetrics } from 'prom-client';

export const register = new Registry();
collectDefaultMetrics({ register, prefix: 'backend_' });

export const messagesConsumed = new Counter({
  name: 'backend_messages_consumed_total',
  help: 'Messages consumed from Pub/Sub',
  registers: [register],
});

export const processingStarted = new Counter({
  name: 'backend_processing_started_total',
  help: 'Processing jobs started',
  registers: [register],
});

export const processingCompleted = new Counter({
  name: 'backend_processing_completed_total',
  help: 'Processing jobs completed',
  labelNames: ['status'] as const,
  registers: [register],
});

export const chunksCreated = new Counter({
  name: 'backend_chunks_created_total',
  help: 'AI response chunks created',
  registers: [register],
});

export const chunksEmitted = new Counter({
  name: 'backend_chunks_emitted_total',
  help: 'Chunks emitted to Redis',
  labelNames: ['status'] as const,
  registers: [register],
});

export const processingDuration = new Histogram({
  name: 'backend_processing_duration_ms',
  help: 'Total message processing time',
  buckets: [100, 500, 1000, 2500, 5000, 10000, 30000, 60000],
  registers: [register],
});

export const activeProcessingJobs = new Gauge({
  name: 'backend_active_processing_jobs',
  help: 'Currently processing messages',
  registers: [register],
});
