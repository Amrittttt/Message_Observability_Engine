import { Registry, Counter, Histogram, collectDefaultMetrics } from 'prom-client';

export const register = new Registry();
collectDefaultMetrics({ register, prefix: 'gateway_' });

export const messagesReceived = new Counter({
  name: 'gateway_messages_received_total',
  help: 'User messages received via WebSocket',
  registers: [register],
});

export const messagesPublished = new Counter({
  name: 'gateway_messages_published_total',
  help: 'Messages published to Pub/Sub',
  labelNames: ['status'] as const,
  registers: [register],
});

export const chunksDelivered = new Counter({
  name: 'gateway_chunks_delivered_total',
  help: 'AI chunks delivered to clients',
  labelNames: ['status'] as const,
  registers: [register],
});

export const acksForwarded = new Counter({
  name: 'gateway_acks_forwarded_total',
  help: 'Client ACKs forwarded to tracker',
  registers: [register],
});

export const publishLatency = new Histogram({
  name: 'gateway_publish_latency_ms',
  help: 'Time to publish message to Redis Pub/Sub',
  buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000],
  registers: [register],
});

export const deliveryLatency = new Histogram({
  name: 'gateway_delivery_latency_ms',
  help: 'Time to deliver chunk to client socket',
  buckets: [1, 5, 10, 25, 50, 100, 250, 500, 1000],
  registers: [register],
});
