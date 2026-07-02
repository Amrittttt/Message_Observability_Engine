import express from 'express';
import cors from 'cors';
import { Pool } from 'pg';
import Redis from 'ioredis';
import { StructuredLogger } from '@moe/shared';
import { EventStore } from './services/event-store';
import { FailureDetector } from './services/failure-detector';
import { RetryWorker } from './services/retry-worker';
import { createRoutes } from './api/routes';
import { requestLoggingMiddleware, errorHandlerMiddleware } from './middleware/logging';
import { register } from './metrics/prometheus';
import { refreshFleetGauges } from './metrics/refresh-fleet-gauges';

const PORT = parseInt(process.env.PORT ?? '4000', 10);
const DATABASE_URL = process.env.DATABASE_URL ?? 'postgres://moe:moe_secret@localhost:5432/message_observability';
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const FAILURE_DETECTOR_INTERVAL_MS = parseInt(process.env.FAILURE_DETECTOR_INTERVAL_MS ?? '5000', 10);
const RETRY_WORKER_INTERVAL_MS = parseInt(process.env.RETRY_WORKER_INTERVAL_MS ?? '3000', 10);

async function main(): Promise<void> {
  const logger = new StructuredLogger('tracker-service', (process.env.LOG_LEVEL as 'debug') ?? 'info');

  const pool = new Pool({
    connectionString: DATABASE_URL,
    max: 20,
    idleTimeoutMillis: 30000,
  });

  pool.on('error', (err) => logger.error('PostgreSQL pool error', {}, err));

  const redis = new Redis(REDIS_URL);
  redis.on('error', (err) => logger.error('Redis connection error', {}, err));

  const eventStore = new EventStore(pool);
  const failureDetector = new FailureDetector(
    eventStore,
    pool,
    redis,
    logger,
    FAILURE_DETECTOR_INTERVAL_MS
  );
  const retryWorker = new RetryWorker(pool, redis, logger, RETRY_WORKER_INTERVAL_MS);

  const app = express();
  app.use(cors());
  app.use(express.json({ limit: '1mb' }));
  app.use(requestLoggingMiddleware(logger));

  app.get('/metrics', async (_req, res) => {
    await refreshFleetGauges(pool, eventStore);
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  });

  app.use('/api/v1', createRoutes(pool, eventStore));
  app.use(errorHandlerMiddleware(logger));

  failureDetector.start();
  retryWorker.start();

  const server = app.listen(PORT, () => {
    logger.info('Tracker service listening', { port: PORT });
  });

  const shutdown = async (signal: string) => {
    logger.info('Shutting down', { signal });
    failureDetector.stop();
    retryWorker.stop();
    server.close();
    await pool.end();
    redis.disconnect();
    process.exit(0);
  };

  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

main().catch((err) => {
  console.error('Fatal error starting tracker-service:', err);
  process.exit(1);
});
