import express from 'express';
import Redis from 'ioredis';
import { TrackerClient, StructuredLogger } from '@moe/shared';
import { MessageProcessor } from './processor';
import { MessageConsumer } from './consumer';
import { register } from './metrics';

const PORT = parseInt(process.env.PORT ?? '4001', 10);
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const TRACKER_URL = process.env.TRACKER_URL ?? 'http://localhost:4000';

async function main(): Promise<void> {
  const logger = new StructuredLogger('backend', (process.env.LOG_LEVEL as 'debug') ?? 'info');
  const tracker = new TrackerClient({ baseUrl: TRACKER_URL, serviceName: 'backend' });
  const redis = new Redis(REDIS_URL);

  const processor = new MessageProcessor(redis, tracker, logger);
  const consumer = new MessageConsumer(REDIS_URL, processor, tracker, logger);

  const app = express();

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'backend' });
  });

  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  });

  app.listen(PORT, () => {
    logger.info('Backend health/metrics server listening', { port: PORT });
  });

  await consumer.start();

  const shutdown = async () => {
    logger.info('Shutting down backend');
    await consumer.stop();
    redis.disconnect();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

main().catch((err) => {
  console.error('Fatal error starting backend:', err);
  process.exit(1);
});
