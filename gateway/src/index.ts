import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import { TrackerClient, StructuredLogger } from '@moe/shared';
import {
  setupSocketHandlers,
  createRedisClients,
  setupRedisAdapter,
} from './socket-handler';
import { register } from './metrics';

const PORT = parseInt(process.env.PORT ?? '3000', 10);
const REDIS_URL = process.env.REDIS_URL ?? 'redis://localhost:6379';
const TRACKER_URL = process.env.TRACKER_URL ?? 'http://localhost:4000';

async function main(): Promise<void> {
  const logger = new StructuredLogger('gateway', (process.env.LOG_LEVEL as 'debug') ?? 'info');
  const tracker = new TrackerClient({ baseUrl: TRACKER_URL, serviceName: 'gateway' });

  const app = express();
  const httpServer = createServer(app);

  const io = new Server(httpServer, {
    cors: { origin: '*', methods: ['GET', 'POST'] },
    transports: ['websocket', 'polling'],
    pingInterval: 25000,
    pingTimeout: 20000,
  });

  const { pubClient, subClient } = createRedisClients(REDIS_URL);
  await setupRedisAdapter(io, pubClient, subClient);

  // Need separate sub client for chunk channel (adapter uses pub/sub internally)
  const chunkSubClient = pubClient.duplicate();

  setupSocketHandlers(io, pubClient, chunkSubClient, tracker, logger);

  app.get('/health', (_req, res) => {
    res.json({ status: 'ok', service: 'gateway', connections: io.engine.clientsCount });
  });

  app.get('/metrics', async (_req, res) => {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  });

  httpServer.listen(PORT, () => {
    logger.info('Socket gateway listening', { port: PORT });
  });

  const shutdown = () => {
    logger.info('Shutting down gateway');
    io.close();
    pubClient.disconnect();
    subClient.disconnect();
    chunkSubClient.disconnect();
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

main().catch((err) => {
  console.error('Fatal error starting gateway:', err);
  process.exit(1);
});
