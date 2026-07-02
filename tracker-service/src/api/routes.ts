import { Router, Request, Response, NextFunction } from 'express';
import { Pool } from 'pg';
import { TrackEventPayload, EntityType, LifecycleStatus } from '@moe/shared';
import { EventStore } from '../services/event-store';
import { ReconciliationService } from '../services/reconciliation';
import {
  eventsIngestedTotal,
  eventsIngestDuration,
  acksReceivedTotal,
  fleetHealthScoreP50,
  fleetHealthScoreP95,
  messagesByHealthGrade,
  messagesByAlertPriority,
} from '../metrics/prometheus';
import { refreshFleetGauges } from '../metrics/refresh-fleet-gauges';

export function createRoutes(pool: Pool, eventStore: EventStore): Router {
  const router = Router();
  const healthScore = eventStore.getHealthScoreCalculator();
  const reconciliation = new ReconciliationService(pool);

  router.post('/events', async (req: Request, res: Response, next: NextFunction) => {
    const end = eventsIngestDuration.startTimer();
    try {
      const payload = validateEventPayload(req.body);
      const result = await eventStore.recordEvent(payload);

      if (!result.duplicate) {
        eventsIngestedTotal.inc({
          status: payload.status,
          source_service: payload.source_service,
          entity_type: payload.entity_type,
        });
      }

      res.status(result.duplicate ? 200 : 201).json({
        success: true,
        duplicate: result.duplicate,
        event_id: result.eventId,
      });
    } catch (err) {
      next(err);
    } finally {
      end();
    }
  });

  router.post('/acks', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { conversation_id, message_id, chunk_id, client_id, timestamp } = req.body;

      if (!conversation_id || !message_id || !chunk_id || !client_id) {
        res.status(400).json({ error: 'Missing required ack fields' });
        return;
      }

      await eventStore.recordAck({
        conversation_id,
        message_id,
        chunk_id,
        client_id,
        timestamp,
      });

      acksReceivedTotal.inc();
      res.status(201).json({ success: true });
    } catch (err) {
      next(err);
    }
  });

  router.get('/messages/:messageId/health', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const messageId = String(req.params.messageId);
      const result = await healthScore.computeForMessage(messageId);
      if (!result) {
        res.status(404).json({ error: 'Message not found' });
        return;
      }
      const history = await healthScore.getScoreHistory(messageId, 5);
      const recon = await reconciliation.getMessageReconciliation(messageId);
      res.json({ ...result, history, completion_rates: recon?.completion_rates ?? null });
    } catch (err) {
      next(err);
    }
  });

  router.get('/health/fleet', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const windowHours = Math.min(parseInt(req.query.window_hours as string) || 1, 24);
      const aggregate = await healthScore.computeFleetAggregate(windowHours);

      if (aggregate.p50_score != null) fleetHealthScoreP50.set(Number(aggregate.p50_score));
      if (aggregate.p95_score != null) fleetHealthScoreP95.set(Number(aggregate.p95_score));

      for (const grade of ['A', 'B', 'C', 'D', 'F'] as const) {
        messagesByHealthGrade.set({ grade }, Number(aggregate[`grade_${grade.toLowerCase()}`] ?? 0));
      }
      for (const priority of ['P1', 'P2', 'P3', 'P4'] as const) {
        messagesByAlertPriority.set({ priority }, Number(aggregate[`${priority.toLowerCase()}_count`] ?? 0));
      }

      res.json(aggregate);
    } catch (err) {
      next(err);
    }
  });

  router.get('/messages/:messageId/lifecycle', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const lifecycle = await eventStore.getMessageLifecycle(String(req.params.messageId));
      if (!lifecycle.message) {
        res.status(404).json({ error: 'Message not found' });
        return;
      }
      res.json(lifecycle);
    } catch (err) {
      next(err);
    }
  });

  router.get('/stats', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const stats = await refreshFleetGauges(pool, eventStore);
      res.json(stats);
    } catch (err) {
      next(err);
    }
  });

  router.get('/reconciliation', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const windowHours = Math.min(parseInt(req.query.window_hours as string) || 1, 24);
      const result = await reconciliation.getFleetReconciliation(windowHours);
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  router.get('/messages/:messageId/reconciliation', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const result = await reconciliation.getMessageReconciliation(String(req.params.messageId));
      if (!result) {
        res.status(404).json({ error: 'Message not found' });
        return;
      }
      res.json(result);
    } catch (err) {
      next(err);
    }
  });

  router.get('/failures', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const limit = Math.min(parseInt(req.query.limit as string) || 50, 200);
      const unresolved = req.query.unresolved === 'true';

      const query = unresolved
        ? `SELECT * FROM failures WHERE resolved_at IS NULL ORDER BY detected_at DESC LIMIT $1`
        : `SELECT * FROM failures ORDER BY detected_at DESC LIMIT $1`;

      const result = await pool.query(query, [limit]);
      res.json({ failures: result.rows, count: result.rows.length });
    } catch (err) {
      next(err);
    }
  });

  router.get('/dlq', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const limit = Math.min(parseInt(req.query.limit as string) || 50, 200);
      const result = await pool.query(
        'SELECT * FROM dead_letter_queue ORDER BY moved_at DESC LIMIT $1',
        [limit]
      );
      res.json({ items: result.rows, count: result.rows.length });
    } catch (err) {
      next(err);
    }
  });

  router.post('/failures/:id/resolve', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const result = await pool.query(
        `UPDATE failures SET resolved_at = NOW() WHERE id = $1 AND resolved_at IS NULL RETURNING *`,
        [req.params.id]
      );
      if (result.rows.length === 0) {
        res.status(404).json({ error: 'Failure not found or already resolved' });
        return;
      }
      res.json({ success: true, failure: result.rows[0] });
    } catch (err) {
      next(err);
    }
  });

  router.get('/health', (_req: Request, res: Response) => {
    res.json({ status: 'ok', service: 'tracker-service' });
  });

  return router;
}

function validateEventPayload(body: unknown): TrackEventPayload {
  const b = body as Record<string, unknown>;

  if (!b.conversation_id || !b.message_id || !b.status || !b.source_service) {
    throw new ValidationError('Missing required fields: conversation_id, message_id, status, source_service');
  }

  const entityType = (b.entity_type as EntityType) ?? EntityType.MESSAGE;

  if (entityType === EntityType.CHUNK && !b.chunk_id) {
    throw new ValidationError('chunk_id required for CHUNK entity type');
  }

  if (!Object.values(LifecycleStatus).includes(b.status as LifecycleStatus)) {
    throw new ValidationError(`Invalid status: ${b.status}`);
  }

  return {
    conversation_id: String(b.conversation_id),
    message_id: String(b.message_id),
    chunk_id: b.chunk_id ? String(b.chunk_id) : null,
    entity_type: entityType,
    status: b.status as LifecycleStatus,
    total_expected_chunks: b.total_expected_chunks as number | undefined,
    chunk_sequence: b.chunk_sequence as number | undefined,
    metadata: (b.metadata as Record<string, unknown>) ?? {},
    idempotency_key: b.idempotency_key as string | undefined,
    source_service: String(b.source_service),
    timestamp: b.timestamp as string | undefined,
  };
}

export class ValidationError extends Error {
  statusCode = 400;
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}
