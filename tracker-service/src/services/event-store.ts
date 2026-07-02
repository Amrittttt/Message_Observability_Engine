import { Pool, PoolClient } from 'pg';
import {
  TrackEventPayload,
  LifecycleStatus,
  EntityType,
  AckPayload,
  LIFECYCLE_ORDER,
} from '@moe/shared';
import { TimeoutManager } from './timeout-manager';
import { HealthScoreCalculator } from './health-score-calculator';
import { messageHealthScore } from '../metrics/prometheus';
import { computeFleetCompletionRates } from '@moe/shared';

export class EventStore {
  private readonly timeoutManager: TimeoutManager;
  private readonly healthScore: HealthScoreCalculator;

  constructor(private readonly pool: Pool) {
    this.timeoutManager = new TimeoutManager(pool);
    this.healthScore = new HealthScoreCalculator(pool);
  }

  getHealthScoreCalculator(): HealthScoreCalculator {
    return this.healthScore;
  }

  async recordEvent(payload: TrackEventPayload): Promise<{ duplicate: boolean; eventId?: string }> {
    const idempotencyKey =
      payload.idempotency_key ??
      `${payload.message_id}:${payload.chunk_id ?? 'msg'}:${payload.status}:${payload.source_service}`;

    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');

      const existing = await client.query(
        'SELECT event_id FROM lifecycle_events WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (existing.rows.length > 0) {
        await client.query('COMMIT');
        return { duplicate: true, eventId: existing.rows[0].event_id };
      }

      const eventResult = await client.query(
        `INSERT INTO lifecycle_events
          (conversation_id, message_id, chunk_id, entity_type, status, source_service, idempotency_key, metadata, event_timestamp)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         RETURNING event_id`,
        [
          payload.conversation_id,
          payload.message_id,
          payload.chunk_id ?? null,
          payload.entity_type,
          payload.status,
          payload.source_service,
          idempotencyKey,
          JSON.stringify(payload.metadata ?? {}),
          payload.timestamp ?? new Date().toISOString(),
        ]
      );

      if (payload.entity_type === EntityType.MESSAGE) {
        await this.upsertMessage(client, payload);
        await this.updateAdaptiveDeadlines(client, payload);
      } else if (payload.entity_type === EntityType.CHUNK && payload.chunk_id) {
        await this.upsertChunk(client, payload);
      }

      await this.recordLatency(client, payload);

      await client.query('COMMIT');

      this.recomputeHealthScore(payload.message_id, payload.status).catch(() => {});

      return { duplicate: false, eventId: eventResult.rows[0].event_id };
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async recordAck(payload: AckPayload): Promise<void> {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');

      await client.query(
        `INSERT INTO client_acks (conversation_id, message_id, chunk_id, client_id, ack_timestamp)
         VALUES ($1, $2, $3, $4, $5)
         ON CONFLICT (chunk_id, client_id) DO NOTHING`,
        [
          payload.conversation_id,
          payload.message_id,
          payload.chunk_id,
          payload.client_id,
          payload.timestamp ?? new Date().toISOString(),
        ]
      );

      await this.recordEventInTx(client, {
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        chunk_id: payload.chunk_id,
        entity_type: EntityType.CHUNK,
        status: LifecycleStatus.ACK_RECEIVED,
        source_service: 'client',
        timestamp: payload.timestamp,
        idempotency_key: `ack:${payload.chunk_id}:${payload.client_id}`,
      });

      await client.query(
        `UPDATE chunks SET current_status = $1, ack_received_at = NOW(), updated_at = NOW()
         WHERE chunk_id = $2`,
        [LifecycleStatus.ACK_RECEIVED, payload.chunk_id]
      );

      await client.query('COMMIT');

      this.recomputeHealthScore(payload.message_id, LifecycleStatus.ACK_RECEIVED).catch(() => {});
    } catch (err) {
      await client.query('ROLLBACK');
      throw err;
    } finally {
      client.release();
    }
  }

  async getMessageLifecycle(messageId: string) {
    const [message, events, chunks, failures] = await Promise.all([
      this.pool.query('SELECT * FROM messages WHERE message_id = $1', [messageId]),
      this.pool.query(
        'SELECT * FROM lifecycle_events WHERE message_id = $1 ORDER BY event_timestamp ASC',
        [messageId]
      ),
      this.pool.query(
        'SELECT * FROM chunks WHERE message_id = $1 ORDER BY chunk_sequence ASC',
        [messageId]
      ),
      this.pool.query(
        'SELECT * FROM failures WHERE message_id = $1 ORDER BY detected_at DESC',
        [messageId]
      ),
    ]);

    return {
      message: message.rows[0] ?? null,
      events: events.rows,
      chunks: chunks.rows,
      failures: failures.rows,
    };
  }

  async getStuckEntities(
    entityType: EntityType,
    status: LifecycleStatus,
    olderThanMs: number
  ) {
    const table = entityType === EntityType.MESSAGE ? 'messages' : 'chunks';
    const cutoff = new Date(Date.now() - olderThanMs).toISOString();

    const result = await this.pool.query(
      `SELECT * FROM ${table}
       WHERE current_status = $1
         AND updated_at < $2
         AND current_status NOT IN ('FAILED', 'TIMEOUT', 'ACK_RECEIVED')`,
      [status, cutoff]
    );
    return result.rows;
  }

  async hasEvent(
    messageId: string,
    chunkId: string | null,
    status: LifecycleStatus
  ): Promise<boolean> {
    const query = chunkId
      ? `SELECT 1 FROM lifecycle_events WHERE message_id = $1 AND chunk_id = $2 AND status = $3 LIMIT 1`
      : `SELECT 1 FROM lifecycle_events WHERE message_id = $1 AND chunk_id IS NULL AND status = $2 LIMIT 1`;

    const params = chunkId ? [messageId, chunkId, status] : [messageId, status];
    const result = await this.pool.query(query, params);
    return result.rows.length > 0;
  }

  async recordFailure(data: {
    conversation_id: string;
    message_id: string;
    chunk_id?: string | null;
    entity_type: EntityType;
    failure_stage: string;
    rule_name: string;
    last_seen_status: LifecycleStatus;
    expected_status: LifecycleStatus;
    metadata?: Record<string, unknown>;
  }): Promise<boolean> {
    const result = await this.pool.query(
      `INSERT INTO failures
        (conversation_id, message_id, chunk_id, entity_type, failure_stage, rule_name,
         last_seen_status, expected_status, metadata)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
       ON CONFLICT (message_id, chunk_id, failure_stage, rule_name) DO NOTHING
       RETURNING id`,
      [
        data.conversation_id,
        data.message_id,
        data.chunk_id ?? null,
        data.entity_type,
        data.failure_stage,
        data.rule_name,
        data.last_seen_status,
        data.expected_status,
        JSON.stringify(data.metadata ?? {}),
      ]
    );

    if (result.rows.length > 0) {
      const table = data.entity_type === EntityType.MESSAGE ? 'messages' : 'chunks';
      const idCol = data.entity_type === EntityType.MESSAGE ? 'message_id' : 'chunk_id';
      const idVal = data.entity_type === EntityType.MESSAGE ? data.message_id : data.chunk_id;

      await this.pool.query(
        `UPDATE ${table} SET current_status = $1, updated_at = NOW() WHERE ${idCol} = $2`,
        [LifecycleStatus.FAILED, idVal]
      );
      return true;
    }
    return false;
  }

  async getStats() {
    const [drops, stageBreakdown, completionRate, avgLatency] = await Promise.all([
      this.pool.query(
        `SELECT COUNT(*)::int AS count FROM failures WHERE resolved_at IS NULL`
      ),
      this.pool.query(
        `SELECT failure_stage, COUNT(*)::int AS count
         FROM failures WHERE detected_at > NOW() - INTERVAL '1 hour'
         GROUP BY failure_stage ORDER BY count DESC`
      ),
      this.pool.query(
        `SELECT
           COALESCE(SUM(sub.expected), 0)::int AS expected_total,
           COALESCE(SUM(sub.delivered), 0)::int AS delivered_total,
           COALESCE(SUM(sub.acked), 0)::int AS acked_total,
           COUNT(*)::int AS messages_included
         FROM (
           SELECT
             m.message_id,
             COALESCE(m.final_chunk_count, m.chunks_generated_count, 0) AS expected,
             (SELECT COUNT(*)::int FROM chunks c
              WHERE c.message_id = m.message_id
                AND c.current_status IN ('DELIVERED_TO_CLIENT', 'ACK_RECEIVED')) AS delivered,
             (SELECT COUNT(*)::int FROM chunks c
              WHERE c.message_id = m.message_id
                AND c.current_status = 'ACK_RECEIVED') AS acked
           FROM messages m
           WHERE m.created_at > NOW() - INTERVAL '1 hour'
             AND COALESCE(m.final_chunk_count, m.chunks_generated_count, 0) > 0
         ) sub`
      ),
      this.pool.query(
        `SELECT stage_from, stage_to, AVG(latency_ms)::int AS avg_ms, PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)::int AS p95_ms
         FROM pipeline_latency WHERE recorded_at > NOW() - INTERVAL '1 hour'
         GROUP BY stage_from, stage_to`
      ),
    ]);

    const completionRow = completionRate.rows[0];
    const fleetCompletion = computeFleetCompletionRates(
      completionRow?.messages_included > 0
        ? [{
            expected: completionRow.expected_total,
            delivered: completionRow.delivered_total,
            acked: completionRow.acked_total,
          }]
        : []
    );

    return {
      active_drops: drops.rows[0]?.count ?? 0,
      failure_stage_breakdown: stageBreakdown.rows,
      delivery_completion_rate_pct: fleetCompletion.delivery_completion_rate_pct,
      ack_completion_rate_pct: fleetCompletion.ack_completion_rate_pct,
      completion_totals: {
        expected_chunks: fleetCompletion.expected_chunks_total,
        delivered_chunks: fleetCompletion.delivered_count_total,
        acked_chunks: fleetCompletion.acked_count_total,
        messages_included: fleetCompletion.messages_included,
      },
      /** @deprecated Use delivery_completion_rate_pct and ack_completion_rate_pct */
      chunk_completion_rate_pct: fleetCompletion.ack_completion_rate_pct,
      pipeline_latency: avgLatency.rows,
    };
  }

  private async upsertMessage(client: PoolClient, payload: TrackEventPayload): Promise<void> {
    const status = payload.status;
    const isStreaming = status === LifecycleStatus.STREAMING;
    const isStreamComplete = status === LifecycleStatus.STREAM_COMPLETE;
    const isProcessingComplete = status === LifecycleStatus.PROCESSING_COMPLETED;
    const isEmissionStarted = status === LifecycleStatus.EMISSION_STARTED;
    const isEmissionCompleted = status === LifecycleStatus.EMISSION_COMPLETED;
    const finalCount =
      payload.total_expected_chunks ??
      (payload.metadata?.final_chunk_count as number | undefined) ??
      (payload.metadata?.chunks_generated_count as number | undefined);

    await client.query(
      `INSERT INTO messages (
         message_id, conversation_id, total_expected_chunks, current_status,
         stream_open, final_chunk_count, last_chunk_at, stream_completed_at, finish_reason,
         chunks_generated_count, chunks_emitted_count,
         processing_completed_at, emission_started_at, emission_completed_at
       )
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
       ON CONFLICT (message_id) DO UPDATE SET
         current_status = EXCLUDED.current_status,
         total_expected_chunks = CASE
           WHEN EXCLUDED.final_chunk_count IS NOT NULL THEN EXCLUDED.final_chunk_count
           WHEN EXCLUDED.chunks_generated_count IS NOT NULL THEN EXCLUDED.chunks_generated_count
           ELSE messages.total_expected_chunks
         END,
         stream_open = CASE
           WHEN EXCLUDED.current_status = 'STREAM_COMPLETE' THEN FALSE
           WHEN EXCLUDED.current_status = 'EMISSION_COMPLETED' THEN FALSE
           WHEN EXCLUDED.current_status = 'STREAMING' THEN TRUE
           ELSE messages.stream_open
         END,
         final_chunk_count = COALESCE(EXCLUDED.final_chunk_count, messages.final_chunk_count),
         last_chunk_at = COALESCE(EXCLUDED.last_chunk_at, messages.last_chunk_at),
         stream_completed_at = CASE
           WHEN EXCLUDED.current_status = 'STREAM_COMPLETE' THEN COALESCE(EXCLUDED.stream_completed_at, NOW())
           ELSE messages.stream_completed_at
         END,
         finish_reason = COALESCE(EXCLUDED.finish_reason, messages.finish_reason),
         chunks_generated_count = COALESCE(EXCLUDED.chunks_generated_count, messages.chunks_generated_count),
         chunks_emitted_count = CASE
           WHEN EXCLUDED.chunks_emitted_count > 0 THEN EXCLUDED.chunks_emitted_count
           ELSE messages.chunks_emitted_count
         END,
         processing_completed_at = CASE
           WHEN EXCLUDED.current_status = 'PROCESSING_COMPLETED' THEN COALESCE(EXCLUDED.processing_completed_at, NOW())
           ELSE messages.processing_completed_at
         END,
         emission_started_at = CASE
           WHEN EXCLUDED.current_status = 'EMISSION_STARTED' THEN COALESCE(EXCLUDED.emission_started_at, NOW())
           ELSE messages.emission_started_at
         END,
         emission_completed_at = CASE
           WHEN EXCLUDED.current_status = 'EMISSION_COMPLETED' THEN COALESCE(EXCLUDED.emission_completed_at, NOW())
           ELSE messages.emission_completed_at
         END,
         updated_at = NOW(),
         completed_at = CASE WHEN EXCLUDED.current_status IN (
           'STREAM_COMPLETE', 'EMISSION_COMPLETED', 'PROCESSING_COMPLETED', 'FAILED', 'TIMEOUT'
         ) THEN NOW() ELSE messages.completed_at END`,
      [
        payload.message_id,
        payload.conversation_id,
        isStreamComplete || isProcessingComplete ? (finalCount ?? 0) : 0,
        status,
        isStreaming ? true : false,
        isStreamComplete || isProcessingComplete ? finalCount ?? null : null,
        isStreaming ? (payload.timestamp ?? new Date().toISOString()) : null,
        isStreamComplete ? (payload.timestamp ?? new Date().toISOString()) : null,
        isStreamComplete ? (payload.metadata?.finish_reason as string) ?? 'stop' : null,
        isProcessingComplete ? (payload.metadata?.chunks_generated_count as number) ?? finalCount ?? null : null,
        isEmissionCompleted ? (payload.metadata?.chunks_emitted_count as number) ?? finalCount ?? 0 : 0,
        isProcessingComplete ? (payload.timestamp ?? new Date().toISOString()) : null,
        isEmissionStarted ? (payload.timestamp ?? new Date().toISOString()) : null,
        isEmissionCompleted ? (payload.timestamp ?? new Date().toISOString()) : null,
      ]
    );
  }

  private async upsertChunk(client: PoolClient, payload: TrackEventPayload): Promise<void> {
    const isFinal = payload.metadata?.is_final === true;

    await client.query(
      `INSERT INTO chunks (chunk_id, message_id, conversation_id, chunk_sequence, total_chunks, current_status, is_final)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       ON CONFLICT (chunk_id) DO UPDATE SET
         current_status = EXCLUDED.current_status,
         is_final = COALESCE(EXCLUDED.is_final, chunks.is_final),
         updated_at = NOW()`,
      [
        payload.chunk_id,
        payload.message_id,
        payload.conversation_id,
        payload.chunk_sequence ?? 0,
        payload.total_expected_chunks ?? null,
        payload.status,
        isFinal,
      ]
    );

    if (payload.chunk_sequence && payload.status === LifecycleStatus.CHUNK_EMITTED) {
      await client.query(
        `UPDATE messages SET
           chunks_emitted_count = GREATEST(chunks_emitted_count, $1),
           last_chunk_at = NOW(),
           updated_at = NOW()
         WHERE message_id = $2`,
        [payload.chunk_sequence, payload.message_id]
      );
      await this.timeoutManager.onChunkReceived(client, payload.message_id, payload.chunk_sequence);
    } else if (payload.chunk_sequence && payload.status === LifecycleStatus.CHUNK_CREATED) {
      await client.query(
        `UPDATE messages SET last_chunk_at = NOW(), updated_at = NOW() WHERE message_id = $1`,
        [payload.message_id]
      );
    }
  }

  private async updateAdaptiveDeadlines(
    client: PoolClient,
    payload: TrackEventPayload
  ): Promise<void> {
    switch (payload.status) {
      case LifecycleStatus.PROCESSING_STARTED:
        await this.timeoutManager.onProcessingStarted(
          client,
          payload.message_id,
          payload.metadata ?? {}
        );
        break;
      case LifecycleStatus.GENERATION_HEARTBEAT:
        await this.timeoutManager.onHeartbeat(client, payload.message_id);
        break;
      case LifecycleStatus.EMISSION_COMPLETED:
      case LifecycleStatus.STREAM_COMPLETE:
        await this.timeoutManager.onStreamComplete(client, payload.message_id);
        break;
    }
  }

  getTimeoutManager(): TimeoutManager {
    return this.timeoutManager;
  }

  private async recordLatency(client: PoolClient, payload: TrackEventPayload): Promise<void> {
    const currentIdx = LIFECYCLE_ORDER.indexOf(payload.status);
    if (currentIdx <= 0) return;

    const prevStatus = LIFECYCLE_ORDER[currentIdx - 1];
    const prevEvent = await client.query(
      `SELECT event_timestamp FROM lifecycle_events
       WHERE message_id = $1 AND status = $2
         AND ($3::uuid IS NULL OR chunk_id = $3 OR chunk_id IS NULL)
       ORDER BY event_timestamp DESC LIMIT 1`,
      [payload.message_id, prevStatus, payload.chunk_id ?? null]
    );

    if (prevEvent.rows.length === 0) return;

    const latencyMs =
      new Date(payload.timestamp ?? Date.now()).getTime() -
      new Date(prevEvent.rows[0].event_timestamp).getTime();

    if (latencyMs < 0 || latencyMs > 300000) return;

    await client.query(
      `INSERT INTO pipeline_latency (message_id, chunk_id, stage_from, stage_to, latency_ms)
       VALUES ($1, $2, $3, $4, $5)`,
      [payload.message_id, payload.chunk_id ?? null, prevStatus, payload.status, latencyMs]
    );
  }

  private async recordEventInTx(
    client: PoolClient,
    payload: TrackEventPayload
  ): Promise<void> {
    const idempotencyKey =
      payload.idempotency_key ??
      `${payload.message_id}:${payload.chunk_id ?? 'msg'}:${payload.status}:${payload.source_service}`;

    await client.query(
      `INSERT INTO lifecycle_events
        (conversation_id, message_id, chunk_id, entity_type, status, source_service, idempotency_key, event_timestamp)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
       ON CONFLICT DO NOTHING`,
      [
        payload.conversation_id,
        payload.message_id,
        payload.chunk_id ?? null,
        payload.entity_type,
        payload.status,
        payload.source_service,
        idempotencyKey,
        payload.timestamp ?? new Date().toISOString(),
      ]
    );
  }

  private async recomputeHealthScore(messageId: string, status: LifecycleStatus): Promise<void> {
    const scoreTriggers = new Set([
      LifecycleStatus.ACK_RECEIVED,
      LifecycleStatus.STREAM_COMPLETE,
      LifecycleStatus.EMISSION_COMPLETED,
      LifecycleStatus.FAILED,
      LifecycleStatus.TIMEOUT,
      LifecycleStatus.EMISSION_STARTED,
      LifecycleStatus.PROCESSING_COMPLETED,
    ]);

    if (!scoreTriggers.has(status)) return;

    const result = await this.healthScore.computeForMessage(messageId);
    if (result) {
      messageHealthScore.observe(
        { grade: result.grade, is_final: String(result.is_final) },
        result.score
      );
    }
  }
}
