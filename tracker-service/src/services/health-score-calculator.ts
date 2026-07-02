import { Pool } from 'pg';
import {
  computeHealthScore,
  HealthScoreResult,
  scoreToAlertPriority,
  HealthScoreInput,
} from '@moe/shared';

export class HealthScoreCalculator {
  constructor(private readonly pool: Pool) {}

  async computeForMessage(messageId: string): Promise<HealthScoreResult | null> {
    const input = await this.gatherInput(messageId);
    if (!input) return null;

    const result = computeHealthScore(input);
    await this.persist(messageId, input.conversation_id, result, input.e2e_latency_ms);
    return result;
  }

  async computeFleetAggregate(windowHours = 1) {
    const result = await this.pool.query(
      `WITH latest AS (
         SELECT DISTINCT ON (message_id)
           message_id, score, grade, alert_priority, is_final, e2e_latency_ms, computed_at
         FROM message_health_scores
         WHERE computed_at > NOW() - ($1::int * INTERVAL '1 hour')
         ORDER BY message_id, computed_at DESC
       )
       SELECT
         COUNT(*)::int AS message_count,
         ROUND(AVG(score)::numeric, 1) AS avg_score,
         ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY score)::numeric, 1) AS p50_score,
         ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY score)::numeric, 1) AS p95_score,
         COUNT(*) FILTER (WHERE grade = 'A')::int AS grade_a,
         COUNT(*) FILTER (WHERE grade = 'B')::int AS grade_b,
         COUNT(*) FILTER (WHERE grade = 'C')::int AS grade_c,
         COUNT(*) FILTER (WHERE grade = 'D')::int AS grade_d,
         COUNT(*) FILTER (WHERE grade = 'F')::int AS grade_f,
         COUNT(*) FILTER (WHERE score = 0)::int AS complete_failures,
         COUNT(*) FILTER (WHERE alert_priority = 'P1')::int AS p1_count,
         COUNT(*) FILTER (WHERE alert_priority = 'P2')::int AS p2_count,
         COUNT(*) FILTER (WHERE alert_priority = 'P3')::int AS p3_count,
         COUNT(*) FILTER (WHERE alert_priority = 'P4')::int AS p4_count,
         ROUND(AVG(e2e_latency_ms) FILTER (WHERE e2e_latency_ms IS NOT NULL)::numeric, 0) AS avg_e2e_ms
       FROM latest`,
      [windowHours]
    );

    return {
      window_hours: windowHours,
      ...(result.rows[0] ?? {}),
    };
  }

  async getScoreHistory(messageId: string, limit = 20) {
    const result = await this.pool.query(
      `SELECT score, grade, alert_priority, is_final, breakdown, factors, e2e_latency_ms, computed_at
       FROM message_health_scores
       WHERE message_id = $1
       ORDER BY computed_at DESC
       LIMIT $2`,
      [messageId, limit]
    );
    return result.rows;
  }

  private async gatherInput(messageId: string): Promise<(HealthScoreInput & { conversation_id: string }) | null> {
    const msgResult = await this.pool.query(
      `SELECT m.*,
         (SELECT COUNT(*)::int FROM chunks c WHERE c.message_id = m.message_id AND c.current_status = 'ACK_RECEIVED') AS chunks_acked,
         (SELECT COUNT(*)::int FROM chunks c WHERE c.message_id = m.message_id AND c.current_status IN ('DELIVERED_TO_CLIENT', 'ACK_RECEIVED')) AS chunks_delivered,
         (SELECT COUNT(*)::int FROM failures f WHERE f.message_id = m.message_id AND f.resolved_at IS NULL) AS failure_count,
         (SELECT COUNT(*)::int FROM retry_queue r WHERE r.message_id = m.message_id) AS retry_count,
         EXISTS(SELECT 1 FROM dead_letter_queue d WHERE d.message_id = m.message_id) AS in_dlq
       FROM messages m WHERE m.message_id = $1`,
      [messageId]
    );

    if (msgResult.rows.length === 0) return null;
    const m = msgResult.rows[0];

    const e2e = await this.computeE2eLatency(messageId);

    return {
      conversation_id: m.conversation_id,
      current_status: m.current_status,
      final_chunk_count: m.final_chunk_count,
      chunks_generated_count: m.chunks_generated_count,
      chunks_emitted_count: m.chunks_emitted_count,
      chunks_acked_count: m.chunks_acked,
      chunks_delivered_count: m.chunks_delivered,
      e2e_latency_ms: e2e,
      retry_count: m.retry_count,
      failure_count: m.failure_count,
      in_dlq: m.in_dlq,
      processing_completed: m.processing_completed_at != null,
      emission_completed: m.emission_completed_at != null,
    };
  }

  private async computeE2eLatency(messageId: string): Promise<number | null> {
    const result = await this.pool.query(
      `SELECT
         (SELECT event_timestamp FROM lifecycle_events
          WHERE message_id = $1 AND status = 'RECEIVED_BY_GATEWAY'
          ORDER BY event_timestamp ASC LIMIT 1) AS started,
         (SELECT MAX(event_timestamp) FROM lifecycle_events
          WHERE message_id = $1 AND status = 'ACK_RECEIVED') AS last_ack`,
      [messageId]
    );

    const { started, last_ack } = result.rows[0] ?? {};
    if (!started || !last_ack) return null;

    return new Date(last_ack).getTime() - new Date(started).getTime();
  }

  private async persist(
    messageId: string,
    conversationId: string,
    result: HealthScoreResult,
    e2eLatencyMs: number | null
  ): Promise<void> {
    await this.pool.query(
      `INSERT INTO message_health_scores
        (message_id, conversation_id, score, grade, alert_priority, is_final, breakdown, factors, e2e_latency_ms)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [
        messageId,
        conversationId,
        result.score,
        result.grade,
        scoreToAlertPriority(result.score),
        result.is_final,
        JSON.stringify(result.breakdown),
        JSON.stringify(result.factors),
        e2eLatencyMs,
      ]
    );
  }
}
