import { Pool } from 'pg';
import { computeCompletionRates } from '@moe/shared';

/**
 * Fleet-level logical consistency checks.
 * Answers: "Do event counts reconcile per message_id?"
 */
export class ReconciliationService {
  constructor(private readonly pool: Pool) {}

  async getFleetReconciliation(windowHours = 1) {
    const messages = await this.pool.query(
      `SELECT
         m.message_id,
         m.current_status,
         m.final_chunk_count,
         m.chunks_generated_count,
         m.chunks_emitted_count,
         (SELECT COUNT(*)::int FROM lifecycle_events e
          WHERE e.message_id = m.message_id AND e.status = 'CONSUMED_BY_BACKEND') AS consume_events,
         (SELECT COUNT(*)::int FROM lifecycle_events e
          WHERE e.message_id = m.message_id AND e.status = 'PROCESSING_STARTED') AS processing_events,
         (SELECT COUNT(*)::int FROM chunks c WHERE c.message_id = m.message_id) AS chunks_in_db,
         (SELECT COUNT(*)::int FROM chunks c
          WHERE c.message_id = m.message_id AND c.current_status = 'CHUNK_EMITTED') AS chunks_emitted_status,
         (SELECT COUNT(*)::int FROM chunks c
          WHERE c.message_id = m.message_id AND c.current_status IN ('DELIVERED_TO_CLIENT', 'ACK_RECEIVED')) AS chunks_delivered,
         (SELECT COUNT(*)::int FROM chunks c
          WHERE c.message_id = m.message_id AND c.current_status = 'ACK_RECEIVED') AS chunks_acked
       FROM messages m
       WHERE m.created_at > NOW() - ($1::int * INTERVAL '1 hour')
       ORDER BY m.created_at DESC`,
      [windowHours]
    );

    const violations: Array<{
      message_id: string;
      rule: string;
      detail: string;
    }> = [];

    for (const row of messages.rows) {
      violations.push(...this.checkMessage(row));
    }

    const summary = {
      messages_checked: messages.rows.length,
      violations_count: violations.length,
      healthy: violations.length === 0,
      violation_types: this.countByRule(violations),
    };

    return { summary, violations, messages: messages.rows };
  }

  async getMessageReconciliation(messageId: string) {
    const result = await this.pool.query(
      `SELECT status, COUNT(*)::int AS count
       FROM lifecycle_events WHERE message_id = $1
       GROUP BY status ORDER BY status`,
      [messageId]
    );

    const events = Object.fromEntries(result.rows.map((r) => [r.status, r.count]));

    const msg = await this.pool.query(`SELECT * FROM messages WHERE message_id = $1`, [messageId]);
    if (msg.rows.length === 0) return null;

    const violations = this.checkMessage({
      ...msg.rows[0],
      consume_events: events['CONSUMED_BY_BACKEND'] ?? 0,
      processing_events: events['PROCESSING_STARTED'] ?? 0,
      chunks_in_db: await this.countChunks(messageId),
      chunks_emitted_status: await this.countChunks(messageId, 'CHUNK_EMITTED'),
      chunks_delivered: await this.countChunks(messageId, 'DELIVERED_TO_CLIENT'),
      chunks_acked: await this.countChunks(messageId, 'ACK_RECEIVED'),
    });

    const expected =
      msg.rows[0].final_chunk_count ?? msg.rows[0].chunks_generated_count ?? 0;
    const delivered = await this.countChunks(messageId, 'DELIVERED_TO_CLIENT');
    const acked = await this.countChunks(messageId, 'ACK_RECEIVED');
    const completion_rates = computeCompletionRates({
      expected_chunks: expected,
      delivered_count: delivered,
      acked_count: acked,
    });

    return {
      message_id: messageId,
      event_counts: events,
      message: msg.rows[0],
      completion_rates,
      violations,
      healthy: violations.length === 0,
    };
  }

  private checkMessage(row: Record<string, unknown>) {
    const v: Array<{ message_id: string; rule: string; detail: string }> = [];
    const id = row.message_id as string;

    const consume = row.consume_events as number;
    const processing = row.processing_events as number;
    if (consume > 1) {
      v.push({
        message_id: id,
        rule: 'duplicate_consume_events',
        detail: `CONSUMED_BY_BACKEND recorded ${consume} times (retries should not re-consume)`,
      });
    }
    if (consume > 0 && processing === 0) {
      v.push({
        message_id: id,
        rule: 'consumed_not_processed',
        detail: 'Message consumed but PROCESSING_STARTED never recorded',
      });
    }

    const generated = (row.chunks_generated_count as number) ?? 0;
    const emitted = (row.chunks_emitted_count as number) ?? 0;
    const chunksInDb = row.chunks_in_db as number;
    const delivered = row.chunks_delivered as number;
    const acked = row.chunks_acked as number;
    const expected = (row.final_chunk_count as number) ?? generated;

    if (generated > 0 && emitted < generated) {
      v.push({
        message_id: id,
        rule: 'emission_incomplete',
        detail: `Emitted ${emitted} < generated ${generated}`,
      });
    }
    if (emitted > 0 && delivered > emitted) {
      v.push({
        message_id: id,
        rule: 'delivery_exceeds_emission',
        detail: `Delivered ${delivered} > emitted ${emitted} (metric duplication or replay)`,
      });
    }
    if (expected > 0 && acked < expected) {
      v.push({
        message_id: id,
        rule: 'missing_acks',
        detail: `ACKed ${acked}/${expected} chunks`,
      });
    }
    if (chunksInDb > 0 && emitted > chunksInDb) {
      v.push({
        message_id: id,
        rule: 'emitted_exceeds_created',
        detail: `Emitted count ${emitted} > chunks in DB ${chunksInDb}`,
      });
    }

    return v;
  }

  private async countChunks(messageId: string, status?: string): Promise<number> {
    const query = status
      ? `SELECT COUNT(*)::int AS c FROM chunks WHERE message_id = $1 AND current_status = $2`
      : `SELECT COUNT(*)::int AS c FROM chunks WHERE message_id = $1`;
    const result = await this.pool.query(query, status ? [messageId, status] : [messageId]);
    return result.rows[0]?.c ?? 0;
  }

  private countByRule(violations: Array<{ rule: string }>) {
    return violations.reduce(
      (acc, v) => {
        acc[v.rule] = (acc[v.rule] ?? 0) + 1;
        return acc;
      },
      {} as Record<string, number>
    );
  }
}
