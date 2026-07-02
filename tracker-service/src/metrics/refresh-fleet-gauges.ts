import { Pool } from 'pg';
import { EventStore } from '../services/event-store';
import {
  deliveryCompletionRate,
  ackCompletionRate,
  chunkCompletionRate,
  activeStuckMessages,
  pipelineLatencyMs,
} from './prometheus';

/**
 * Populate fleet-level Prometheus gauges from DB.
 * Must run on every /metrics scrape — gauges are not self-populating.
 */
export async function refreshFleetGauges(pool: Pool, eventStore: EventStore) {
  const stats = await eventStore.getStats();

  deliveryCompletionRate.set(stats.delivery_completion_rate_pct ?? 100);
  ackCompletionRate.set(stats.ack_completion_rate_pct ?? 100);
  chunkCompletionRate.set(stats.ack_completion_rate_pct ?? 100);

  const stuck = await pool.query(
    `SELECT COUNT(*)::int AS count FROM messages
     WHERE current_status NOT IN (
       'STREAM_COMPLETE', 'EMISSION_COMPLETED', 'FAILED', 'TIMEOUT', 'ACK_RECEIVED'
     )
       AND updated_at < NOW() - INTERVAL '30 seconds'`
  );
  activeStuckMessages.set(stuck.rows[0]?.count ?? 0);

  for (const row of stats.pipeline_latency) {
    pipelineLatencyMs.observe(
      { stage_from: row.stage_from, stage_to: row.stage_to },
      row.avg_ms
    );
  }

  return stats;
}
