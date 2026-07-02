import { Pool } from 'pg';
import {
  TimeoutCalculator,
  WorkloadProfile,
  LifecycleStatus,
  TrackEventPayload,
  ADAPTIVE_TIMEOUT_CONFIG,
} from '@moe/shared';

/**
 * Manages per-message adaptive deadlines.
 * Replaces static LLM timeouts with workload-scaled, historical, and token-rate budgets.
 */
export class TimeoutManager {
  private calculator: TimeoutCalculator | null = null;
  private lastStatsRefresh = 0;
  private readonly statsRefreshIntervalMs = 60_000;

  constructor(private readonly pool: Pool) {}

  async getCalculator(): Promise<TimeoutCalculator> {
    const now = Date.now();
    if (!this.calculator || now - this.lastStatsRefresh > this.statsRefreshIntervalMs) {
      const historical = await this.loadHistoricalP95();
      this.calculator = new TimeoutCalculator(historical);
      this.lastStatsRefresh = now;
    }
    return this.calculator;
  }

  /** Called on PROCESSING_STARTED — compute initial deadlines from workload */
  async onProcessingStarted(
    client: import('pg').PoolClient,
    messageId: string,
    metadata: Record<string, unknown>
  ): Promise<void> {
    const workload = this.extractWorkload(metadata);
    const calc = await this.getCalculator();
    const now = new Date();

    const firstToken = calc.computeFirstTokenDeadline(workload, now);
    const streamMax = calc.computeStreamMaxDeadline(workload, now);

    await client.query(
      `UPDATE messages SET
         workload_profile = $1,
         stage_deadline_at = $2,
         stream_max_deadline_at = $3,
         timeout_budget_ms = $4,
         timeout_strategy = $5,
         updated_at = NOW()
       WHERE message_id = $6`,
      [
        JSON.stringify(workload),
        firstToken.deadline_at.toISOString(),
        streamMax.deadline_at.toISOString(),
        firstToken.budget_ms,
        firstToken.strategy,
        messageId,
      ]
    );
  }

  /** Called on each chunk — recalculate inter-chunk deadline from token-rate EMA */
  async onChunkReceived(
    client: import('pg').PoolClient,
    messageId: string,
    chunkSequence: number
  ): Promise<void> {
    const row = await client.query(
      `SELECT workload_profile, last_chunk_at, observed_avg_inter_chunk_ms, chunks_received_count
       FROM messages WHERE message_id = $1`,
      [messageId]
    );
    if (row.rows.length === 0) return;

    const msg = row.rows[0];
    const workload = (msg.workload_profile ?? {}) as WorkloadProfile;
    const now = new Date();
    let ema = msg.observed_avg_inter_chunk_ms as number | null;

    if (msg.last_chunk_at && chunkSequence > 1) {
      const intervalMs = now.getTime() - new Date(msg.last_chunk_at).getTime();
      ema = TimeoutCalculator.updateInterChunkEma(ema, intervalMs);
    }

    const calc = await this.getCalculator();
    const interChunk = calc.computeInterChunkDeadline(
      workload,
      now,
      ema ?? undefined
    );

    await client.query(
      `UPDATE messages SET
         stage_deadline_at = $1,
         timeout_budget_ms = $2,
         timeout_strategy = $3,
         observed_avg_inter_chunk_ms = $4,
         chunks_received_count = $5,
         last_chunk_at = NOW(),
         updated_at = NOW()
       WHERE message_id = $6`,
      [
        interChunk.deadline_at.toISOString(),
        interChunk.budget_ms,
        interChunk.strategy,
        ema,
        chunkSequence,
        messageId,
      ]
    );
  }

  /** Called on GENERATION_HEARTBEAT — extend deadline if backend declares liveness */
  async onHeartbeat(
    client: import('pg').PoolClient,
    messageId: string
  ): Promise<void> {
    const row = await client.query(
      `SELECT stage_deadline_at, heartbeat_extension_count FROM messages WHERE message_id = $1`,
      [messageId]
    );
    if (row.rows.length === 0) return;

    const msg = row.rows[0];
    const calc = await this.getCalculator();
    const extension = calc.extendFromHeartbeat(
      new Date(msg.stage_deadline_at ?? Date.now()),
      msg.heartbeat_extension_count ?? 0
    );

    if (!extension) return;

    await client.query(
      `UPDATE messages SET
         stage_deadline_at = $1,
         timeout_budget_ms = $2,
         timeout_strategy = $3,
         heartbeat_extension_count = heartbeat_extension_count + 1,
         last_heartbeat_at = NOW(),
         updated_at = NOW()
       WHERE message_id = $4`,
      [
        extension.deadline_at.toISOString(),
        extension.budget_ms,
        extension.strategy,
        messageId,
      ]
    );
  }

  /** Clear deadline on stream close */
  async onStreamComplete(client: import('pg').PoolClient, messageId: string): Promise<void> {
    await client.query(
      `UPDATE messages SET stage_deadline_at = NULL, timeout_strategy = NULL, updated_at = NOW()
       WHERE message_id = $1`,
      [messageId]
    );
  }

  private extractWorkload(metadata: Record<string, unknown>): WorkloadProfile {
    return {
      prompt_tokens: num(metadata.prompt_tokens) ?? estimateTokens(metadata.content_length as number),
      context_chars: num(metadata.context_chars),
      rag_doc_count: num(metadata.rag_doc_count) ?? 0,
      rag_retrieval_ms: num(metadata.rag_retrieval_ms),
      estimated_output_tokens: num(metadata.estimated_output_tokens) ?? 200,
      model_id: metadata.model_id as string | undefined,
    };
  }

  private async loadHistoricalP95(): Promise<Record<string, number>> {
    const result = await this.pool.query(
      `SELECT stage_key, p95_ms FROM stage_latency_stats
       WHERE computed_at > NOW() - INTERVAL '24 hours'`
    );

    if (result.rows.length > 0) {
      return Object.fromEntries(result.rows.map((r) => [r.stage_key, r.p95_ms]));
    }

    // Compute on-the-fly from pipeline_latency if stats table empty
    const live = await this.pool.query(
      `SELECT
         stage_from || '→' || stage_to AS stage_key,
         PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)::int AS p95_ms
       FROM pipeline_latency
       WHERE recorded_at > NOW() - INTERVAL '24 hours'
       GROUP BY stage_from, stage_to`
    );

    return Object.fromEntries(live.rows.map((r) => [r.stage_key, r.p95_ms]));
  }

  /** Refresh stage_latency_stats table — run periodically from failure detector */
  async refreshLatencyStats(): Promise<void> {
    const stages = [
      ['PROCESSING_STARTED', 'STREAMING'],
      ['STREAMING', 'CHUNK_EMITTED'],
    ];

    for (const [from, to] of stages) {
      const result = await this.pool.query(
        `SELECT
           PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY latency_ms)::int AS p50,
           PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)::int AS p95,
           PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY latency_ms)::int AS p99,
           COUNT(*)::int AS cnt
         FROM pipeline_latency
         WHERE stage_from = $1 AND stage_to = $2
           AND recorded_at > NOW() - INTERVAL '24 hours'`,
        [from, to]
      );

      if (result.rows[0]?.cnt > 10) {
        const key = `${from}→${to}`;
        await this.pool.query(
          `INSERT INTO stage_latency_stats (stage_key, p50_ms, p95_ms, p99_ms, sample_count)
           VALUES ($1, $2, $3, $4, $5)
           ON CONFLICT (stage_key) DO UPDATE SET
             p50_ms = EXCLUDED.p50_ms,
             p95_ms = EXCLUDED.p95_ms,
             p99_ms = EXCLUDED.p99_ms,
             sample_count = EXCLUDED.sample_count,
             computed_at = NOW()`,
          [key, result.rows[0].p50, result.rows[0].p95, result.rows[0].p99, result.rows[0].cnt]
        );
      }
    }
  }
}

function num(v: unknown): number | undefined {
  if (typeof v === 'number' && !isNaN(v)) return v;
  return undefined;
}

function estimateTokens(charLength?: number): number {
  if (!charLength) return 50;
  return Math.ceil(charLength / 4);
}
