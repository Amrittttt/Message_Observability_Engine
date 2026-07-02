import { Pool } from 'pg';
import Redis from 'ioredis';
import {
  FAILURE_DETECTION_RULES,
  LifecycleStatus,
  EntityType,
  FailureStage,
  StructuredLogger,
  STREAM_DETECTION_CONFIG,
  INFRA_TIMEOUT_MS,
} from '@moe/shared';
import { EventStore } from './event-store';
import {
  failuresDetectedTotal,
  failuresByStage,
  timeoutsDetectedTotal,
} from '../metrics/prometheus';

export class FailureDetector {
  private intervalHandle: ReturnType<typeof setInterval> | null = null;
  private statsRefreshCounter = 0;

  constructor(
    private readonly eventStore: EventStore,
    private readonly pool: Pool,
    private readonly redis: Redis,
    private readonly logger: StructuredLogger,
    private readonly intervalMs: number
  ) {}

  start(): void {
    this.logger.info('Failure detector started (adaptive timeouts)', { interval_ms: this.intervalMs });
    this.intervalHandle = setInterval(() => {
      this.runDetection().catch((err) =>
        this.logger.error('Failure detection cycle failed', {}, err)
      );
    }, this.intervalMs);
  }

  stop(): void {
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
  }

  async runDetection(): Promise<number> {
    let detected = 0;

    // Infrastructure transitions: static timeouts (latency invariant to LLM workload)
    for (const rule of FAILURE_DETECTION_RULES) {
      if (rule.timeout_ms === 0) continue; // LLM stages use adaptive deadlines
      detected += await this.applyTransitionRule(rule);
    }

    // LLM/stream stages: per-message adaptive deadlines
    detected += await this.detectAdaptiveDeadlineBreaches();
    detected += await this.detectEmissionNeverStarted();
    detected += await this.detectIncompleteStreams();
    detected += await this.detectStreamMaxBreaches();

    // Refresh historical percentiles every ~60s
    this.statsRefreshCounter++;
    if (this.statsRefreshCounter % 12 === 0) {
      await this.eventStore.getTimeoutManager().refreshLatencyStats();
    }

    return detected;
  }

  /**
   * Adaptive: message exceeded its computed stage_deadline_at.
   * Deadline was set from workload profile, historical p95, token-rate EMA, or heartbeat.
   */
  private async detectAdaptiveDeadlineBreaches(): Promise<number> {
    let count = 0;

    const breached = await this.pool.query(
      `SELECT * FROM messages
       WHERE stage_deadline_at IS NOT NULL
         AND stage_deadline_at < NOW()
         AND stream_completed_at IS NULL
         AND current_status NOT IN ('FAILED', 'TIMEOUT', 'STREAM_COMPLETE')`
    );

    for (const msg of breached.rows) {
      const isFirstToken =
        msg.current_status === 'PROCESSING_STARTED' && !msg.stream_open;
      const isEmissionStall =
        msg.current_status === 'EMISSION_STARTED' && msg.processing_completed_at;

      let failureStage: FailureStage;
      let ruleName: string;
      let expectedStatus: LifecycleStatus;

      if (isEmissionStall) {
        failureStage = FailureStage.EMISSION_FAILURE;
        ruleName = 'adaptive_emission_deadline';
        expectedStatus = LifecycleStatus.EMISSION_COMPLETED;
      } else if (isFirstToken) {
        failureStage = FailureStage.BACKEND_PROCESSING;
        ruleName = 'adaptive_first_token_deadline';
        expectedStatus = LifecycleStatus.STREAMING;
      } else {
        failureStage = FailureStage.STREAM_STALL;
        ruleName = 'adaptive_inter_chunk_deadline';
        expectedStatus = LifecycleStatus.STREAM_COMPLETE;
      }

      const isNew = await this.eventStore.recordFailure({
        conversation_id: msg.conversation_id,
        message_id: msg.message_id,
        entity_type: EntityType.MESSAGE,
        failure_stage: failureStage,
        rule_name: ruleName,
        last_seen_status: msg.current_status,
        expected_status: expectedStatus,
        metadata: {
          stage_deadline_at: msg.stage_deadline_at,
          timeout_budget_ms: msg.timeout_budget_ms,
          timeout_strategy: msg.timeout_strategy,
          workload_profile: msg.workload_profile,
          heartbeat_extensions: msg.heartbeat_extension_count,
          interpretation: 'adaptive deadline breached — budget derived from workload/history, not static threshold',
        },
      });

      if (isNew) {
        count++;
        this.recordFailureMetrics(failureStage, ruleName, msg);
      }
    }

    return count;
  }

  /** Absolute ceiling: stream_max_deadline_at from workload estimate */
  private async detectStreamMaxBreaches(): Promise<number> {
    let count = 0;

    const breached = await this.pool.query(
      `SELECT * FROM messages
       WHERE stream_max_deadline_at IS NOT NULL
         AND stream_max_deadline_at < NOW()
         AND stream_completed_at IS NULL
         AND current_status NOT IN ('FAILED', 'TIMEOUT')`
    );

    for (const msg of breached.rows) {
      const isNew = await this.eventStore.recordFailure({
        conversation_id: msg.conversation_id,
        message_id: msg.message_id,
        entity_type: EntityType.MESSAGE,
        failure_stage: FailureStage.UNKNOWN,
        rule_name: 'adaptive_stream_max_deadline',
        last_seen_status: msg.current_status,
        expected_status: LifecycleStatus.TIMEOUT,
        metadata: {
          stream_max_deadline_at: msg.stream_max_deadline_at,
          workload_profile: msg.workload_profile,
        },
      });

      if (isNew) {
        count++;
        await this.pool.query(
          `UPDATE messages SET current_status = 'TIMEOUT', stream_open = FALSE, updated_at = NOW()
           WHERE message_id = $1`,
          [msg.message_id]
        );
        timeoutsDetectedTotal.inc({ rule: 'adaptive_stream_max_deadline' });
      }
    }

    return count;
  }

  /**
   * Generation succeeded (PROCESSING_COMPLETED) but emission never began.
   * Classic crash-between-phases scenario.
   */
  private async detectEmissionNeverStarted(): Promise<number> {
    let count = 0;

    const gap = await this.pool.query(
      `SELECT * FROM messages
       WHERE processing_completed_at IS NOT NULL
         AND emission_started_at IS NULL
         AND current_status = 'PROCESSING_COMPLETED'
         AND processing_completed_at < NOW() - INTERVAL '5 seconds'
         AND current_status NOT IN ('FAILED', 'TIMEOUT')`
    );

    for (const msg of gap.rows) {
      const isNew = await this.eventStore.recordFailure({
        conversation_id: msg.conversation_id,
        message_id: msg.message_id,
        entity_type: EntityType.MESSAGE,
        failure_stage: FailureStage.EMISSION_NEVER_STARTED,
        rule_name: 'emission_never_started',
        last_seen_status: LifecycleStatus.PROCESSING_COMPLETED,
        expected_status: LifecycleStatus.EMISSION_STARTED,
        metadata: {
          chunks_generated_count: msg.chunks_generated_count,
          processing_completed_at: msg.processing_completed_at,
          interpretation: 'LLM generation succeeded; backend crashed before Redis emission',
        },
      });

      if (isNew) {
        count++;
        this.recordFailureMetrics(FailureStage.EMISSION_NEVER_STARTED, 'emission_never_started', msg);
      }
    }

    return count;
  }

  private async detectIncompleteStreams(): Promise<number> {
    const { post_complete_delivery_ms } = STREAM_DETECTION_CONFIG;
    let count = 0;

    const completed = await this.pool.query(
      `SELECT m.*,
         (SELECT COUNT(*)::int FROM chunks c WHERE c.message_id = m.message_id) AS chunks_created,
         (SELECT COUNT(*)::int FROM chunks c
          WHERE c.message_id = m.message_id AND c.current_status IN ('DELIVERED_TO_CLIENT', 'ACK_RECEIVED')) AS chunks_delivered
       FROM messages m
       WHERE m.stream_completed_at IS NOT NULL
         AND m.final_chunk_count IS NOT NULL
         AND m.stream_completed_at < NOW() - ($1::int * INTERVAL '1 millisecond')
         AND m.current_status NOT IN ('FAILED', 'TIMEOUT')`,
      [post_complete_delivery_ms]
    );

    for (const msg of completed.rows) {
      const expected = msg.final_chunk_count as number;
      const created = msg.chunks_created as number;
      const delivered = msg.chunks_delivered as number;

      if (created < expected) {
        const stage = msg.emission_started_at
          ? FailureStage.EMISSION_FAILURE
          : FailureStage.INCOMPLETE_STREAM;
        const isNew = await this.eventStore.recordFailure({
          conversation_id: msg.conversation_id,
          message_id: msg.message_id,
          entity_type: EntityType.MESSAGE,
          failure_stage: stage,
          rule_name: msg.emission_started_at ? 'emission_incomplete' : 'incomplete_stream_emission',
          last_seen_status: msg.emission_started_at
            ? LifecycleStatus.EMISSION_STARTED
            : LifecycleStatus.STREAM_COMPLETE,
          expected_status: LifecycleStatus.EMISSION_COMPLETED,
          metadata: {
            final_chunk_count: expected,
            chunks_created: created,
            chunks_generated_count: msg.chunks_generated_count,
            chunks_emitted_count: msg.chunks_emitted_count,
          },
        });
        if (isNew) {
          count++;
          this.recordFailureMetrics(FailureStage.INCOMPLETE_STREAM, 'incomplete_stream_emission', msg);
        }
      }

      if (delivered < expected) {
        const missingSequences = await this.findMissingSequences(
          msg.message_id,
          expected,
          LifecycleStatus.DELIVERED_TO_CLIENT
        );

        const isNew = await this.eventStore.recordFailure({
          conversation_id: msg.conversation_id,
          message_id: msg.message_id,
          entity_type: EntityType.MESSAGE,
          failure_stage: FailureStage.MISSING_FINAL_CHUNK,
          rule_name: 'missing_chunks_post_complete',
          last_seen_status: LifecycleStatus.STREAM_COMPLETE,
          expected_status: LifecycleStatus.DELIVERED_TO_CLIENT,
          metadata: {
            final_chunk_count: expected,
            chunks_delivered: delivered,
            missing_sequences: missingSequences,
          },
        });

        if (isNew) {
          count++;
          this.recordFailureMetrics(FailureStage.MISSING_FINAL_CHUNK, 'missing_chunks_post_complete', msg);
        }
      }
    }

    return count;
  }

  private async findMissingSequences(
    messageId: string,
    expectedCount: number,
    requiredStatus: LifecycleStatus
  ): Promise<number[]> {
    const result = await this.pool.query(
      `SELECT chunk_sequence FROM chunks WHERE message_id = $1 AND current_status = $2`,
      [messageId, requiredStatus]
    );
    const delivered = new Set(result.rows.map((r) => r.chunk_sequence as number));
    const missing: number[] = [];
    for (let i = 1; i <= expectedCount; i++) {
      if (!delivered.has(i)) missing.push(i);
    }
    return missing;
  }

  private async applyTransitionRule(rule: typeof FAILURE_DETECTION_RULES[number]): Promise<number> {
    let detected = 0;
    const timeoutMs = rule.timeout_ms || INFRA_TIMEOUT_MS[rule.name] || 5000;

    const stuck = await this.eventStore.getStuckEntities(
      rule.entity_type,
      rule.from_status,
      timeoutMs
    );

    for (const entity of stuck) {
      const messageId = entity.message_id;
      const chunkId = rule.entity_type === EntityType.CHUNK ? entity.chunk_id : null;

      const hasExpected = await this.eventStore.hasEvent(messageId, chunkId, rule.missing_status);
      if (hasExpected) continue;

      const isNew = await this.eventStore.recordFailure({
        conversation_id: entity.conversation_id,
        message_id: messageId,
        chunk_id: chunkId,
        entity_type: rule.entity_type,
        failure_stage: rule.failure_stage,
        rule_name: rule.name,
        last_seen_status: rule.from_status,
        expected_status: rule.missing_status,
        metadata: { timeout_ms: timeoutMs, strategy: 'static' },
      });

      if (isNew) {
        detected++;
        this.recordFailureMetrics(rule.failure_stage, rule.name, entity, chunkId);
        await this.enqueueRetry({
          message_id: messageId,
          chunk_id: chunkId,
          conversation_id: entity.conversation_id,
          failure_stage: rule.failure_stage,
          payload: entity,
        });
        await this.redis.publish(
          'moe:failures',
          JSON.stringify({ rule: rule.name, stage: rule.failure_stage, message_id: messageId, chunk_id: chunkId })
        );
      }
    }

    return detected;
  }

  private recordFailureMetrics(
    stage: FailureStage,
    rule: string,
    entity: { message_id: string; chunk_id?: string },
    chunkId?: string | null
  ): void {
    failuresDetectedTotal.inc({ stage });
    failuresByStage.inc({ stage });
    timeoutsDetectedTotal.inc({ rule });
    this.logger.warn('Failure detected', {
      rule,
      failure_stage: stage,
      message_id: entity.message_id,
      chunk_id: chunkId ?? undefined,
    });
  }

  private async enqueueRetry(data: {
    message_id: string;
    chunk_id: string | null;
    conversation_id: string;
    failure_stage: FailureStage;
    payload: Record<string, unknown>;
  }): Promise<void> {
    await this.pool.query(
      `INSERT INTO retry_queue (message_id, chunk_id, conversation_id, failure_stage, payload)
       VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING`,
      [data.message_id, data.chunk_id, data.conversation_id, data.failure_stage, JSON.stringify(data.payload)]
    );
  }
}
