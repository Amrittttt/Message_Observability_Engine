import { Pool } from 'pg';
import Redis from 'ioredis';
import { FailureStage, StructuredLogger } from '@moe/shared';
import { retriesAttemptedTotal, retriesExhaustedTotal, dlqMessagesTotal } from '../metrics/prometheus';

interface RetryJob {
  id: string;
  message_id: string;
  chunk_id: string | null;
  conversation_id: string;
  failure_stage: FailureStage;
  retry_count: number;
  max_retries: number;
  payload: Record<string, unknown>;
}

/**
 * Retry worker with exponential backoff.
 * Polls retry_queue, dispatches recovery actions via Redis pub/sub,
 * moves exhausted jobs to dead_letter_queue.
 */
export class RetryWorker {
  private intervalHandle: ReturnType<typeof setInterval> | null = null;
  private processing = false;

  constructor(
    private readonly pool: Pool,
    private readonly redis: Redis,
    private readonly logger: StructuredLogger,
    private readonly intervalMs: number
  ) {}

  start(): void {
    this.logger.info('Retry worker started', { interval_ms: this.intervalMs });
    this.intervalHandle = setInterval(() => {
      this.processRetries().catch((err) =>
        this.logger.error('Retry worker cycle failed', {}, err)
      );
    }, this.intervalMs);
  }

  stop(): void {
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
  }

  async processRetries(): Promise<void> {
    if (this.processing) return;
    this.processing = true;

    try {
      const result = await this.pool.query<RetryJob>(
        `UPDATE retry_queue
         SET status = 'IN_PROGRESS', updated_at = NOW()
         WHERE id IN (
           SELECT id FROM retry_queue
           WHERE status = 'PENDING' AND next_retry_at <= NOW()
           ORDER BY next_retry_at ASC
           LIMIT 10
           FOR UPDATE SKIP LOCKED
         )
         RETURNING *`
      );

      for (const job of result.rows) {
        await this.processJob(job);
      }
    } finally {
      this.processing = false;
    }
  }

  private async processJob(job: RetryJob): Promise<void> {
    retriesAttemptedTotal.inc({ stage: job.failure_stage });

    try {
      const recoveryChannel = this.getRecoveryChannel(job.failure_stage);
      await this.redis.publish(
        recoveryChannel,
        JSON.stringify({
          type: 'RETRY',
          message_id: job.message_id,
          chunk_id: job.chunk_id,
          conversation_id: job.conversation_id,
          failure_stage: job.failure_stage,
          retry_count: job.retry_count + 1,
          payload: job.payload,
        })
      );

      await this.pool.query(
        `UPDATE retry_queue SET status = 'COMPLETED', updated_at = NOW() WHERE id = $1`,
        [job.id]
      );

      this.logger.info('Retry dispatched', {
        message_id: job.message_id,
        chunk_id: job.chunk_id ?? undefined,
        failure_stage: job.failure_stage,
        retry_count: job.retry_count + 1,
      });
    } catch (err) {
      const newCount = job.retry_count + 1;
      const errorMessage = err instanceof Error ? err.message : String(err);

      if (newCount >= job.max_retries) {
        await this.moveToDlq(job, newCount, errorMessage);
      } else {
        const backoffMs = Math.min(1000 * 2 ** newCount, 60000);
        await this.pool.query(
          `UPDATE retry_queue
           SET status = 'PENDING', retry_count = $1,
               next_retry_at = NOW() + ($2::int * INTERVAL '1 millisecond'),
               last_error = $3, updated_at = NOW()
           WHERE id = $4`,
          [newCount, backoffMs, errorMessage, job.id]
        );

        this.logger.warn('Retry failed, scheduled backoff', {
          message_id: job.message_id,
          retry_count: newCount,
          backoff_ms: backoffMs,
        });
      }
    }
  }

  private async moveToDlq(
    job: RetryJob,
    finalRetryCount: number,
    finalError: string
  ): Promise<void> {
    await this.pool.query('BEGIN');
    try {
      await this.pool.query(
        `INSERT INTO dead_letter_queue
          (message_id, chunk_id, conversation_id, failure_stage, original_payload, retry_count, final_error)
         VALUES ($1, $2, $3, $4, $5, $6, $7)`,
        [
          job.message_id,
          job.chunk_id,
          job.conversation_id,
          job.failure_stage,
          JSON.stringify(job.payload),
          finalRetryCount,
          finalError,
        ]
      );

      await this.pool.query(
        `UPDATE retry_queue SET status = 'DLQ', updated_at = NOW() WHERE id = $1`,
        [job.id]
      );

      await this.pool.query('COMMIT');

      retriesExhaustedTotal.inc({ stage: job.failure_stage });
      dlqMessagesTotal.inc({ stage: job.failure_stage });

      await this.redis.publish(
        'moe:dlq',
        JSON.stringify({
          message_id: job.message_id,
          chunk_id: job.chunk_id,
          failure_stage: job.failure_stage,
        })
      );

      this.logger.error('Retry exhausted, moved to DLQ', {
        message_id: job.message_id,
        chunk_id: job.chunk_id ?? undefined,
        failure_stage: job.failure_stage,
        retry_count: finalRetryCount,
      });
    } catch (err) {
      await this.pool.query('ROLLBACK');
      throw err;
    }
  }

  private getRecoveryChannel(stage: FailureStage): string {
    switch (stage) {
      case FailureStage.GATEWAY_PUBLISH:
      case FailureStage.GATEWAY_DELIVERY:
        return 'moe:recovery:gateway';
      case FailureStage.BACKEND_CONSUME:
      case FailureStage.BACKEND_PROCESSING:
      case FailureStage.EMISSION_NEVER_STARTED:
      case FailureStage.EMISSION_FAILURE:
      case FailureStage.CHUNK_EMISSION:
        return 'moe:recovery:backend';
      case FailureStage.CLIENT_DELIVERY:
      case FailureStage.ACK_MISSING:
        return 'moe:recovery:gateway';
      default:
        return 'moe:recovery:general';
    }
  }
}
