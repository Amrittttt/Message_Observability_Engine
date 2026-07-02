import Redis from 'ioredis';
import { v4 as uuidv4 } from 'uuid';
import {
  TrackerClient,
  StructuredLogger,
  LifecycleStatus,
  EntityType,
  PubSubEnvelope,
  ChunkPayload,
  StreamFinishReason,
} from '@moe/shared';
import {
  processingStarted,
  processingCompleted,
  chunksCreated,
  chunksEmitted,
  processingDuration,
  activeProcessingJobs,
} from './metrics';

const CHUNK_CHANNEL = process.env.CHUNK_CHANNEL ?? 'chatbot:chunks';
const STREAM_COMPLETE_CHANNEL = process.env.STREAM_COMPLETE_CHANNEL ?? 'chatbot:stream_complete';
const SIMULATE_FAILURE_RATE = parseFloat(process.env.SIMULATE_FAILURE_RATE ?? '0.05');
const SIMULATE_PRE_EMISSION_CRASH = process.env.SIMULATE_PRE_EMISSION_CRASH === 'true';
const CHUNK_DELAY_MS = parseInt(process.env.CHUNK_DELAY_MS ?? '200', 10);

interface GeneratedChunk extends ChunkPayload {
  chunk_id: string;
}

/**
 * Two-phase backend pipeline for precise observability:
 *
 * Phase 1 — GENERATION: LLM/RAG produces chunks in memory (CHUNK_CREATED, PROCESSING_COMPLETED)
 * Phase 2 — EMISSION:    Publish chunks to Redis (EMISSION_STARTED, CHUNK_EMITTED, EMISSION_COMPLETED)
 *
 * Crash between phases → EMISSION_NEVER_STARTED (not BACKEND_PROCESSING).
 */
export class MessageProcessor {
  private readonly processedMessages = new Set<string>();

  constructor(
    private readonly redis: Redis,
    private readonly tracker: TrackerClient,
    private readonly logger: StructuredLogger
  ) {}

  /** Skip re-processing; also skip re-emitting CONSUMED lifecycle noise on retries */
  isAlreadyProcessed(messageId: string): boolean {
    return this.processedMessages.has(`process:${messageId}`);
  }

  async process(envelope: PubSubEnvelope): Promise<void> {
    const { payload } = envelope;
    const idempotencyKey = `process:${payload.message_id}`;

    if (this.processedMessages.has(idempotencyKey)) {
      this.logger.debug('Skipping duplicate message', { message_id: payload.message_id });
      return;
    }

    const endTimer = processingDuration.startTimer();
    activeProcessingJobs.inc();
    processingStarted.inc();

    try {
      const workload = this.estimateWorkload(payload.content);

      await this.tracker.track({
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        entity_type: EntityType.MESSAGE,
        status: LifecycleStatus.PROCESSING_STARTED,
        metadata: { trace_id: envelope.trace_id, ...workload },
        idempotency_key: `${idempotencyKey}:started`,
      });

      if (Math.random() < SIMULATE_FAILURE_RATE) {
        throw new Error('Simulated backend crash during generation');
      }

      await this.simulateRagWithHeartbeats(payload, workload.rag_retrieval_ms ?? 0);

      // ── Phase 1: GENERATION (LLM inference, chunks in memory) ──
      const chunks = await this.generateAllChunks(payload, envelope.trace_id);

      await this.tracker.track({
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        entity_type: EntityType.MESSAGE,
        status: LifecycleStatus.PROCESSING_COMPLETED,
        total_expected_chunks: chunks.length,
        metadata: {
          trace_id: envelope.trace_id,
          chunks_generated_count: chunks.length,
          phase: 'generation',
        },
        idempotency_key: `${idempotencyKey}:processing_completed`,
      });

      this.logger.info('Generation completed', {
        message_id: payload.message_id,
        chunks_generated: chunks.length,
      });

      // Simulate crash after generation but before emission (observability test case)
      if (SIMULATE_PRE_EMISSION_CRASH) {
        throw new Error('Simulated crash after PROCESSING_COMPLETED, before EMISSION_STARTED');
      }

      // ── Phase 2: EMISSION (publish to Redis/socket adapter) ──
      await this.emitAllChunks(payload, chunks, envelope.trace_id);

      await this.emitStreamComplete({
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        final_chunk_count: chunks.length,
        finish_reason: 'stop',
        trace_id: envelope.trace_id,
      });

      this.processedMessages.add(idempotencyKey);
      processingCompleted.inc({ status: 'success' });
    } catch (err) {
      processingCompleted.inc({ status: 'failure' });

      const phase = (err as Error).message.includes('EMISSION') ||
        (err as Error).message.includes('before EMISSION_STARTED')
        ? 'EMISSION'
        : 'GENERATION';

      await this.tracker.track({
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        entity_type: EntityType.MESSAGE,
        status: LifecycleStatus.FAILED,
        metadata: {
          stage: phase === 'EMISSION' ? 'EMISSION_FAILURE' : 'BACKEND_PROCESSING',
          error: (err as Error).message,
          trace_id: envelope.trace_id,
        },
      });

      this.logger.error('Processing failed', { message_id: payload.message_id, phase }, err as Error);
      throw err;
    } finally {
      activeProcessingJobs.dec();
      endTimer();
    }
  }

  /** Phase 1: materialize all chunks in backend memory */
  private async generateAllChunks(
    payload: { conversation_id: string; message_id: string; content: string },
    traceId: string
  ): Promise<GeneratedChunk[]> {
    const chunkCount = 3 + Math.floor(Math.random() * 3);
    const responseParts = this.generateResponse(payload.content, chunkCount);
    const chunks: GeneratedChunk[] = [];
    let streamStarted = false;

    for (let i = 0; i < chunkCount; i++) {
      if (i > 0) await sleep(CHUNK_DELAY_MS);

      if (!streamStarted) {
        await this.tracker.track({
          conversation_id: payload.conversation_id,
          message_id: payload.message_id,
          entity_type: EntityType.MESSAGE,
          status: LifecycleStatus.STREAMING,
          metadata: { trace_id: traceId, phase: 'generation' },
          idempotency_key: `streaming:${payload.message_id}`,
        });
        streamStarted = true;
      }

      const chunk: GeneratedChunk = {
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        chunk_id: uuidv4(),
        chunk_sequence: i + 1,
        is_final: i === chunkCount - 1,
        content: responseParts[i],
      };

      await this.tracker.track({
        conversation_id: chunk.conversation_id,
        message_id: chunk.message_id,
        chunk_id: chunk.chunk_id,
        entity_type: EntityType.CHUNK,
        status: LifecycleStatus.CHUNK_CREATED,
        chunk_sequence: chunk.chunk_sequence,
        metadata: { is_final: chunk.is_final, phase: 'generation' },
      });

      chunksCreated.inc();
      chunks.push(chunk);
    }

    return chunks;
  }

  /** Phase 2: publish all pre-generated chunks to Redis */
  private async emitAllChunks(
    payload: { conversation_id: string; message_id: string },
    chunks: GeneratedChunk[],
    traceId: string
  ): Promise<void> {
    await this.tracker.track({
      conversation_id: payload.conversation_id,
      message_id: payload.message_id,
      entity_type: EntityType.MESSAGE,
      status: LifecycleStatus.EMISSION_STARTED,
      metadata: {
        trace_id: traceId,
        chunks_to_emit: chunks.length,
        phase: 'emission',
      },
      idempotency_key: `emission_started:${payload.message_id}`,
    });

    let emitted = 0;

    for (const chunk of chunks) {
      if (Math.random() < SIMULATE_FAILURE_RATE * 0.5) {
        await this.tracker.track({
          conversation_id: chunk.conversation_id,
          message_id: chunk.message_id,
          chunk_id: chunk.chunk_id,
          entity_type: EntityType.CHUNK,
          status: LifecycleStatus.FAILED,
          metadata: { stage: 'CHUNK_EMISSION', error: 'Simulated Redis publish failure', phase: 'emission' },
        });
        chunksEmitted.inc({ status: 'failure' });
        throw new Error(`Simulated emission failure at chunk ${chunk.chunk_sequence}`);
      }

      await this.redis.publish(CHUNK_CHANNEL, JSON.stringify(chunk));

      await this.tracker.track({
        conversation_id: chunk.conversation_id,
        message_id: chunk.message_id,
        chunk_id: chunk.chunk_id,
        entity_type: EntityType.CHUNK,
        status: LifecycleStatus.CHUNK_EMITTED,
        chunk_sequence: chunk.chunk_sequence,
        metadata: { is_final: chunk.is_final, channel: CHUNK_CHANNEL, phase: 'emission' },
      });

      emitted++;
      chunksEmitted.inc({ status: 'success' });
    }

    await this.tracker.track({
      conversation_id: payload.conversation_id,
      message_id: payload.message_id,
      entity_type: EntityType.MESSAGE,
      status: LifecycleStatus.EMISSION_COMPLETED,
      metadata: {
        trace_id: traceId,
        chunks_emitted_count: emitted,
        phase: 'emission',
      },
      idempotency_key: `emission_completed:${payload.message_id}`,
    });

    this.logger.info('Emission completed', {
      message_id: payload.message_id,
      chunks_emitted: emitted,
    });
  }

  private async emitStreamComplete(data: {
    conversation_id: string;
    message_id: string;
    final_chunk_count: number;
    finish_reason: StreamFinishReason;
    trace_id: string;
  }): Promise<void> {
    await this.tracker.track({
      conversation_id: data.conversation_id,
      message_id: data.message_id,
      entity_type: EntityType.MESSAGE,
      status: LifecycleStatus.STREAM_COMPLETE,
      total_expected_chunks: data.final_chunk_count,
      metadata: {
        final_chunk_count: data.final_chunk_count,
        finish_reason: data.finish_reason,
        trace_id: data.trace_id,
      },
      idempotency_key: `stream_complete:${data.message_id}`,
    });

    await this.redis.publish(
      STREAM_COMPLETE_CHANNEL,
      JSON.stringify({
        conversation_id: data.conversation_id,
        message_id: data.message_id,
        final_chunk_count: data.final_chunk_count,
        finish_reason: data.finish_reason,
      })
    );
  }

  private estimateWorkload(content: string) {
    const promptTokens = Math.ceil(content.length / 4);
    const ragDocCount = 3 + Math.floor(Math.random() * 12);
    const ragRetrievalMs = ragDocCount * (500 + Math.floor(Math.random() * 1500));
    const estimatedOutputTokens = 80 + Math.floor(Math.random() * 400);

    return {
      prompt_tokens: promptTokens,
      context_chars: content.length,
      rag_doc_count: ragDocCount,
      rag_retrieval_ms: ragRetrievalMs,
      estimated_output_tokens: estimatedOutputTokens,
      model_id: 'gpt-4o-simulated',
    };
  }

  private async simulateRagWithHeartbeats(
    payload: { conversation_id: string; message_id: string },
    ragMs: number
  ): Promise<void> {
    const heartbeatInterval = 10_000;
    let elapsed = 0;

    while (elapsed < ragMs) {
      const wait = Math.min(heartbeatInterval, ragMs - elapsed);
      await sleep(wait);
      elapsed += wait;

      if (elapsed < ragMs) {
        await this.tracker.track({
          conversation_id: payload.conversation_id,
          message_id: payload.message_id,
          entity_type: EntityType.MESSAGE,
          status: LifecycleStatus.GENERATION_HEARTBEAT,
          metadata: { phase: 'rag_retrieval', elapsed_ms: elapsed },
          idempotency_key: `heartbeat:${payload.message_id}:${elapsed}`,
        });
      }
    }
  }

  private generateResponse(userMessage: string, chunkCount: number): string[] {
    const fullResponse =
      `Thank you for your message: "${userMessage.slice(0, 50)}". ` +
      `Based on our product catalog and knowledge base, here is a detailed response ` +
      `with recommendations tailored to your needs.`;

    const chunkSize = Math.ceil(fullResponse.length / chunkCount);
    const parts: string[] = [];
    for (let i = 0; i < chunkCount; i++) {
      const start = i * chunkSize;
      parts.push(fullResponse.slice(start, start + chunkSize) || `[chunk ${i + 1}]`);
    }
    return parts;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}
