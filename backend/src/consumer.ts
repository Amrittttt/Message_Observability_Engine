import Redis from 'ioredis';
import {
  TrackerClient,
  StructuredLogger,
  LifecycleStatus,
  EntityType,
  PubSubEnvelope,
} from '@moe/shared';
import { MessageProcessor } from './processor';
import { messagesConsumed } from './metrics';

const PUBSUB_CHANNEL = process.env.PUBSUB_CHANNEL ?? 'chatbot:messages';

/**
 * Redis Pub/Sub consumer for user messages.
 * In production at scale, replace with Google Cloud Pub/Sub, SQS, or Kafka consumer group.
 */
export class MessageConsumer {
  private subClient: Redis;
  private processing = false;
  private readonly queue: PubSubEnvelope[] = [];

  constructor(
    redisUrl: string,
    private readonly processor: MessageProcessor,
    private readonly tracker: TrackerClient,
    private readonly logger: StructuredLogger,
    private readonly concurrency = 5
  ) {
    this.subClient = new Redis(redisUrl);
  }

  async start(): Promise<void> {
    await this.subClient.subscribe(PUBSUB_CHANNEL);
    this.subClient.on('message', (channel, message) => {
      if (channel !== PUBSUB_CHANNEL) return;
      this.enqueue(message);
    });

    // Recovery channel for retry worker
    await this.subClient.subscribe('moe:recovery:backend');
    this.subClient.on('message', (channel, message) => {
      if (channel !== 'moe:recovery:backend') return;
      try {
        const recovery = JSON.parse(message);
        if (recovery.type === 'RETRY' && recovery.payload) {
          this.logger.info('Recovery retry for backend', {
            message_id: recovery.message_id,
            failure_stage: recovery.failure_stage,
          });
          // Re-process from recovery payload
          const envelope: PubSubEnvelope = {
            type: 'USER_MESSAGE',
            payload: recovery.payload,
            trace_id: `recovery-${recovery.retry_count}`,
            published_at: new Date().toISOString(),
          };
          this.enqueue(JSON.stringify(envelope));
        }
      } catch (err) {
        this.logger.error('Recovery handler failed', {}, err as Error);
      }
    });

    this.logger.info('Message consumer started', { channel: PUBSUB_CHANNEL });
    this.processLoop();
  }

  async stop(): Promise<void> {
    this.subClient.disconnect();
  }

  private enqueue(rawMessage: string): void {
    this.queue.push(JSON.parse(rawMessage) as PubSubEnvelope);
  }

  private async processLoop(): Promise<void> {
    setInterval(async () => {
      if (this.processing || this.queue.length === 0) return;
      this.processing = true;

      const batch = this.queue.splice(0, this.concurrency);
      await Promise.allSettled(batch.map((envelope) => this.handleMessage(envelope)));

      this.processing = false;
    }, 100);
  }

  private async handleMessage(envelope: PubSubEnvelope): Promise<void> {
    const { payload } = envelope;

    // Retry worker may re-deliver; don't inflate CONSUMED metrics or events
    if (this.processor.isAlreadyProcessed(payload.message_id)) {
      this.logger.debug('Skipping retry for already-processed message', {
        message_id: payload.message_id,
      });
      return;
    }

    try {
      await this.tracker.track({
        conversation_id: payload.conversation_id,
        message_id: payload.message_id,
        entity_type: EntityType.MESSAGE,
        status: LifecycleStatus.CONSUMED_BY_BACKEND,
        metadata: { trace_id: envelope.trace_id },
        idempotency_key: `consume:${payload.message_id}`,
      });

      messagesConsumed.inc();
      this.logger.info('Message consumed', {
        message_id: payload.message_id,
        trace_id: envelope.trace_id,
      });

      await this.processor.process(envelope);
    } catch (err) {
      this.logger.error('Message handling failed', { message_id: payload.message_id }, err as Error);
    }
  }
}
