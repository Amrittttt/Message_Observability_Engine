import { Server, Socket } from 'socket.io';
import { createAdapter } from '@socket.io/redis-adapter';
import Redis from 'ioredis';
import { v4 as uuidv4 } from 'uuid';
import {
  TrackerClient,
  StructuredLogger,
  LifecycleStatus,
  EntityType,
  PubSubEnvelope,
  UserMessagePayload,
  ChunkPayload,
  StreamCompletePayload,
} from '@moe/shared';
import {
  messagesReceived,
  messagesPublished,
  chunksDelivered,
  acksForwarded,
  publishLatency,
  deliveryLatency,
} from './metrics';

const PUBSUB_CHANNEL = process.env.PUBSUB_CHANNEL ?? 'chatbot:messages';
const CHUNK_CHANNEL = process.env.CHUNK_CHANNEL ?? 'chatbot:chunks';
const STREAM_COMPLETE_CHANNEL = process.env.STREAM_COMPLETE_CHANNEL ?? 'chatbot:stream_complete';

export function setupSocketHandlers(
  io: Server,
  pubClient: Redis,
  subClient: Redis,
  tracker: TrackerClient,
  logger: StructuredLogger
): void {
  // Subscribe to AI response chunks and stream-complete signals from backend
  subClient.subscribe(CHUNK_CHANNEL, STREAM_COMPLETE_CHANNEL);
  subClient.on('message', async (channel, message) => {
    try {
      if (channel === CHUNK_CHANNEL) {
        const chunk: ChunkPayload = JSON.parse(message);
        await handleIncomingChunk(io, chunk, tracker, logger);
      } else if (channel === STREAM_COMPLETE_CHANNEL) {
        const complete: StreamCompletePayload = JSON.parse(message);
        await handleStreamComplete(io, complete, logger);
      }
    } catch (err) {
      logger.error('Failed to process Redis message', { channel }, err as Error);
    }
  });

  // Subscribe to recovery retries
  subClient.subscribe('moe:recovery:gateway');
  subClient.on('message', async (channel, message) => {
    if (channel !== 'moe:recovery:gateway') return;
    try {
      const recovery = JSON.parse(message);
      logger.info('Recovery retry received', recovery);
      // Re-publish or re-deliver based on failure_stage
      if (recovery.failure_stage === 'GATEWAY_PUBLISH' && recovery.payload) {
        await republishMessage(pubClient, recovery.payload, tracker, logger);
      }
    } catch (err) {
      logger.error('Recovery handler failed', {}, err as Error);
    }
  });

  io.on('connection', (socket: Socket) => {
    logger.info('Client connected', { socket_id: socket.id });

    socket.on('join_conversation', (conversationId: string) => {
      socket.join(`conv:${conversationId}`);
      logger.debug('Client joined conversation', {
        socket_id: socket.id,
        conversation_id: conversationId,
      });
    });

    socket.on('user_message', async (data: { conversation_id: string; content: string }) => {
      await handleUserMessage(socket, data, pubClient, tracker, logger);
    });

    socket.on('chunk_ack', async (data: {
      conversation_id: string;
      message_id: string;
      chunk_id: string;
    }) => {
      await handleChunkAck(socket, data, tracker, logger);
    });

    socket.on('disconnect', () => {
      logger.debug('Client disconnected', { socket_id: socket.id });
    });
  });
}

async function handleUserMessage(
  socket: Socket,
  data: { conversation_id: string; content: string },
  pubClient: Redis,
  tracker: TrackerClient,
  logger: StructuredLogger
): Promise<void> {
  const messageId = uuidv4();
  const clientId = socket.id;

  messagesReceived.inc();

  const payload: UserMessagePayload = {
    conversation_id: data.conversation_id,
    message_id: messageId,
    content: data.content,
    client_id: clientId,
    timestamp: new Date().toISOString(),
  };

  // Stage 1: Track gateway receive
  await tracker.track({
    conversation_id: data.conversation_id,
    message_id: messageId,
    entity_type: EntityType.MESSAGE,
    status: LifecycleStatus.RECEIVED_BY_GATEWAY,
    metadata: { client_id: clientId, content_length: data.content.length },
  });

  logger.info('Message received', {
    conversation_id: data.conversation_id,
    message_id: messageId,
    client_id: clientId,
  });

  // Acknowledge receipt to client immediately
  socket.emit('message_accepted', { message_id: messageId });

  // Stage 2: Publish to Pub/Sub (Redis)
  const publishEnd = publishLatency.startTimer();
  try {
    const envelope: PubSubEnvelope = {
      type: 'USER_MESSAGE',
      payload,
      trace_id: uuidv4(),
      published_at: new Date().toISOString(),
    };

    await pubClient.publish(PUBSUB_CHANNEL, JSON.stringify(envelope));

    await tracker.track({
      conversation_id: data.conversation_id,
      message_id: messageId,
      entity_type: EntityType.MESSAGE,
      status: LifecycleStatus.PUBLISHED_TO_QUEUE,
      metadata: { channel: PUBSUB_CHANNEL, trace_id: envelope.trace_id },
    });

    messagesPublished.inc({ status: 'success' });
    logger.info('Message published to queue', {
      message_id: messageId,
      trace_id: envelope.trace_id,
    });
  } catch (err) {
    messagesPublished.inc({ status: 'failure' });
    await tracker.track({
      conversation_id: data.conversation_id,
      message_id: messageId,
      entity_type: EntityType.MESSAGE,
      status: LifecycleStatus.FAILED,
      metadata: { stage: 'GATEWAY_PUBLISH', error: (err as Error).message },
    });
    logger.error('Failed to publish message', { message_id: messageId }, err as Error);
    socket.emit('message_error', { message_id: messageId, error: 'publish_failed' });
  } finally {
    publishEnd();
  }
}

async function handleIncomingChunk(
  io: Server,
  chunk: ChunkPayload,
  tracker: TrackerClient,
  logger: StructuredLogger
): Promise<void> {
  const deliveryEnd = deliveryLatency.startTimer();

  try {
    // Track chunk arrival at gateway
    await tracker.track({
      conversation_id: chunk.conversation_id,
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
      entity_type: EntityType.CHUNK,
      status: LifecycleStatus.DELIVERED_TO_GATEWAY,
      chunk_sequence: chunk.chunk_sequence,
      total_expected_chunks: chunk.total_chunks,
      metadata: { content_length: chunk.content.length },
    });

    const room = `conv:${chunk.conversation_id}`;
    io.to(room).emit('ai_chunk', {
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
      chunk_sequence: chunk.chunk_sequence,
      total_chunks: chunk.total_chunks ?? null,
      is_final: chunk.is_final ?? false,
      content: chunk.content,
    });

    await tracker.track({
      conversation_id: chunk.conversation_id,
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
      entity_type: EntityType.CHUNK,
      status: LifecycleStatus.DELIVERED_TO_CLIENT,
      chunk_sequence: chunk.chunk_sequence,
      total_expected_chunks: chunk.total_chunks,
    });

    chunksDelivered.inc({ status: 'success' });
    logger.info('Chunk delivered to client', {
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
      sequence: chunk.chunk_sequence,
    });
  } catch (err) {
    chunksDelivered.inc({ status: 'failure' });
    await tracker.track({
      conversation_id: chunk.conversation_id,
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
      entity_type: EntityType.CHUNK,
      status: LifecycleStatus.FAILED,
      metadata: { stage: 'CLIENT_DELIVERY', error: (err as Error).message },
    });
    logger.error('Chunk delivery failed', { chunk_id: chunk.chunk_id }, err as Error);
  } finally {
    deliveryEnd();
  }
}

async function handleStreamComplete(
  io: Server,
  complete: StreamCompletePayload,
  logger: StructuredLogger
): Promise<void> {
  const room = `conv:${complete.conversation_id}`;
  io.to(room).emit('stream_complete', {
    message_id: complete.message_id,
    final_chunk_count: complete.final_chunk_count,
    finish_reason: complete.finish_reason,
  });

  logger.info('Stream complete delivered to client', {
    message_id: complete.message_id,
    final_chunk_count: complete.final_chunk_count,
  });
}

async function handleChunkAck(
  socket: Socket,
  data: { conversation_id: string; message_id: string; chunk_id: string },
  tracker: TrackerClient,
  logger: StructuredLogger
): Promise<void> {
  await tracker.ack({
    conversation_id: data.conversation_id,
    message_id: data.message_id,
    chunk_id: data.chunk_id,
    client_id: socket.id,
  });

  acksForwarded.inc();
  logger.debug('ACK forwarded', {
    message_id: data.message_id,
    chunk_id: data.chunk_id,
    client_id: socket.id,
  });
}

async function republishMessage(
  pubClient: Redis,
  payload: UserMessagePayload,
  tracker: TrackerClient,
  logger: StructuredLogger
): Promise<void> {
  const envelope: PubSubEnvelope = {
    type: 'USER_MESSAGE',
    payload,
    trace_id: uuidv4(),
    published_at: new Date().toISOString(),
  };

  await pubClient.publish(PUBSUB_CHANNEL, JSON.stringify(envelope));
  await tracker.track({
    conversation_id: payload.conversation_id,
    message_id: payload.message_id,
    entity_type: EntityType.MESSAGE,
    status: LifecycleStatus.PUBLISHED_TO_QUEUE,
    metadata: { retry: true, trace_id: envelope.trace_id },
  });

  logger.info('Message republished via recovery', { message_id: payload.message_id });
}

export function createRedisClients(redisUrl: string): { pubClient: Redis; subClient: Redis } {
  const pubClient = new Redis(redisUrl);
  const subClient = pubClient.duplicate();
  return { pubClient, subClient };
}

export async function setupRedisAdapter(io: Server, pubClient: Redis, subClient: Redis): Promise<void> {
  io.adapter(createAdapter(pubClient, subClient));
}
