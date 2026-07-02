/**
 * Test client for the message observability pipeline.
 * Usage: node scripts/test-client.js [message_count]
 */
const { io } = require('socket.io-client');
const { randomUUID } = require('crypto');

const GATEWAY_URL = process.env.GATEWAY_URL ?? 'http://localhost:3000';
const TRACKER_URL = process.env.TRACKER_URL ?? 'http://localhost:4000';
const MESSAGE_COUNT = parseInt(process.argv[2] ?? '3', 10);

async function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function checkLifecycle(messageId) {
  const res = await fetch(`${TRACKER_URL}/api/v1/messages/${messageId}/lifecycle`);
  if (!res.ok) return null;
  return res.json();
}

async function main() {
  const conversationId = randomUUID();
  console.log(`Connecting to ${GATEWAY_URL}`);
  console.log(`Conversation: ${conversationId}`);

  const socket = io(GATEWAY_URL, { transports: ['websocket'] });

  const results = [];

  socket.on('connect', () => {
    console.log(`Connected: ${socket.id}`);
    socket.emit('join_conversation', conversationId);
  });

  socket.on('message_accepted', (data) => {
    console.log(`  ✓ Message accepted: ${data.message_id}`);
    results.push({ message_id: data.message_id, chunks: [], acked: 0 });
  });

  socket.on('ai_chunk', (chunk) => {
    console.log(`  ← Chunk ${chunk.chunk_sequence}/${chunk.total_chunks}: ${chunk.content.slice(0, 40)}...`);
    const entry = results.find((r) => r.message_id === chunk.message_id);
    if (entry) entry.chunks.push(chunk.chunk_id);

    socket.emit('chunk_ack', {
      conversation_id: conversationId,
      message_id: chunk.message_id,
      chunk_id: chunk.chunk_id,
    });
  });

  socket.on('message_error', (data) => {
    console.log(`  ✗ Message error: ${data.message_id} — ${data.error}`);
  });

  await new Promise((resolve) => socket.on('connect', resolve));

  for (let i = 0; i < MESSAGE_COUNT; i++) {
    console.log(`\nSending message ${i + 1}/${MESSAGE_COUNT}...`);
    socket.emit('user_message', {
      conversation_id: conversationId,
      content: `Test message ${i + 1}: What products do you recommend?`,
    });
    await sleep(3000);
  }

  console.log('\nWaiting for pipeline to settle...');
  await sleep(8000);

  console.log('\n--- Lifecycle Traces ---');
  for (const entry of results) {
    const lifecycle = await checkLifecycle(entry.message_id);
    if (!lifecycle) {
      console.log(`\n${entry.message_id}: not found in tracker`);
      continue;
    }

    const statuses = lifecycle.events.map((e) => e.status);
    const chunkStatuses = lifecycle.chunks.map(
      (c) => `chunk ${c.chunk_sequence}: ${c.current_status}`
    );
    const failures = lifecycle.failures.map((f) => f.failure_stage);

    console.log(`\nMessage: ${entry.message_id}`);
    console.log(`  Status: ${lifecycle.message?.current_status}`);
    console.log(`  Events: ${statuses.join(' → ')}`);
    console.log(`  Chunks: ${chunkStatuses.join(', ') || 'none'}`);
    if (failures.length) console.log(`  Failures: ${failures.join(', ')}`);
  }

  const statsRes = await fetch(`${TRACKER_URL}/api/v1/stats`);
  const stats = await statsRes.json();
  console.log('\n--- Pipeline Stats ---');
  console.log(JSON.stringify(stats, null, 2));

  socket.disconnect();
  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
