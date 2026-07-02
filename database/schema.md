# Database Schema Design

## Storage Choice: PostgreSQL

| Option | Pros | Cons | Verdict |
|--------|------|------|---------|
| **PostgreSQL** | ACID, relational joins, mature tooling, JSONB flexibility, strong consistency for lifecycle state | Not ideal for >100K events/sec analytics | **Selected** |
| ClickHouse | Excellent analytics at scale | Weaker transactional guarantees, harder idempotency | Analytics replica candidate |
| Redis Streams | Low latency, built-in consumer groups | Limited queryability, volatile without persistence tuning | Good for real-time buffer, not primary store |
| Kafka | High throughput event bus | Operational complexity, not a queryable database | Use as transport layer if scaling beyond Redis Pub/Sub |
| Elasticsearch | Full-text search, aggregations | Eventual consistency, complex cluster ops | Good for log search, not lifecycle state |

**Rationale:** Lifecycle tracking requires **exactly-once semantics per idempotency key**, **transactional updates** to message/chunk current status, and **complex failure detection queries** (e.g., "find all messages where status X occurred but status Y did not within N seconds"). PostgreSQL handles all of these natively.

At chatbot scale (~1K–50K messages/min), PostgreSQL with proper indexing sustains the write load. For analytics at 10x scale, add a read replica or stream events to ClickHouse.

## Entity Relationship

```
messages (1) ──< chunks (N)
messages (1) ──< lifecycle_events (N)
chunks   (1) ──< lifecycle_events (N)
messages (1) ──< failures (N)
messages (1) ──< retry_queue (N)
```

## Key Indexes

- `lifecycle_events(idempotency_key)` — UNIQUE partial index for idempotency
- `messages(current_status, updated_at)` — partial index for stuck message detection
- `chunks(current_status, updated_at)` — partial index for stuck chunk detection
- `retry_queue(next_retry_at) WHERE status = 'PENDING'` — retry worker polling

## Idempotency Strategy

Each lifecycle event carries `idempotency_key = "{message_id}:{chunk_id}:{status}:{source_service}"`.
Duplicate inserts are rejected; the API returns 200 with the existing event.
