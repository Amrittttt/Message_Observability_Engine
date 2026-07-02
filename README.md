# Message Observability Engine

Production-grade end-to-end message tracking and observability for a distributed chatbot pipeline (Socket.IO gateway → Redis Pub/Sub → LLM backend → chunked AI responses).

## Architecture

```
Client ↔ Gateway (Socket.IO) ↔ Redis Pub/Sub ↔ Backend (LLM/RAG)
                ↓                      ↓
           Tracker Service ←────────────┘
                ↓
           PostgreSQL + Prometheus/Grafana
```

See [docs/SUBMISSION_DESIGN.md](docs/SUBMISSION_DESIGN.md) for the design proposal and [docs/RUN_AND_VERIFY.md](docs/RUN_AND_VERIFY.md) for setup and verification.

## Quick Start

### Prerequisites

- Docker & Docker Compose
- Node.js 20+ (for local development)

### Run with Docker

```bash
docker-compose up --build
```

Services:

| Service | URL | Description |
|---------|-----|-------------|
| Gateway | ws://localhost:3000 | Socket.IO WebSocket server |
| Tracker API | http://localhost:4000 | Lifecycle event API |
| Prometheus | http://localhost:9090 | Metrics |
| Grafana | http://localhost:3001 | Dashboards (admin/admin) |
| PostgreSQL | localhost:5432 | Event store |

### Local Development

```bash
# Install dependencies
npm install

# Start infrastructure
docker-compose up -d postgres redis prometheus grafana

# Run migrations
set DATABASE_URL=postgres://moe:moe_secret@localhost:5432/message_observability
npm run migrate

# Build shared package
npm run build -w shared

# Start services (separate terminals)
npm run dev:tracker
npm run dev:gateway
npm run dev:backend
```

### Test Client

```bash
node scripts/test-client.js
```

## API Examples

### Ingest lifecycle event

```bash
curl -X POST http://localhost:4000/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "conversation_id": "conv-123",
    "message_id": "msg-456",
    "entity_type": "MESSAGE",
    "status": "RECEIVED_BY_GATEWAY",
    "source_service": "gateway"
  }'
```

### Get message lifecycle trace

```bash
curl http://localhost:4000/api/v1/messages/{message_id}/lifecycle
```

### Dashboard stats

```bash
curl http://localhost:4000/api/v1/stats
```

### Active failures

```bash
curl "http://localhost:4000/api/v1/failures?unresolved=true"
```

## Project Structure

```
├── gateway/           # Socket.IO server, Pub/Sub publish, chunk delivery
├── backend/           # Pub/Sub consumer, LLM processing, chunk emission
├── tracker-service/   # Event API, failure detector, retry worker
├── shared/            # Types, TrackerClient, structured logger
├── database/          # PostgreSQL schema and migrations
├── monitoring/        # Prometheus, Grafana, alert rules
├── docs/              # Submission design + run guide
└── scripts/           # Test client
```

## Lifecycle States

`RECEIVED_BY_GATEWAY` → `PUBLISHED_TO_QUEUE` → `CONSUMED_BY_BACKEND` → `PROCESSING_STARTED` → `STREAMING` → `STREAM_COMPLETE` → `CHUNK_CREATED` → `PROCESSING_COMPLETED` → `EMISSION_STARTED` → `CHUNK_EMITTED` → `EMISSION_COMPLETED` → `DELIVERED_TO_CLIENT` → `ACK_RECEIVED`

Terminal: `FAILED` | `TIMEOUT`

Key failure stages: `GATEWAY_PUBLISH`, `BACKEND_CONSUME`, `BACKEND_PROCESSING`, `EMISSION_NEVER_STARTED`, `CHUNK_EMISSION`, `CLIENT_DELIVERY`, `ACK_MISSING` — see [docs/SUBMISSION_DESIGN.md](docs/SUBMISSION_DESIGN.md).

## Environment Variables

| Variable | Default | Service |
|----------|---------|---------|
| `DATABASE_URL` | postgres://moe:moe_secret@localhost:5432/message_observability | tracker |
| `REDIS_URL` | redis://localhost:6379 | all |
| `TRACKER_URL` | http://localhost:4000 | gateway, backend |
| `SIMULATE_FAILURE_RATE` | 0.05 | backend |
| `FAILURE_DETECTOR_INTERVAL_MS` | 5000 | tracker |
| `RETRY_WORKER_INTERVAL_MS` | 3000 | tracker |

## License

MIT
