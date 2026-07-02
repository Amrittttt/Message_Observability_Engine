# Run & Verify Guide

## What went wrong with `docker-compose up --build`?

The error `TLS handshake timeout` while pulling images from Docker Hub is a **network issue**, not a project bug. Large images (Grafana ~123MB, Prometheus, Postgres) failed mid-download.

**Fix options (try in order):**

1. **Retry** — often transient:
   ```powershell
   docker-compose pull
   docker-compose up --build
   ```

2. **Pull one image at a time** (more reliable on slow connections):
   ```powershell
   docker pull postgres:16-alpine
   docker pull redis:7-alpine
   docker pull prom/prometheus:v2.53.0
   docker pull grafana/grafana:11.1.0
   docker-compose up --build
   ```

3. **Infra-only Docker + local Node** (recommended if pulls keep failing) — see below.

---

## Option A: Full Docker Stack

```powershell
cd c:\message-observability-engine
docker-compose up --build
```

Wait until all services are healthy (~2–3 min first time).

| Service | URL |
|---------|-----|
| Gateway (WebSocket) | http://localhost:3000 |
| Tracker API | http://localhost:4000 |
| Backend metrics | http://localhost:4001 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3001 (admin / admin) |

---

## Option B: Infra in Docker, Apps Locally (best for pull failures)

### 1. Start only Postgres + Redis

```powershell
cd c:\message-observability-engine
docker-compose -f docker-compose.infra.yml up -d
```

### 2. Install, build, migrate

```powershell
npm install
npm run build
$env:DATABASE_URL = "postgres://moe:moe_secret@localhost:5432/message_observability"
npm run migrate
```

### 3. Start app services (3 separate terminals)

```powershell
# Terminal 1
$env:DATABASE_URL = "postgres://moe:moe_secret@localhost:5432/message_observability"
$env:REDIS_URL = "redis://localhost:6379"
npm run dev:tracker

# Terminal 2
$env:REDIS_URL = "redis://localhost:6379"
$env:TRACKER_URL = "http://localhost:4000"
npm run dev:gateway

# Terminal 3
$env:REDIS_URL = "redis://localhost:6379"
$env:TRACKER_URL = "http://localhost:4000"
$env:SIMULATE_FAILURE_RATE = "0"
npm run dev:backend
```

Set `SIMULATE_FAILURE_RATE=0` for predictable test runs.

---

## Verify Everything Works

### Step 1 — Health checks

```powershell
curl http://localhost:4000/api/v1/health
curl http://localhost:3000/health
curl http://localhost:4001/health
```

Expected: `{"status":"ok",...}` for each.

### Step 2 — Run test client (sends 3 messages end-to-end)

```powershell
node scripts/test-client.js 3
```

Expected output:
- `Connected: <socket-id>`
- `Message accepted: <uuid>` per message
- `Chunk 1/5: ...` lines for each AI chunk
- **Lifecycle Traces** showing event chain per message
- **Pipeline Stats** JSON at the end

### Step 3 — Inspect a message lifecycle

Copy a `message_id` from test output, then:

```powershell
curl http://localhost:4000/api/v1/messages/<message_id>/lifecycle
```

Verify states include:
`RECEIVED_BY_GATEWAY` → `PUBLISHED_TO_QUEUE` → `CONSUMED_BY_BACKEND` → `PROCESSING_STARTED` → `STREAMING` → `PROCESSING_COMPLETED` → `EMISSION_STARTED` → `CHUNK_EMITTED` → `DELIVERED_TO_CLIENT` → `ACK_RECEIVED`

### Step 4 — Message health score

```powershell
curl http://localhost:4000/api/v1/messages/<message_id>/health
curl http://localhost:4000/api/v1/health/fleet
```

Expected: `score` near 100 for successful runs, `grade: "A"`, breakdown with four dimensions.

### Step 5 — Fleet stats & failures

```powershell
curl http://localhost:4000/api/v1/stats
curl "http://localhost:4000/api/v1/failures?unresolved=true"
```

### Step 6 — Prometheus metrics (if running full Docker)

Open http://localhost:9090 and query:

```
moe_events_ingested_total
moe_message_health_score_bucket
gateway_messages_received_total
```

### Step 7 — Grafana dashboard (if running full Docker)

1. Open http://localhost:3001 → login `admin` / `admin`
2. Dashboard: **Message Observability Pipeline**

---

## Optional: Test failure scenarios

```powershell
# Backend injects ~5% random failures
$env:SIMULATE_FAILURE_RATE = "0.05"
npm run dev:backend

# Crash after generation, before Redis emission
$env:SIMULATE_PRE_EMISSION_CRASH = "true"
npm run dev:backend
```

Then check failures:

```powershell
curl "http://localhost:4000/api/v1/failures?unresolved=true"
```

Look for `EMISSION_NEVER_STARTED` or `CHUNK_EMISSION` stages.

---

## Stop services

```powershell
# Full stack
docker-compose down

# Infra only
docker-compose -f docker-compose.infra.yml down
```

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| TLS timeout pulling images | Use Option B (infra-only compose) |
| `ECONNREFUSED` on 4000 | Start tracker first; wait for migrations |
| `ECONNREFUSED` on 5432 | `docker-compose -f docker-compose.infra.yml up -d` |
| No chunks received | Ensure backend + gateway + redis all running |
| Test client hangs | Check gateway on port 3000, firewall allows WebSocket |
