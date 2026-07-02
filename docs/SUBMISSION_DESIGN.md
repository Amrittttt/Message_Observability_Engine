# Message Drop Observability — Design Proposal

**System:** Shopify iframe chatbot · Socket.IO gateway · Redis socket adapter · Pub/Sub · LLM/RAG backend  
**Symptom:** 3–5 AI chunks per user message; missing chunks, dropped responses, silent backend crashes  
**Scope:** ≤3 pages — problem, architecture, lifecycle model, and deliberate trade-offs

---

## 1. Problem & Design Thesis

**The real failure is not message loss — it is root-cause blindness.**

When a merchant reports “the bot stopped mid-sentence,” engineering must grep four services and guess: Pub/Sub? LLM timeout? Redis publish? WebSocket? A missing final chunk looks identical to a model still generating. A blended “99% success rate” hides that delivery succeeded but every client ACK failed.

**Thesis:** Observability is a **sidecar Tracker** — append-only lifecycle per `message_id` and `chunk_id`, gap detection on *which transition never occurred*, classified `failure_stage`, one queryable trace for on-call.

**Why sidecar, not richer logs?** Logs are siloed by service. We need a **single cross-service timeline** with idempotent writes and relational queries (“A happened but B did not within N seconds”). PostgreSQL + Tracker achieves this without coupling observability into the LLM hot path.

**Deprioritized:** Replacing Pub/Sub, custom UI beyond Grafana, guaranteed delivery (we **observe, classify, retry** — not replace transport), single binary success metric.

---

## 2. System Architecture

### 2.1 Component view

```
                         MESSAGE PIPELINE (hot path)
  ┌──────────┐  WebSocket   ┌─────────────────┐  user_msg   ┌─────────────────┐
  │  Client  │◄────────────►│ Socket Gateway  │────────────►│ Backend (LLM)   │
  │ (iframe) │  ai_chunk   │ Socket.IO+Redis │◄────────────│  RAG + chunking │
  │          │  chunk_ack  │     adapter     │  ai_chunks  │                 │
  └──────────┘              └────────┬────────┘             └────────┬────────┘
                                     │                                  │
                                     │         Redis Pub/Sub            │
                                     └──────────────┬───────────────────┘
                                                    │
                    OBSERVABILITY (sidecar, async)  │
                                                    ▼
                              ┌─────────────────────────────────┐
                              │        Tracker Service          │
                              │  ┌───────────┐ ┌─────────────┐  │
                              │  │ Event API │ │ Failure Det.│  │
                              │  └─────┬─────┘ └──────┬──────┘  │
                              │        │      ┌──────┴──────┐  │
                              │        │      │Retry Worker │──┼──► recovery Pub/Sub
                              │        ▼      └─────────────┘  │
                              │   PostgreSQL (source of truth)  │
                              └────────────────┬────────────────┘
                                               ▼
                                    Prometheus / Grafana
```

| Component | Role |
|-----------|------|
| **Gateway** | Receive message → publish → deliver chunks → collect ACK |
| **Backend** | Consume → generate LLM chunks → emit to Redis |
| **Tracker** | Ingest events (idempotent), detect gaps, retry, reconcile |
| **PostgreSQL** | Events, message/chunk state, failures, DLQ, health scores |
| **Prometheus/Grafana** | Fleet metrics, failure breakdown, delivery vs ACK rates |

**Why PostgreSQL?** Lifecycle tracking needs ACID upserts, idempotency keys, and joins across messages and chunks. Kafka/ClickHouse scale ingest later; they are weaker as per-message system of record today.

**Reliability:** Non-blocking tracker client · idempotent events · exponential-backoff retry · DLQ.

---

## 3. Lifecycle Model — Core Design

Most pipelines use one “backend done” flag. That **cannot localize** generation failure vs emission failure vs delivery failure.

### 3.1 End-to-end state flow

```
  GATEWAY              BACKEND — GENERATION          BACKEND — EMISSION         GATEWAY — DELIVERY
  ───────              ────────────────────          ──────────────────         ──────────────────

  RECEIVED
      │
      ▼
  PUBLISHED ──────► CONSUMED
                        │
                        ▼
                  PROCESSING_STARTED
                        │
                        ▼
                    STREAMING ─────────────► STREAM_COMPLETE  (final_chunk_count = N)
                        │                           │
                        ▼                           │
                  CHUNK_CREATED (×N)                │
                        │                           │
                        ▼                           │
               PROCESSING_COMPLETED                 │
                        │                           │
                        └──────────► EMISSION_STARTED
                                           │
                                           ▼
                                    CHUNK_EMITTED (×N)
                                           │
                                           ▼
                                    EMISSION_COMPLETED
                                           │
                                           └──────────► DELIVERED_TO_CLIENT (×N)
                                                              │
                                                              ▼
                                                         ACK_RECEIVED (×N)
```

**Critical insight — Processing vs Emission:**  
LLM can finish (`PROCESSING_COMPLETED`) and the process crashes before `redis.publish`. Labeling this `BACKEND_PROCESSING` sends on-call to the model team. The correct stage is **`EMISSION_NEVER_STARTED`** — fix Redis, memory, or deploy stability.

### 3.2 Where failures attach (failure localization map)

```
  RECEIVED ──► PUBLISHED ──► CONSUMED ──► PROCESSING ──► PROC_DONE ──► EMISSION ──► DELIVERED ──► ACK
      │             │             │              │              │            │            │          │
      │             │             │              │              │            │            │          │
   (rare)      GATEWAY_      BACKEND_       BACKEND_      EMISSION_    CHUNK_      CLIENT_    ACK_
              PUBLISH       CONSUME        PROCESSING    NEVER_       EMISSION    DELIVERY   MISSING
                                                             STARTED
```

| `failure_stage` | Stuck after | Likely cause |
|-----------------|-------------|--------------|
| `GATEWAY_PUBLISH` | `RECEIVED_BY_GATEWAY` | Gateway → Pub/Sub |
| `BACKEND_CONSUME` | `PUBLISHED_TO_QUEUE` | Consumer lag / crash |
| `BACKEND_PROCESSING` | `PROCESSING_STARTED` | LLM/RAG timeout or crash |
| `EMISSION_NEVER_STARTED` | `PROCESSING_COMPLETED` | Crash between generation and Redis publish |
| `CHUNK_EMISSION` | partial `CHUNK_EMITTED` | Redis publish error |
| `CLIENT_DELIVERY` / `MISSING_FINAL_CHUNK` | post-`STREAM_COMPLETE` gap | Socket adapter / WebSocket |
| `ACK_MISSING` | `DELIVERED_TO_CLIENT` | iframe client / network |

### 3.3 Streaming boundary

Chunk count **N is unknown until generation ends.**

| State | Meaning |
|-------|---------|
| `STREAMING` | Generation open; do not check final chunk count |
| `STREAM_COMPLETE` | `final_chunk_count` is authoritative |
| Gap detection | Only after `STREAM_COMPLETE` — enumerate sequences `1..N` |

Without this boundary, inter-chunk silence is indistinguishable from a dropped final chunk.

### 3.4 Adaptive timeouts

Fixed 30s/60s thresholds false-positive on large RAG prompts. Per-message deadlines use:

1. **Workload scaling** — `prompt_tokens`, `rag_doc_count`
2. **Historical p95** — self-tuning from `pipeline_latency`
3. **Token-rate EMA** — inter-chunk budget follows stream rhythm
4. **`GENERATION_HEARTBEAT`** — extends deadline during long RAG silence

Infrastructure hops (gateway publish, WebSocket) keep **short static** timeouts.

### 3.5 Delivery ≠ ACK (operator metrics)

| Metric | Formula |
|--------|---------|
| **Delivery completion** | `DELIVERED_TO_CLIENT / expected_chunks` |
| **ACK completion** | `ACK_RECEIVED / expected_chunks` |

**100% delivery + 0% ACK** → gateway healthy; client/ACK path broken. A single blended rate would imply delivery failed — wrong triage.

### 3.6 Message Health Score (0–100)

| Dimension | Weight | Measures |
|-----------|--------|----------|
| Delivery integrity | 40% | Chunks ACKed / expected |
| Pipeline integrity | 25% | Generation + emission completed |
| Latency quality | 20% | E2E vs SLO |
| Operational friction | 15% | Retries, failures, DLQ |

Score maps to alert priority: **0 → P1**, partial delivery → P2/P3, **90+ → no page**.

### 3.7 Reconciliation

Prometheus counters count ingest attempts, not logical truth. Per `message_id`:

```
consumed ≤ processed ≤ emitted ≤ delivered ≤ acked
```

`GET /api/v1/reconciliation` — fleet and per-message invariant checks.

---

## 4. Happy Path & Failure Detection

### 4.1 Happy path (one message, N chunks)

```
Client     Gateway      Pub/Sub      Backend       Tracker
  │           │            │            │             │
  │─user_msg─►│            │            │             │
  │           │──RECEIVED─────────────────────────────►│
  │◄accepted──│            │            │             │
  │           │─publish───►│            │             │
  │           │──PUBLISHED────────────────────────────►│
  │           │            │─deliver───►│             │
  │           │            │            │──CONSUMED──►│
  │           │            │            │──STREAMING─►│
  │           │            │            │──STREAM_COMPLETE (N=5)
  │           │            │            │──PROC_DONE──►│
  │           │            │            │──EMIT_START►│
  │           │            │◄─chunk 1───│──CHUNK_EMIT►│
  │◄─chunk 1──│            │            │             │
  │─ack 1────►│──ACK──────────────────────────────────►│
  │           │            │     ... repeat ×N ...     │
```

### 4.2 Failure path: crash after generation, before emission

```
Backend          Tracker           Failure Detector        Retry Worker
   │                │                     │                     │
   │──PROC_DONE────►│                     │                     │
   X crash          │                     │                     │
   (no EMISSION)    │                     │                     │
                    │◄──── poll every 5s ──│                     │
                    │                     │                     │
                    │  rule: PROC_DONE + no EMISSION_STARTED    │
                    │       within 5s → EMISSION_NEVER_STARTED    │
                    │◄────────────────────│                     │
                    │──record failure────►│                     │
                    │──enqueue retry────────────────────────────►│
                    │                     │                     │──► recovery channel
```

**On-call triage:** `GET /api/v1/messages/{id}/lifecycle` → events, chunks, `failure_stage`, health score, delivery/ACK rates.  
**Fleet view:** Grafana — failure-stage breakdown, delivery/ACK gauges, health score p95.

---

## 5. Mapping to the Assignment Problem

| Stated symptom | How we localize it |
|----------------|-------------------|
| 1–2 of 5 chunks missing | Sequence gap after `STREAM_COMPLETE` → `MISSING_FINAL_CHUNK` |
| Full AI response missing | Last lifecycle state + `EMISSION_*` or `BACKEND_PROCESSING` |
| Backend crash, no client response | `PROCESSING_STARTED` without `PROCESSING_COMPLETED`, or `EMISSION_NEVER_STARTED` |
| “Where did it drop?” | `failure_stage` on `/failures` + per-message lifecycle API |

---

## 6. What We Chose Not to Build

| Omitted | Rationale |
|---------|-----------|
| Kafka as primary store | Per-message consistency > ingest TPS at current scale |
| OpenTelemetry everywhere | Explicit lifecycle events suffice; lower coupling in v1 |
| One blended completion % | Conflates delivery and ACK |
| Fixed LLM timeouts | False positives on RAG-heavy prompts |
| Inline tracking in hot path | Async sidecar; chat never blocks on tracker |

---

## 7. Summary

A **tracker-centric observability layer** whose value is **answerability**: for any `message_id`, *where did the pipeline break, and what should on-call fix?*

**Distinctive choices:**
1. **Generation / Emission / Delivery** as separate phases
2. **`STREAM_COMPLETE`** as the stream boundary for chunk counting
3. **Adaptive, workload-aware timeouts**
4. **Delivery vs ACK completion** — not a misleading blended rate
5. **Message Health Score** — incident priority beyond binary success
6. **Reconciliation API** — logical consistency over raw counters

**Runnable code:** `gateway/`, `backend/`, `tracker-service/`, `database/`, `monitoring/` — see [RUN_AND_VERIFY.md](./RUN_AND_VERIFY.md).
