# Alerting Rules Reference

All rules are defined in `monitoring/prometheus/alerts.yml` and evaluated every 15 seconds.

## Critical Alerts

| Alert | Condition | Action |
|-------|-----------|--------|
| **HighMessageDropRate** | >0.1 failures/sec for 2m | Page on-call; check Grafana failure breakdown |
| **BackendProcessingFailures** | Backend processing stage failures >0.05/s | Check LLM service health, backend logs |
| **StuckMessages** | >10 messages stuck >30s | Run failure detector manually; check Redis/DB |
| **DLQGrowth** | Any DLQ entries in 15m window | Manual replay from `/api/v1/dlq` |
| **TrackerServiceDown** | Tracker unreachable 1m | Pipeline runs blind; restore tracker ASAP |
| **GatewayDown** | Gateway unreachable 1m | All client connections lost |

## Warning Alerts

| Alert | Condition | Action |
|-------|-----------|--------|
| **GatewayPublishFailures** | Publish timeout rule firing | Check Redis connectivity from gateway |
| **ChunkEmissionFailures** | Chunks not emitted | Check Redis pub/sub, backend logs |
| **ClientDeliveryFailures** | WebSocket delivery issues | Check Socket.IO adapter, client network |
| **LowChunkCompletionRate** | <95% ACK rate | Client may not be sending ACKs; check iframe |
| **HighPipelineLatency** | P95 >30s | Scale backend workers; check LLM latency |

## Failure Detection Timeouts

| Rule | From Status | Missing Status | Timeout |
|------|-------------|----------------|---------|
| gateway_publish_timeout | RECEIVED_BY_GATEWAY | PUBLISHED_TO_QUEUE | 2s |
| backend_consume_timeout | PUBLISHED_TO_QUEUE | CONSUMED_BY_BACKEND | 5s |
| backend_processing_timeout | PROCESSING_STARTED | PROCESSING_COMPLETED | 60s |
| chunk_emission_timeout | CHUNK_CREATED | CHUNK_EMITTED | 3s |
| gateway_delivery_timeout | CHUNK_EMITTED | DELIVERED_TO_GATEWAY | 2s |
| client_delivery_timeout | DELIVERED_TO_GATEWAY | DELIVERED_TO_CLIENT | 3s |
| ack_missing_timeout | DELIVERED_TO_CLIENT | ACK_RECEIVED | 10s |

## Notification Integration

Wire Alertmanager in `prometheus.yml`:

```yaml
alerting:
  alertmanagers:
    - static_configs:
        - targets: ['alertmanager:9093']
```

Route to PagerDuty, Slack, or Opsgenie based on `severity` label.
