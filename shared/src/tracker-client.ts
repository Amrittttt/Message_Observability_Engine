import { TrackEventPayload, AckPayload } from './types';

export interface TrackerClientConfig {
  baseUrl: string;
  serviceName: string;
  timeoutMs?: number;
  maxRetries?: number;
}

/**
 * HTTP client for emitting lifecycle events to the tracker service.
 * Implements exponential backoff for transient failures.
 */
export class TrackerClient {
  private readonly baseUrl: string;
  private readonly serviceName: string;
  private readonly timeoutMs: number;
  private readonly maxRetries: number;

  constructor(config: TrackerClientConfig) {
    this.baseUrl = config.baseUrl.replace(/\/$/, '');
    this.serviceName = config.serviceName;
    this.timeoutMs = config.timeoutMs ?? 5000;
    this.maxRetries = config.maxRetries ?? 3;
  }

  async track(payload: Omit<TrackEventPayload, 'source_service'>): Promise<void> {
    const body: TrackEventPayload = {
      ...payload,
      source_service: this.serviceName,
      timestamp: payload.timestamp ?? new Date().toISOString(),
    };
    await this.requestWithRetry('/api/v1/events', 'POST', body);
  }

  async ack(payload: AckPayload): Promise<void> {
    await this.requestWithRetry('/api/v1/acks', 'POST', {
      ...payload,
      timestamp: payload.timestamp ?? new Date().toISOString(),
    });
  }

  private async requestWithRetry(
    path: string,
    method: string,
    body: unknown,
    attempt = 0
  ): Promise<void> {
    try {
      const controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), this.timeoutMs);

      const response = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
        signal: controller.signal,
      });

      clearTimeout(timeout);

      if (!response.ok) {
        const text = await response.text();
        throw new Error(`Tracker API ${response.status}: ${text}`);
      }
    } catch (error) {
      if (attempt < this.maxRetries) {
        const delay = Math.min(1000 * 2 ** attempt, 10000);
        await sleep(delay);
        return this.requestWithRetry(path, method, body, attempt + 1);
      }
      console.error(`[TrackerClient] Failed after ${this.maxRetries} retries:`, error);
      // Non-blocking: observability must not break the pipeline
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
