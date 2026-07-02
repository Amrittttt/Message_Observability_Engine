/**
 * Per-message completion rates — separates delivery from ACK.
 *
 * Delivery Completion = DELIVERED_TO_CLIENT / expected_chunks
 * ACK Completion      = ACK_RECEIVED / expected_chunks
 *
 * A message with all chunks delivered but zero ACKs shows 100% / 0%,
 * not a misleading blended "11% completion."
 */

export interface CompletionRateInput {
  expected_chunks: number;
  delivered_count: number;
  acked_count: number;
}

export interface CompletionRates {
  expected_chunks: number;
  delivered_count: number;
  acked_count: number;
  delivery_completion_rate_pct: number;
  ack_completion_rate_pct: number;
}

export function computeCompletionRates(input: CompletionRateInput): CompletionRates | null {
  const { expected_chunks, delivered_count, acked_count } = input;
  if (expected_chunks <= 0) return null;

  return {
    expected_chunks,
    delivered_count,
    acked_count,
    delivery_completion_rate_pct: round(Math.min(100, (delivered_count / expected_chunks) * 100)),
    ack_completion_rate_pct: round(Math.min(100, (acked_count / expected_chunks) * 100)),
  };
}

export interface FleetCompletionRates {
  expected_chunks_total: number;
  delivered_count_total: number;
  acked_count_total: number;
  delivery_completion_rate_pct: number;
  ack_completion_rate_pct: number;
  messages_included: number;
}

export function computeFleetCompletionRates(
  messages: Array<{ expected: number; delivered: number; acked: number }>
): FleetCompletionRates {
  const expected_chunks_total = messages.reduce((s, m) => s + m.expected, 0);
  const delivered_count_total = messages.reduce((s, m) => s + m.delivered, 0);
  const acked_count_total = messages.reduce((s, m) => s + m.acked, 0);

  return {
    expected_chunks_total,
    delivered_count_total,
    acked_count_total,
    delivery_completion_rate_pct:
      expected_chunks_total > 0
        ? round((delivered_count_total / expected_chunks_total) * 100)
        : 100,
    ack_completion_rate_pct:
      expected_chunks_total > 0
        ? round((acked_count_total / expected_chunks_total) * 100)
        : 100,
    messages_included: messages.length,
  };
}

function round(n: number): number {
  return Math.round(n * 10) / 10;
}
