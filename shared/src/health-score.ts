/**
 * Message Health Score — composable delivery quality metric (0–100).
 *
 * Four dimensions weighted by user impact:
 *   Delivery Integrity   40 pts  — chunks ACKed / expected
 *   Pipeline Integrity   25 pts  — generation + emission succeeded
 *   Latency Quality      20 pts  — end-to-end SLO adherence
 *   Operational Friction 15 pts  — retries, failures, DLQ
 */

export type HealthGrade = 'A' | 'B' | 'C' | 'D' | 'F';

export interface HealthScoreInput {
  /** Terminal message status */
  current_status: string;
  /** Expected chunks (from STREAM_COMPLETE or PROCESSING_COMPLETED) */
  final_chunk_count: number | null;
  chunks_generated_count: number | null;
  chunks_emitted_count: number | null;
  chunks_acked_count: number;
  chunks_delivered_count: number;
  /** End-to-end latency: gateway receive → last ACK (ms) */
  e2e_latency_ms: number | null;
  /** Retry attempts for this message */
  retry_count: number;
  /** Unresolved failure records */
  failure_count: number;
  /** Moved to DLQ */
  in_dlq: boolean;
  /** Generation completed */
  processing_completed: boolean;
  /** Emission completed */
  emission_completed: boolean;
}

export interface HealthScoreBreakdown {
  delivery_integrity: number;
  pipeline_integrity: number;
  latency_quality: number;
  operational_friction: number;
}

export interface HealthScoreResult {
  score: number;
  grade: HealthGrade;
  breakdown: HealthScoreBreakdown;
  factors: string[];
  /** True when message reached terminal state and score is final */
  is_final: boolean;
}

export const HEALTH_SCORE_WEIGHTS = {
  delivery_integrity: 40,
  pipeline_integrity: 25,
  latency_quality: 20,
  operational_friction: 15,
} as const;

export const HEALTH_SLO = {
  /** Target end-to-end latency (gateway receive → last ACK) */
  e2e_target_ms: 15_000,
  /** Latency at which latency_quality component reaches 0 */
  e2e_max_ms: 60_000,
} as const;

export const HEALTH_GRADE_THRESHOLDS = {
  A: 90,
  B: 75,
  C: 50,
  D: 25,
  F: 0,
} as const;

const TERMINAL_FAILURE = new Set(['FAILED', 'TIMEOUT']);
const TERMINAL_SUCCESS = new Set(['STREAM_COMPLETE', 'EMISSION_COMPLETED', 'ACK_RECEIVED']);

export function computeHealthScore(input: HealthScoreInput): HealthScoreResult {
  const factors: string[] = [];
  const expected = input.final_chunk_count ?? input.chunks_generated_count ?? 0;

  // Complete failure: terminal error with zero delivery
  if (
    TERMINAL_FAILURE.has(input.current_status) &&
    input.chunks_acked_count === 0 &&
    input.chunks_delivered_count === 0
  ) {
    return finalize(0, breakdown(0, 0, 0, 0), ['complete_failure'], true);
  }

  if (input.in_dlq) {
    factors.push('dead_letter_queue');
    const partial = computePartialDimensions(input, expected, factors);
    return finalize(Math.min(partial.total, 10), partial.breakdown, factors, true);
  }

  const delivery = computeDeliveryIntegrity(input, expected, factors);
  const pipeline = computePipelineIntegrity(input, factors);
  const latency = computeLatencyQuality(input.e2e_latency_ms, factors);
  const friction = computeOperationalFriction(input, factors);

  const total = round(
    delivery + pipeline + latency + friction
  );

  const isFinal =
    TERMINAL_SUCCESS.has(input.current_status) ||
    TERMINAL_FAILURE.has(input.current_status) ||
    (expected > 0 && input.chunks_acked_count >= expected);

  // Cap partial scores during in-flight messages
  const cappedTotal = !isFinal && expected === 0
    ? Math.min(total, 50) // in-progress, unknown chunk count
    : total;

  return finalize(cappedTotal, breakdown(delivery, pipeline, latency, friction), factors, isFinal);
}

function computeDeliveryIntegrity(
  input: HealthScoreInput,
  expected: number,
  factors: string[]
): number {
  const weight = HEALTH_SCORE_WEIGHTS.delivery_integrity;

  if (expected === 0) {
    if (input.chunks_acked_count > 0) return weight * 0.5;
    return 0;
  }

  const ackRatio = Math.min(1, input.chunks_acked_count / expected);
  const deliveredRatio = Math.min(1, input.chunks_delivered_count / expected);

  if (ackRatio < 1) {
    const missing = expected - input.chunks_acked_count;
    factors.push(`missing_acks:${missing}/${expected}`);
  }

  // ACK weighted 70%, delivery-without-ACK 30% (ACK is ground truth)
  const composite = ackRatio * 0.7 + deliveredRatio * 0.3;
  return round(composite * weight);
}

function computePipelineIntegrity(
  input: HealthScoreInput,
  factors: string[]
): number {
  const weight = HEALTH_SCORE_WEIGHTS.pipeline_integrity;
  let score = 0;

  // Generation (12.5 pts)
  const genWeight = weight / 2;
  if (input.processing_completed) {
    score += genWeight;
  } else if (input.chunks_generated_count && input.chunks_generated_count > 0) {
    score += genWeight * 0.5;
    factors.push('generation_incomplete');
  } else {
    factors.push('generation_not_started');
  }

  // Emission (12.5 pts)
  const emitWeight = weight / 2;
  const generated = input.chunks_generated_count ?? input.final_chunk_count ?? 0;
  const emitted = input.chunks_emitted_count ?? 0;

  if (input.emission_completed) {
    score += emitWeight;
  } else if (generated > 0) {
    const emitRatio = Math.min(1, emitted / generated);
    score += emitRatio * emitWeight;
    if (emitRatio < 1) factors.push(`emission_partial:${emitted}/${generated}`);
  } else if (input.processing_completed && !input.emission_completed) {
    factors.push('emission_never_started');
  }

  return round(score);
}

function computeLatencyQuality(e2eMs: number | null, factors: string[]): number {
  const weight = HEALTH_SCORE_WEIGHTS.latency_quality;
  if (e2eMs === null) return weight; // no data yet, don't penalize in-flight

  const { e2e_target_ms, e2e_max_ms } = HEALTH_SLO;

  if (e2eMs <= e2e_target_ms) return weight;

  if (e2eMs >= e2e_max_ms) {
    factors.push(`latency_severe:${e2eMs}ms`);
    return 0;
  }

  const factor = 1 - (e2eMs - e2e_target_ms) / (e2e_max_ms - e2e_target_ms);
  if (e2eMs > e2e_target_ms * 1.5) factors.push(`latency_degraded:${e2eMs}ms`);
  return round(factor * weight);
}

function computeOperationalFriction(
  input: HealthScoreInput,
  factors: string[]
): number {
  let score = HEALTH_SCORE_WEIGHTS.operational_friction;

  if (input.retry_count > 0) {
    const penalty = Math.min(9, input.retry_count * 3);
    score -= penalty;
    factors.push(`retries:${input.retry_count}`);
  }

  if (input.failure_count > 0) {
    const penalty = Math.min(12, input.failure_count * 4);
    score -= penalty;
    factors.push(`failures:${input.failure_count}`);
  }

  return round(Math.max(0, score));
}

function computePartialDimensions(
  input: HealthScoreInput,
  expected: number,
  factors: string[]
) {
  const delivery = computeDeliveryIntegrity(input, expected, factors);
  const pipeline = computePipelineIntegrity(input, factors);
  const latency = computeLatencyQuality(input.e2e_latency_ms, factors);
  const friction = 0;
  return {
    total: delivery + pipeline + latency + friction,
    breakdown: breakdown(delivery, pipeline, latency, friction),
  };
}

function breakdown(
  delivery: number,
  pipeline: number,
  latency: number,
  friction: number
): HealthScoreBreakdown {
  return {
    delivery_integrity: delivery,
    pipeline_integrity: pipeline,
    latency_quality: latency,
    operational_friction: friction,
  };
}

function finalize(
  score: number,
  breakdown: HealthScoreBreakdown,
  factors: string[],
  isFinal: boolean
): HealthScoreResult {
  const clamped = Math.max(0, Math.min(100, round(score)));
  return {
    score: clamped,
    grade: scoreToGrade(clamped),
    breakdown,
    factors,
    is_final: isFinal,
  };
}

export function scoreToGrade(score: number): HealthGrade {
  if (score >= HEALTH_GRADE_THRESHOLDS.A) return 'A';
  if (score >= HEALTH_GRADE_THRESHOLDS.B) return 'B';
  if (score >= HEALTH_GRADE_THRESHOLDS.C) return 'C';
  if (score >= HEALTH_GRADE_THRESHOLDS.D) return 'D';
  return 'F';
}

/** SRE alert priority derived from health score */
export function scoreToAlertPriority(score: number): 'P1' | 'P2' | 'P3' | 'P4' | 'none' {
  if (score === 0) return 'P1';
  if (score < 25) return 'P2';
  if (score < 50) return 'P3';
  if (score < 75) return 'P4';
  return 'none';
}

function round(n: number): number {
  return Math.round(n * 10) / 10;
}
