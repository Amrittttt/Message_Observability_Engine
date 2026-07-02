/**
 * Workload signals emitted by backend at PROCESSING_STARTED.
 * Used to scale LLM/RAG timeouts proportionally — not fixed thresholds.
 */
export interface WorkloadProfile {
  prompt_tokens?: number;
  context_chars?: number;
  rag_doc_count?: number;
  rag_retrieval_ms?: number;
  estimated_output_tokens?: number;
  model_id?: string;
}

/** How the deadline was derived — aids debugging false positives */
export type TimeoutStrategy =
  | 'static'           // Infrastructure hops (gateway, redis) — latency invariant
  | 'workload_scaled'  // base + f(prompt_tokens, rag_docs)
  | 'historical_p95'   // Derived from pipeline_latency percentiles
  | 'heartbeat_extended'
  | 'token_rate';      // EMA of observed inter-chunk intervals

export interface TimeoutBudget {
  deadline_at: Date;
  budget_ms: number;
  strategy: TimeoutStrategy;
  stage: string;
  components?: Record<string, number>;
}

/** Static floors/ceilings for infrastructure transitions — NOT LLM stages */
export const INFRA_TIMEOUT_MS: Record<string, number> = {
  gateway_publish: 2_000,
  backend_consume: 5_000,
  chunk_emission: 3_000,
  gateway_delivery: 2_000,
  client_delivery: 3_000,
  ack_missing: 10_000,
  post_complete_delivery: 15_000,
};

/**
 * Adaptive timeout configuration.
 * LLM-related timeouts are computed per-message; these are bounds only.
 */
export const ADAPTIVE_TIMEOUT_CONFIG = {
  /** Floor for first-token latency even on tiny prompts */
  first_token_floor_ms: 15_000,
  /** Ceiling for first-token — prevents infinite wait on huge RAG */
  first_token_ceiling_ms: 180_000,
  /** Per input token budget (ms) — scales with prompt size */
  ms_per_prompt_token: 8,
  /** Per RAG document retrieval budget */
  ms_per_rag_doc: 2_000,
  /** Base RAG retrieval overhead before first token */
  rag_base_ms: 5_000,
  /** Floor between chunks during active streaming */
  inter_chunk_floor_ms: 5_000,
  /** Ceiling between chunks */
  inter_chunk_ceiling_ms: 120_000,
  /** Multiplier applied to observed inter-chunk EMA */
  inter_chunk_ema_multiplier: 5,
  /** Extension granted per GENERATION_HEARTBEAT */
  heartbeat_extension_ms: 30_000,
  /** Max total heartbeat extensions (prevents infinite stall) */
  max_heartbeat_extensions: 6,
  /** Historical p95 multiplier over recent pipeline data */
  historical_p95_multiplier: 2.0,
  /** Fallback when no historical data */
  historical_fallback_ms: 45_000,
  /** Absolute stream ceiling regardless of workload */
  max_stream_duration_ms: 600_000,
  /** Estimated output tokens → stream duration: ms per token */
  ms_per_output_token: 50,
} as const;

/**
 * Computes per-message adaptive deadlines for LLM pipeline stages.
 *
 * Three strategies layered:
 * 1. Workload-proportional — scales with prompt/RAG complexity
 * 2. Historical percentile — uses recent p95 from pipeline_latency
 * 3. Token-rate EMA — adapts inter-chunk budget as stream progresses
 */
export class TimeoutCalculator {
  constructor(
    private readonly historicalP95Ms: Partial<Record<string, number>> = {}
  ) {}

  /** First token: PROCESSING_STARTED → STREAMING */
  computeFirstTokenDeadline(
    workload: WorkloadProfile,
    startedAt: Date = new Date()
  ): TimeoutBudget {
    const cfg = ADAPTIVE_TIMEOUT_CONFIG;

    const workloadComponent =
      cfg.rag_base_ms +
      (workload.prompt_tokens ?? 0) * cfg.ms_per_prompt_token +
      (workload.rag_doc_count ?? 0) * cfg.ms_per_rag_doc +
      (workload.rag_retrieval_ms ?? 0);

    const historicalKey = 'PROCESSING_STARTED→STREAMING';
    const historicalComponent = this.historicalP95Ms[historicalKey]
      ? this.historicalP95Ms[historicalKey]! * cfg.historical_p95_multiplier
      : cfg.historical_fallback_ms;

    const budgetMs = clamp(
      Math.max(workloadComponent, historicalComponent),
      cfg.first_token_floor_ms,
      cfg.first_token_ceiling_ms
    );

    return {
      deadline_at: new Date(startedAt.getTime() + budgetMs),
      budget_ms: budgetMs,
      strategy: workloadComponent >= historicalComponent ? 'workload_scaled' : 'historical_p95',
      stage: 'first_token',
      components: {
        workload_ms: workloadComponent,
        historical_ms: historicalComponent,
        prompt_tokens: workload.prompt_tokens ?? 0,
        rag_doc_count: workload.rag_doc_count ?? 0,
      },
    };
  }

  /** Inter-chunk idle during open stream */
  computeInterChunkDeadline(
    workload: WorkloadProfile,
    lastChunkAt: Date,
    observedAvgInterChunkMs?: number
  ): TimeoutBudget {
    const cfg = ADAPTIVE_TIMEOUT_CONFIG;

    let budgetMs: number;
    let strategy: TimeoutStrategy;

    if (observedAvgInterChunkMs && observedAvgInterChunkMs > 0) {
      // Token-rate adaptive: if chunks flowing at 200ms intervals, allow 5× gap
      budgetMs = observedAvgInterChunkMs * cfg.inter_chunk_ema_multiplier;
      strategy = 'token_rate';
    } else {
      const perToken = (workload.estimated_output_tokens ?? 100) * cfg.ms_per_output_token / 10;
      budgetMs = Math.max(cfg.inter_chunk_floor_ms, perToken);
      strategy = 'workload_scaled';
    }

    budgetMs = clamp(budgetMs, cfg.inter_chunk_floor_ms, cfg.inter_chunk_ceiling_ms);

    return {
      deadline_at: new Date(lastChunkAt.getTime() + budgetMs),
      budget_ms: budgetMs,
      strategy,
      stage: 'inter_chunk',
      components: {
        observed_avg_inter_chunk_ms: observedAvgInterChunkMs ?? 0,
      },
    };
  }

  /** Max stream duration from workload estimate */
  computeStreamMaxDeadline(
    workload: WorkloadProfile,
    startedAt: Date = new Date()
  ): TimeoutBudget {
    const cfg = ADAPTIVE_TIMEOUT_CONFIG;
    const firstToken = this.computeFirstTokenDeadline(workload, startedAt);

    const generationMs =
      (workload.estimated_output_tokens ?? 200) * cfg.ms_per_output_token;

    const budgetMs = clamp(
      firstToken.budget_ms + generationMs,
      cfg.first_token_floor_ms,
      cfg.max_stream_duration_ms
    );

    return {
      deadline_at: new Date(startedAt.getTime() + budgetMs),
      budget_ms: budgetMs,
      strategy: 'workload_scaled',
      stage: 'stream_max',
      components: {
        first_token_ms: firstToken.budget_ms,
        generation_ms: generationMs,
      },
    };
  }

  /** Extend deadline on backend heartbeat during long RAG/LLM silence */
  extendFromHeartbeat(
    currentDeadline: Date,
    extensionCount: number
  ): TimeoutBudget | null {
    const cfg = ADAPTIVE_TIMEOUT_CONFIG;
    if (extensionCount >= cfg.max_heartbeat_extensions) return null;

    const budgetMs = cfg.heartbeat_extension_ms;
    const base = new Date(Math.max(currentDeadline.getTime(), Date.now()));

    return {
      deadline_at: new Date(base.getTime() + budgetMs),
      budget_ms: budgetMs,
      strategy: 'heartbeat_extended',
      stage: 'heartbeat',
      components: { extension_count: extensionCount + 1 },
    };
  }

  /** Update EMA of inter-chunk intervals as chunks arrive */
  static updateInterChunkEma(
    currentEma: number | null,
    newIntervalMs: number
  ): number {
    if (currentEma === null || currentEma === 0) return newIntervalMs;
    const alpha = 0.3;
    return alpha * newIntervalMs + (1 - alpha) * currentEma;
  }
}

function clamp(value: number, min: number, max: number): number {
  return Math.max(min, Math.min(max, value));
}
