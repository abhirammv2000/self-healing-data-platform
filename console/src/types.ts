// Shapes of the control plane's responses, copied from control_plane/app/schemas.

export type RunStatus = "queued" | "running" | "retrying" | "blocked" | "success" | "failed";
export type RecommendationStatus = "pending" | "applied" | "dismissed";
export type BreakerState = "closed" | "open" | "half-open";

export interface Pipeline {
  id: number;
  tenant_id: number;
  name: string;
  description: string | null;
  created_at: string;
  is_active: boolean;
  callback_url: string | null;
}

export interface Run {
  id: number;
  tenant_id: number;
  pipeline_id: number;
  status: RunStatus;
  created_at: string;
  started_at: string | null;
  updated_at: string | null;
  ended_at: string | null;
  error_type: string | null;
  error_message: string | null;
  retry_count: number;
  idempotency_key: string | null;
}

export interface Recommendation {
  id: number;
  tenant_id: number;
  pipeline_id: number;
  run_id: number;
  failure_classification: string;
  recommended_action: string;
  explanation: string;
  status: RecommendationStatus;
  created_at: string;
  updated_at: string | null;
  applied_effect?: string | null;
}

export interface Breaker {
  id: number;
  tenant_id: number;
  pipeline_id: number;
  state: BreakerState;
  failure_reason: string | null;
  retry_after: string | null;
  created_at: string;
  updated_at: string | null;
  failure_count_threshold: number;
  failure_window_minutes: number;
}
