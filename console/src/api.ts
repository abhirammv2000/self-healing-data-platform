import type { Breaker, Pipeline, Recommendation, Run } from "./types";

export interface Credentials {
  tenantId: number;
  apiKey: string;
}

export class ApiError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

const BASE = import.meta.env.VITE_API_URL ?? "/api";

async function request<T>(creds: Credentials, path: string, init: RequestInit = {}): Promise<T> {
  const response = await fetch(`${BASE}/tenants/${creds.tenantId}${path}`, {
    ...init,
    headers: { "X-API-Key": creds.apiKey, "Content-Type": "application/json", ...init.headers },
  });
  if (!response.ok) {
    // FastAPI puts the reason in "detail": a string for our own errors, a list for validation errors
    let detail = response.statusText;
    try {
      const body = await response.json();
      if (typeof body.detail === "string") detail = body.detail;
      else if (body.detail) detail = JSON.stringify(body.detail);
    } catch {
      // not JSON, keep the status text
    }
    throw new ApiError(response.status, detail);
  }
  return (await response.json()) as T;
}

// The list routes end in a slash. Without it FastAPI answers with a redirect.
export const api = {
  pipelines: (c: Credentials) => request<Pipeline[]>(c, "/pipelines/"),
  runs: (c: Credentials, limit = 50) => request<Run[]>(c, `/runs/?limit=${limit}`),
  recommendations: (c: Credentials, limit = 100) =>
    request<Recommendation[]>(c, `/recommendations/?limit=${limit}`),
  breakers: (c: Credentials) => request<Breaker[]>(c, "/circuit_breakers/"),
  decide: (c: Credentials, recId: number, status: "applied" | "dismissed") =>
    request<Recommendation>(c, `/recommendations/${recId}`, {
      method: "PUT",
      body: JSON.stringify({ status }),
    }),
  startRun: (c: Credentials, pipelineId: number) =>
    request<Run>(c, `/pipelines/${pipelineId}/runs/`, { method: "POST" }),
};
