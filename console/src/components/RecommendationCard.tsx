import { useState } from "react";
import { ApiError, api, type Credentials } from "../api";
import { applyMeaning, formatTime } from "../format";
import type { Recommendation, Run } from "../types";
import { Badge } from "./Badge";

interface Props {
  creds: Credentials;
  rec: Recommendation;
  pipelineName: string;
  run: Run | undefined;
  onDecided: (message: string) => void;
}

export function RecommendationCard({ creds, rec, pipelineName, run, onDecided }: Props) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function decide(status: "applied" | "dismissed") {
    setBusy(true);
    setError(null);
    try {
      const updated = await api.decide(creds, rec.id, status);
      const effect = updated.applied_effect ? `: ${updated.applied_effect}` : "";
      onDecided(`Recommendation ${rec.id} ${status}${effect}.`);
    } catch (e) {
      // 400 means someone else decided first. The server refuses a second decision, so say so and refresh.
      if (e instanceof ApiError && e.status === 400) {
        onDecided(`Recommendation ${rec.id} was not changed: ${e.message}.`);
      } else {
        setError(e instanceof Error ? e.message : String(e));
        setBusy(false);
      }
    }
  }

  return (
    <article className="card">
      <header>
        <strong>{pipelineName}</strong>
        <span className="muted">
          run {rec.run_id} · {formatTime(rec.created_at)}
        </span>
      </header>
      <dl>
        <dt>Failure</dt>
        <dd>
          <Badge value={rec.failure_classification} />
          {run?.error_message && <code className="error-text">{run.error_message}</code>}
        </dd>
        <dt>Agent recommends</dt>
        <dd>
          <Badge value={rec.recommended_action} />
        </dd>
        <dt>Why</dt>
        <dd>{rec.explanation}</dd>
      </dl>
      <p className="muted small">{applyMeaning(rec.recommended_action)}</p>
      {error && <p className="error" role="alert">{error}</p>}
      <div className="actions">
        <button disabled={busy} onClick={() => decide("applied")}>Apply</button>
        <button disabled={busy} className="secondary" onClick={() => decide("dismissed")}>Dismiss</button>
      </div>
    </article>
  );
}
