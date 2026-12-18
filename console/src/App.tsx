import { useCallback, useEffect, useState } from "react";
import { ApiError, api, type Credentials } from "./api";
import { ConnectForm } from "./components/ConnectForm";
import { PipelinesTable } from "./components/PipelinesTable";
import { RecommendationCard } from "./components/RecommendationCard";
import { RunsTable } from "./components/RunsTable";
import { Badge } from "./components/Badge";
import { formatTime } from "./format";
import type { Breaker, Pipeline, Recommendation, Run } from "./types";

const REFRESH_MS = 5000;
const STORAGE_KEY = "shdp-console-credentials";

interface Data {
  pipelines: Pipeline[];
  runs: Run[];
  recommendations: Recommendation[];
  breakers: Breaker[];
}

function savedCredentials(): Credentials | null {
  // sessionStorage, so the key is gone when the tab closes
  const raw = sessionStorage.getItem(STORAGE_KEY);
  return raw ? (JSON.parse(raw) as Credentials) : null;
}

export default function App() {
  const [creds, setCreds] = useState<Credentials | null>(savedCredentials);
  const [data, setData] = useState<Data | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);

  const load = useCallback(async () => {
    if (!creds) return;
    try {
      const [pipelines, runs, recommendations, breakers] = await Promise.all([
        api.pipelines(creds),
        api.runs(creds),
        api.recommendations(creds),
        api.breakers(creds),
      ]);
      setData({ pipelines, runs, recommendations, breakers });
      setLoadError(null);
    } catch (e) {
      if (e instanceof ApiError && (e.status === 401 || e.status === 403)) {
        sessionStorage.removeItem(STORAGE_KEY);
        setCreds(null);
        setData(null);
        setAuthError(e.message);
      } else {
        // keep showing the last data and say it is stale
        setLoadError(e instanceof Error ? e.message : String(e));
      }
    }
  }, [creds]);

  useEffect(() => {
    load();
    const timer = setInterval(load, REFRESH_MS);
    return () => clearInterval(timer);
  }, [load]);

  function connect(next: Credentials) {
    sessionStorage.setItem(STORAGE_KEY, JSON.stringify(next));
    setAuthError(null);
    setCreds(next);
  }

  function disconnect() {
    sessionStorage.removeItem(STORAGE_KEY);
    setCreds(null);
    setData(null);
  }

  function changed(message: string) {
    setNotice(message);
    load();
  }

  if (!creds) return <ConnectForm onConnect={connect} error={authError} />;

  const pipelineName = (id: number) => data?.pipelines.find((p) => p.id === id)?.name ?? `pipeline ${id}`;
  const pending = data?.recommendations.filter((r) => r.status === "pending") ?? [];
  const decided = data?.recommendations.filter((r) => r.status !== "pending").slice(0, 10) ?? [];

  return (
    <div className="page">
      <header className="top">
        <h1>Self-Healing Data Platform</h1>
        <span className="muted">tenant {creds.tenantId}</span>
        <button className="secondary" onClick={disconnect}>Sign out</button>
      </header>

      {notice && (
        <div className="notice" role="status">
          {notice}
          <button className="link" onClick={() => setNotice(null)} aria-label="Close">×</button>
        </div>
      )}
      {loadError && <p className="error" role="alert">Could not refresh: {loadError}. Showing the last data.</p>}
      {!data && !loadError && <p className="muted">Loading…</p>}

      {data && (
        <>
          <section>
            <h2>Needs a decision ({pending.length})</h2>
            <p className="muted small">
              When a run fails, the agent classifies the failure and recommends an action. Nothing happens until a
              person applies it.
            </p>
            {pending.length === 0 && <p className="muted">Nothing to decide.</p>}
            <div className="cards">
              {pending.map((rec) => (
                <RecommendationCard
                  key={rec.id}
                  creds={creds}
                  rec={rec}
                  pipelineName={pipelineName(rec.pipeline_id)}
                  run={data.runs.find((r) => r.id === rec.run_id)}
                  onDecided={changed}
                />
              ))}
            </div>
          </section>

          <section>
            <h2>Pipelines</h2>
            <PipelinesTable
              creds={creds}
              pipelines={data.pipelines}
              breakers={data.breakers}
              runs={data.runs}
              onChange={changed}
            />
          </section>

          <section>
            <h2>Recent runs</h2>
            <RunsTable runs={data.runs} pipelineName={pipelineName} />
          </section>

          {decided.length > 0 && (
            <section>
              <h2>Decided</h2>
              <table>
                <thead>
                  <tr>
                    <th>Pipeline</th>
                    <th>Run</th>
                    <th>Action</th>
                    <th>Decision</th>
                    <th>When</th>
                  </tr>
                </thead>
                <tbody>
                  {decided.map((r) => (
                    <tr key={r.id}>
                      <td>{pipelineName(r.pipeline_id)}</td>
                      <td>{r.run_id}</td>
                      <td>{r.recommended_action}</td>
                      <td><Badge value={r.status} /></td>
                      <td>{formatTime(r.updated_at)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </section>
          )}
        </>
      )}
    </div>
  );
}
