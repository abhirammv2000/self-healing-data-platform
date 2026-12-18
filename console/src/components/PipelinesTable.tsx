import { useState } from "react";
import { api, type Credentials } from "../api";
import { formatTime } from "../format";
import type { Breaker, Pipeline, Run } from "../types";
import { Badge } from "./Badge";

interface Props {
  creds: Credentials;
  pipelines: Pipeline[];
  breakers: Breaker[];
  runs: Run[];
  onChange: (message: string) => void;
}

export function PipelinesTable({ creds, pipelines, breakers, runs, onChange }: Props) {
  const [starting, setStarting] = useState<number | null>(null);

  async function start(pipeline: Pipeline) {
    setStarting(pipeline.id);
    try {
      const run = await api.startRun(creds, pipeline.id);
      onChange(`Started run ${run.id} of ${pipeline.name}.`);
    } catch (e) {
      onChange(`Could not start ${pipeline.name}: ${e instanceof Error ? e.message : String(e)}`);
    } finally {
      setStarting(null);
    }
  }

  if (pipelines.length === 0) return <p className="muted">No pipelines yet.</p>;

  return (
    <table>
      <thead>
        <tr>
          <th>Pipeline</th>
          <th>Circuit breaker</th>
          <th>Last run</th>
          <th />
        </tr>
      </thead>
      <tbody>
        {pipelines.map((p) => {
          const breaker = breakers.find((b) => b.pipeline_id === p.id);
          const last = runs.find((r) => r.pipeline_id === p.id); // runs come newest first
          return (
            <tr key={p.id}>
              <td>
                {p.name}
                {!p.is_active && <span className="muted"> (inactive)</span>}
              </td>
              <td>
                {breaker ? <Badge value={breaker.state} /> : <span className="muted">none yet</span>}
                {breaker?.state === "open" && breaker.retry_after && (
                  <span className="muted small"> tries again after {formatTime(breaker.retry_after)}</span>
                )}
              </td>
              <td>{last ? <Badge value={last.status} /> : <span className="muted">never run</span>}</td>
              <td>
                <button disabled={!p.is_active || starting === p.id} onClick={() => start(p)}>
                  Start run
                </button>
              </td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}
