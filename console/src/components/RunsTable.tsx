import { duration, formatTime } from "../format";
import type { Run } from "../types";
import { Badge } from "./Badge";

export function RunsTable({ runs, pipelineName }: { runs: Run[]; pipelineName: (id: number) => string }) {
  if (runs.length === 0) return <p className="muted">No runs yet.</p>;
  return (
    <table>
      <thead>
        <tr>
          <th>Run</th>
          <th>Pipeline</th>
          <th>Status</th>
          <th>Error</th>
          <th>Retries</th>
          <th>Created</th>
          <th>Took</th>
        </tr>
      </thead>
      <tbody>
        {runs.map((r) => (
          <tr key={r.id}>
            <td>{r.id}</td>
            <td>{pipelineName(r.pipeline_id)}</td>
            <td><Badge value={r.status} /></td>
            <td title={r.error_message ?? ""}>{r.error_type ?? ""}</td>
            <td>{r.retry_count}</td>
            <td>{formatTime(r.created_at)}</td>
            <td>{duration(r.started_at, r.ended_at)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
