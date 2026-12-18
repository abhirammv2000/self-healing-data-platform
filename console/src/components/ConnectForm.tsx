import { useState, type FormEvent } from "react";
import type { Credentials } from "../api";

interface Props {
  onConnect: (creds: Credentials) => void;
  error: string | null;
}

export function ConnectForm({ onConnect, error }: Props) {
  const [tenantId, setTenantId] = useState("");
  const [apiKey, setApiKey] = useState("");

  function submit(event: FormEvent) {
    event.preventDefault();
    const id = Number(tenantId);
    if (!Number.isInteger(id) || id < 1 || !apiKey.trim()) return;
    onConnect({ tenantId: id, apiKey: apiKey.trim() });
  }

  return (
    <form className="connect" onSubmit={submit}>
      <h1>Self-Healing Data Platform</h1>
      <p className="muted">Sign in with a tenant id and one of that tenant's API keys.</p>
      <label>
        Tenant id
        <input value={tenantId} onChange={(e) => setTenantId(e.target.value)} inputMode="numeric" required />
      </label>
      <label>
        API key
        <input value={apiKey} onChange={(e) => setApiKey(e.target.value)} type="password" required />
      </label>
      {error && <p className="error" role="alert">{error}</p>}
      <button type="submit">Connect</button>
    </form>
  );
}
