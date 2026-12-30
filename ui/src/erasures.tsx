import { useEffect, useState } from "react";
import { apiGet, apiPost, type ErasureItem } from "./api";

export function ErasuresView({ authenticated }: { authenticated: boolean }) {
  const [erasures, setErasures] = useState<ErasureItem[]>([]);
  const [textId, setTextId] = useState("");
  const [reason, setReason] = useState("");
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function refresh() {
    const res = await apiGet<{ erasures: ErasureItem[] }>("/api/erasures");
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setErasures(res.data.erasures);
  }

  useEffect(() => {
    void refresh();
  }, []);

  async function requestRemoval() {
    setError(null);
    setMessage(null);
    const res = await apiPost<ErasureItem>("/api/erasures", {
      reason: reason.trim() || null,
      needles: [{ text: textId.trim(), start: null, end: null, field: null, version: 1 }],
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setTextId("");
    setReason("");
    setMessage(`Requested erasure ${res.data.id}.`);
    await refresh();
  }

  async function decide(id: string, status: "admitted" | "refused") {
    setError(null);
    const res = await apiPost<ErasureItem>(`/api/erasures/${encodeURIComponent(id)}/decide`, {
      status,
      reason: `web ${status}`,
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setMessage(`Erasure ${id}: ${res.data.status} (physical: ${res.data.physical_state}).`);
    await refresh();
  }

  return (
    <div className="v2-stack">
      <section className="v2-card">
        <h2>Request erasure</h2>
        <div className="v2-inline">
          <input value={textId} onChange={(e) => setTextId(e.target.value)} placeholder="text id (e.g. wpt-12)" />
          <input value={reason} onChange={(e) => setReason(e.target.value)} placeholder="reason" />
          <button type="button" className="v2-btn v2-btn-primary" onClick={() => void requestRemoval()}>
            Request
          </button>
        </div>
      </section>
      {message && <p className="v2-ok">{message}</p>}
      {error && <p className="v2-err">{error}</p>}
      <section className="v2-card">
        <h2>Erasures</h2>
        <table className="v2-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>Status</th>
              <th>Physical cleanup</th>
              <th>Reason</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {erasures.map((er) => (
              <tr key={er.id}>
                <td>{er.id}</td>
                <td><span className="v2-badge">{er.status}</span></td>
                <td><span className="v2-badge">{er.physical_state}</span></td>
                <td>{er.reason ?? ""}</td>
                <td>
                  {authenticated && er.status === "under review" && (
                    <div className="v2-inline">
                      <button type="button" className="v2-btn" onClick={() => void decide(er.id, "admitted")}>
                        Admit
                      </button>
                      <button type="button" className="v2-btn" onClick={() => void decide(er.id, "refused")}>
                        Refuse
                      </button>
                    </div>
                  )}
                </td>
              </tr>
            ))}
            {erasures.length === 0 && (
              <tr>
                <td colSpan={5} className="v2-muted">No erasure requests.</td>
              </tr>
            )}
          </tbody>
        </table>
      </section>
    </div>
  );
}
