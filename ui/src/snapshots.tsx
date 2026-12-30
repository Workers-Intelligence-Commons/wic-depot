import { useEffect, useState } from "react";
import { apiGet, apiPost, type SnapshotItem } from "./api";

export function SnapshotsView({ authenticated }: { authenticated: boolean }) {
  const [snapshots, setSnapshots] = useState<SnapshotItem[]>([]);
  const [note, setNote] = useState("");
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function refresh() {
    const res = await apiGet<{ snapshots: SnapshotItem[] }>("/api/snapshots");
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setSnapshots(res.data.snapshots);
  }

  useEffect(() => {
    void refresh();
  }, []);

  async function createSnap() {
    setError(null);
    setMessage(null);
    const res = await apiPost<SnapshotItem>("/api/snapshots", {
      note: note.trim() || null,
      build_sizes: true,
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setNote("");
    setMessage(`Created snapshot ${res.data.id} (${res.data.texts} texts).`);
    await refresh();
  }

  async function freezeSnap(id: string) {
    setError(null);
    const res = await apiPost<{ shard_count?: number; shards: unknown[] }>(
      `/api/snapshots/${encodeURIComponent(id)}/freeze`,
      {},
    );
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setMessage(`Froze snapshot ${id} into ${res.data.shards.length} Parquet shard(s).`);
  }

  return (
    <div className="v2-stack">
      {authenticated && (
        <section className="v2-card">
          <h2>Create snapshot</h2>
          <div className="v2-inline">
            <input value={note} onChange={(e) => setNote(e.target.value)} placeholder="optional note" />
            <button type="button" className="v2-btn v2-btn-primary" onClick={() => void createSnap()}>
              New snapshot
            </button>
          </div>
        </section>
      )}
      {message && <p className="v2-ok">{message}</p>}
      {error && <p className="v2-err">{error}</p>}
      <section className="v2-card">
        <h2>Snapshots</h2>
        <table className="v2-table">
          <thead>
            <tr>
              <th>ID</th>
              <th>Name</th>
              <th>Texts</th>
              <th>Digest</th>
              <th>Note</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {snapshots.map((s) => (
              <tr key={s.id}>
                <td>{s.id}</td>
                <td>{s.name}</td>
                <td>{s.texts.toLocaleString("en")}</td>
                <td><code>{s.digest.slice(0, 12)}...</code></td>
                <td>{s.note ?? ""}</td>
                <td>
                  {authenticated && (
                    <button type="button" className="v2-btn" onClick={() => void freezeSnap(s.id)}>
                      Freeze Parquet
                    </button>
                  )}
                </td>
              </tr>
            ))}
            {snapshots.length === 0 && (
              <tr>
                <td colSpan={6} className="v2-muted">No snapshots yet.</td>
              </tr>
            )}
          </tbody>
        </table>
      </section>
    </div>
  );
}
