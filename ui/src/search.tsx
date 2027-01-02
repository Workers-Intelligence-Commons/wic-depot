import { useEffect, useState } from "react";
import { apiGet, apiPost, type SearchResponse, type SearchRow } from "./api";

type TextDetail = {
  id: string;
  revision: number;
  status: string;
  kind: string;
  length: number;
  bytes: number;
  tags: string[];
  licenses: string[];
  title: string | null;
  text: string | null;
  content: string | null;
  decisions: {
    id: string;
    account_id: number;
    status: string;
    made_at: string;
    reason: string | null;
  }[];
};

type Props = {
  authenticated: boolean;
  onJobCreated: () => void;
};

export function SearchView({ authenticated, onJobCreated }: Props) {
  const [statuses, setStatuses] = useState<string[]>([]);
  const [kind, setKind] = useState("");
  const [tags, setTags] = useState("");
  const [licenses, setLicenses] = useState("");
  const [titleQuery, setTitleQuery] = useState("");
  const [inText, setInText] = useState(false);
  const [rows, setRows] = useState<SearchRow[]>([]);
  const [nextCursor, setNextCursor] = useState<number[] | null>(null);
  const [selected, setSelected] = useState<Record<string, boolean>>({});
  const [detail, setDetail] = useState<TextDetail | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [partial, setPartial] = useState(false);

  async function runSearch(after: number[] | null = null) {
    setError(null);
    setNotice(null);
    const body = {
      statuses,
      kinds: kind ? [kind] : [],
      tags: tags.split(",").map((s) => s.trim()).filter(Boolean),
      licenses: licenses.split(",").map((s) => s.trim()).filter(Boolean),
      search: titleQuery.trim() || null,
      in_text: inText,
      after,
      limit: 50,
    };
    const res = await apiPost<SearchResponse>("/api/search", body);
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setRows(res.data.rows);
    setNextCursor(res.data.next);
    setPartial(Boolean(res.data.partial));
  }

  useEffect(() => {
    void runSearch(null);
  }, []);

  async function openDetail(id: string) {
    setError(null);
    const res = await apiGet<TextDetail>(`/api/texts/${encodeURIComponent(id)}`);
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setDetail(res.data);
  }

  async function queueMassDecision(status: "admitted" | "refused" | "reserved for testing") {
    const ids = Object.entries(selected).filter(([, checked]) => checked).map(([id]) => id);
    if (ids.length === 0) {
      setError("Select at least one text first.");
      return;
    }
    setError(null);
    const res = await apiPost<{ id: number }>("/api/jobs/mass-update", {
      action: "decide",
      params: { status, reason: `web ${status}` },
      text_ids: ids,
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setNotice(`Queued mass update job #${res.data.id} for ${ids.length} text(s).`);
    setSelected({});
    onJobCreated();
  }

  function toggleStatus(s: string) {
    setStatuses((prev) => (prev.includes(s) ? prev.filter((x) => x !== s) : [...prev, s]));
  }

  return (
    <div className="v2-stack">
      <section className="v2-card" aria-label="Structured search">
        <h2>Search texts</h2>
        <div className="v2-grid">
          <div className="v2-field">
            <span>Status</span>
            <div className="v2-inline">
              {(["under review", "admitted", "refused", "reserved for testing"] as const).map((s) => (
                <label key={s} className="v2-check">
                  <input type="checkbox" checked={statuses.includes(s)} onChange={() => toggleStatus(s)} />
                  <span>{s}</span>
                </label>
              ))}
            </div>
          </div>
          <label className="v2-field">
            <span>Kind</span>
            <select value={kind} onChange={(e) => setKind(e.target.value)}>
              <option value="">Any</option>
              <option value="plain">plain</option>
              <option value="conversation">conversation</option>
            </select>
          </label>
          <label className="v2-field">
            <span>Tags (comma-separated)</span>
            <input value={tags} onChange={(e) => setTags(e.target.value)} placeholder="en, public-domain" />
          </label>
          <label className="v2-field">
            <span>Licenses (comma-separated)</span>
            <input value={licenses} onChange={(e) => setLicenses(e.target.value)} placeholder="CC0-1.0, MIT" />
          </label>
          <label className="v2-field">
            <span>Words (title, or body when checked)</span>
            <input value={titleQuery} onChange={(e) => setTitleQuery(e.target.value)} placeholder="search words" />
          </label>
          <label className="v2-check">
            <input type="checkbox" checked={inText} onChange={(e) => setInText(e.target.checked)} />
            <span>Search inside text (narrowed selections only)</span>
          </label>
        </div>
        <div className="v2-inline">
          <button type="button" className="v2-btn v2-btn-primary" onClick={() => void runSearch(null)}>
            Search
          </button>
          {nextCursor && (
            <button type="button" className="v2-btn" onClick={() => void runSearch(nextCursor)}>
              Next page
            </button>
          )}
          {authenticated && (
            <>
              <button type="button" className="v2-btn" onClick={() => void queueMassDecision("admitted")}>
                Admit selected
              </button>
              <button type="button" className="v2-btn" onClick={() => void queueMassDecision("refused")}>
                Refuse selected
              </button>
              <button type="button" className="v2-btn" onClick={() => void queueMassDecision("reserved for testing")}>
                Reserve selected for testing
              </button>
            </>
          )}
        </div>
        {partial && <p className="v2-muted">Showing a partial match window; narrow your filters to scan all candidates.</p>}
        {notice && <p className="v2-ok">{notice}</p>}
        {error && <p className="v2-err">{error}</p>}
      </section>

      <section className="v2-card">
        <table className="v2-table">
          <thead>
            <tr>
              <th />
              <th>ID</th>
              <th>Title</th>
              <th>Status</th>
              <th>Kind</th>
              <th>Length</th>
              <th>Tags</th>
              <th>Licenses</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr key={row.id}>
                <td>
                  <input
                    type="checkbox"
                    checked={Boolean(selected[row.id])}
                    onChange={(e) => setSelected((prev) => ({ ...prev, [row.id]: e.target.checked }))}
                  />
                </td>
                <td>
                  <button type="button" className="v2-link" onClick={() => void openDetail(row.id)}>
                    {row.id}
                  </button>
                </td>
                <td>{row.title ?? <span className="v2-muted">(untitled)</span>}</td>
                <td><span className="v2-badge">{row.status}</span></td>
                <td>{row.kind}</td>
                <td>{row.length.toLocaleString("en")}</td>
                <td>{row.tags.join(", ")}</td>
                <td>{row.licenses.join(", ")}</td>
              </tr>
            ))}
            {rows.length === 0 && (
              <tr>
                <td colSpan={8} className="v2-muted">No texts match these filters.</td>
              </tr>
            )}
          </tbody>
        </table>
      </section>

      {detail && (
        <section className="v2-card" aria-label="Text detail">
          <div className="v2-row-between">
            <h3>{detail.id}: {detail.title ?? "(untitled)"}</h3>
            <button type="button" className="v2-btn" onClick={() => setDetail(null)}>Close</button>
          </div>
          <p className="v2-muted">
            Status: {detail.status} | Kind: {detail.kind} | Revision: {detail.revision} | Licenses: {detail.licenses.join(", ")}
          </p>
          <pre className="v2-pre">{detail.text ?? detail.content ?? ""}</pre>
          <h4>Decisions</h4>
          <ul className="v2-list">
            {detail.decisions.map((d) => (
              <li key={d.id}>
                <strong>{d.id}</strong>: {d.status} by <span>account #{d.account_id}</span>
                {d.reason ? ` (${d.reason})` : ""}
              </li>
            ))}
          </ul>
        </section>
      )}
    </div>
  );
}
