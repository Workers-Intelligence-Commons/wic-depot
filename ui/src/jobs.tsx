import { useEffect, useState } from "react";
import { apiGet, type JobItem } from "./api";

export function JobsView() {
  const [jobs, setJobs] = useState<JobItem[]>([]);
  const [error, setError] = useState<string | null>(null);

  async function refresh() {
    const res = await apiGet<{ jobs: JobItem[] }>("/api/jobs?limit=100");
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setJobs(res.data.jobs);
  }

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(), 2000);
    return () => window.clearInterval(timer);
  }, []);

  return (
    <section className="v2-card" aria-label="Jobs">
      <div className="v2-row-between">
        <h2>Background jobs</h2>
        <button type="button" className="v2-btn" onClick={() => void refresh()}>Refresh</button>
      </div>
      {error && <p className="v2-err">{error}</p>}
      <table className="v2-table">
        <thead>
          <tr>
            <th>ID</th>
            <th>Kind</th>
            <th>State</th>
            <th>Progress</th>
            <th>Account</th>
            <th>Restarts</th>
            <th>Note</th>
          </tr>
        </thead>
        <tbody>
          {jobs.map((job) => (
            <tr key={job.id} data-job-state={job.state}>
              <td>#{job.id}</td>
              <td>{job.kind}</td>
              <td>
                <span className={`v2-badge v2-state-${job.state}`}>
                  {job.state === "partial" ? "partial (cancelled mid-run)" : job.state}
                </span>
              </td>
              <td>
                {job.processed_count.toLocaleString("en")} / {job.total_count.toLocaleString("en")}
              </td>
              <td>{job.account_id !== null ? `account #${job.account_id}` : "system"}</td>
              <td>{job.restarts}</td>
              <td>
                {job.state === "partial"
                  ? "Committed slices kept; no inverse writes performed."
                  : job.error ?? ""}
              </td>
            </tr>
          ))}
          {jobs.length === 0 && (
            <tr>
              <td colSpan={7} className="v2-muted">No jobs recorded yet.</td>
            </tr>
          )}
        </tbody>
      </table>
    </section>
  );
}
