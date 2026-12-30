import { Mark } from "@workers-intelligence-commons/components";
import { useEffect, useState } from "react";
import { apiGet, type AuthProviders, type AuthState } from "./api";
import { AddTextView } from "./add";
import { AuthPanel } from "./auth";
import { ErasuresView } from "./erasures";
import { JobsView } from "./jobs";
import { SearchView } from "./search";
import { SnapshotsView } from "./snapshots";

type Tab = "texts" | "snapshots" | "jobs" | "erasures" | "add";

export function App() {
  const [tab, setTab] = useState<Tab>("texts");
  const [depotName, setDepotName] = useState("depot");
  const [auth, setAuth] = useState<AuthState>({ authenticated: false, account_id: null, linked_providers: [] });
  const [providers, setProviders] = useState<AuthProviders>({ oidc: false, email_otp: false });

  async function refreshSession() {
    const [me, prov, about] = await Promise.all([
      apiGet<AuthState>("/api/auth/me"),
      apiGet<AuthProviders>("/api/auth/providers"),
      apiGet<{ about: { name: string } }>("/api/about"),
    ]);
    if (me.ok) setAuth(me.data);
    if (prov.ok) setProviders(prov.data);
    if (about.ok) setDepotName(about.data.about.name);
  }

  useEffect(() => {
    void refreshSession();
  }, []);

  return (
    <div className="v2-shell">
      <header className="v2-header">
        <div className="v2-brand">
          <Mark name="wic" height={24} />
          <strong>{depotName}</strong>
        </div>
        <nav aria-label="Depot navigation" className="v2-nav">
          {(["texts", "snapshots", "jobs", "erasures", "add"] as Tab[]).map((key) => (
            <button
              key={key}
              type="button"
              className={`v2-tab${tab === key ? " active" : ""}`}
              onClick={() => setTab(key)}
            >
              {key === "add" ? "Add a text" : key[0].toUpperCase() + key.slice(1)}
            </button>
          ))}
        </nav>
        <AuthPanel auth={auth} providers={providers} onChanged={() => void refreshSession()} />
      </header>
      <main className="v2-main">
        {tab === "texts" && (
          <SearchView authenticated={auth.authenticated} onJobCreated={() => setTab("jobs")} />
        )}
        {tab === "snapshots" && <SnapshotsView authenticated={auth.authenticated} />}
        {tab === "jobs" && <JobsView />}
        {tab === "erasures" && <ErasuresView authenticated={auth.authenticated} />}
        {tab === "add" && <AddTextView authenticated={auth.authenticated} />}
      </main>
    </div>
  );
}
