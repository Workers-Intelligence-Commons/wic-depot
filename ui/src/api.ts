export type ApiResult<T> =
  | { ok: true; data: T }
  | { ok: false; status: number; code: string; detail: string };

async function request<T>(method: string, path: string, body?: unknown): Promise<ApiResult<T>> {
  try {
    const resp = await fetch(path, {
      method,
      credentials: "same-origin",
      headers: body === undefined ? { Accept: "application/json" } : { "Content-Type": "application/json", Accept: "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await resp.text();
    const parsed = text ? JSON.parse(text) : null;
    if (resp.ok) {
      return { ok: true, data: parsed as T };
    }
    return {
      ok: false,
      status: resp.status,
      code: parsed?.code ?? "error",
      detail: parsed?.detail ?? `Server answered ${resp.status}`,
    };
  } catch (err) {
    return {
      ok: false,
      status: 0,
      code: "network",
      detail: err instanceof Error ? err.message : String(err),
    };
  }
}

export const apiGet = <T,>(path: string) => request<T>("GET", path);
export const apiPost = <T,>(path: string, body: unknown) => request<T>("POST", path, body);

export type AuthState = {
  authenticated: boolean;
  account_id: number | null;
  created_at?: string;
  linked_providers: string[];
};

export type AuthProviders = {
  oidc: boolean;
  email_otp: boolean;
};

export type JobState = "queued" | "running" | "done" | "partial" | "failed" | "cancelled";

export type JobItem = {
  id: number;
  kind: string;
  state: JobState;
  priority: number;
  spec: Record<string, unknown>;
  account_id: number | null;
  decision_id: number | null;
  processed_count: number;
  total_count: number;
  cancel_requested: boolean;
  restarts: number;
  error: string | null;
  created_at: string;
  updated_at: string;
  finished_at: string | null;
};

export type SearchRow = {
  id: string;
  revision: number;
  status: string;
  kind: string;
  length: number;
  bytes: number;
  tags: string[];
  licenses: string[];
  title: string | null;
};

export type SearchResponse = {
  rows: SearchRow[];
  next: number[] | null;
  previous: number[] | null;
  partial?: boolean;
};

export type SnapshotItem = {
  id: string;
  owner: string;
  name: string;
  at_change_id: number;
  made_at: string;
  note: string | null;
  texts: number;
  characters: number;
  bytes: number;
  digest: string;
};

export type ErasureItem = {
  pk: number;
  id: string;
  status: string;
  physical_state: string;
  reason: string | null;
  asked_at: string;
  decided_at: string | null;
  physical_completed_at: string | null;
};
