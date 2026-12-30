import { useState } from "react";
import { apiPost, type AuthProviders, type AuthState } from "./api";

type Props = {
  auth: AuthState;
  providers: AuthProviders;
  onChanged: () => void;
};

export function AuthPanel({ auth, providers, onChanged }: Props) {
  const [open, setOpen] = useState(false);
  const [linking, setLinking] = useState(false);
  const [email, setEmail] = useState("");
  const [code, setCode] = useState("");
  const [sent, setSent] = useState(false);
  const [message, setMessage] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function startOidc(link: boolean) {
    setError(null);
    const res = await apiPost<{ authorization_url: string }>("/api/auth/oidc/start", { link });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    window.location.href = res.data.authorization_url;
  }

  async function sendOtp() {
    setError(null);
    setMessage(null);
    const res = await apiPost<{ sent: boolean }>("/api/auth/otp/start", { email });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setSent(true);
    setMessage("A one-time 8-digit code has been sent.");
  }

  async function verifyOtp() {
    setError(null);
    setMessage(null);
    const res = await apiPost<{ account_id: number }>("/api/auth/otp/verify", {
      email,
      code,
      link: linking,
    });
    if (!res.ok) {
      setError(res.detail);
      return;
    }
    setOpen(false);
    setLinking(false);
    setSent(false);
    setCode("");
    setEmail("");
    onChanged();
  }

  async function logout() {
    await apiPost("/api/auth/logout", {});
    setOpen(false);
    onChanged();
  }

  return (
    <div className="v2-auth">
      {auth.authenticated ? (
        <div className="v2-auth-status">
          <span className="v2-pill" data-testid="account-badge">
            Account #{auth.account_id}
          </span>
          {auth.linked_providers.length > 0 && (
            <span className="v2-muted">({auth.linked_providers.join(", ")})</span>
          )}
          <button
            type="button"
            className="v2-btn"
            onClick={() => {
              setLinking(true);
              setOpen(true);
              setSent(false);
              setError(null);
              setMessage(null);
            }}
          >
            Link method
          </button>
          <button type="button" className="v2-btn" onClick={logout}>
            Sign out
          </button>
        </div>
      ) : (
        <button
          type="button"
          className="v2-btn v2-btn-primary"
          onClick={() => {
            setLinking(false);
            setOpen(!open);
            setError(null);
            setMessage(null);
          }}
        >
          Sign in
        </button>
      )}

      {open && (
        <section className="v2-card v2-auth-dialog" aria-label="Authentication">
          <div className="v2-row-between">
            <strong>{linking ? "Link another login method" : "Sign in"}</strong>
            <button type="button" className="v2-btn" onClick={() => setOpen(false)}>
              Close
            </button>
          </div>
          <p className="v2-muted">
            Public decisions show only your opaque account ID. Your contact stays strictly private.
          </p>
          {providers.oidc && (
            <button type="button" className="v2-btn v2-btn-primary" onClick={() => startOidc(linking)}>
              {linking ? "Link SSO (OIDC)" : "Sign in with SSO (OIDC)"}
            </button>
          )}
          {providers.email_otp && (
            <div className="v2-stack">
              <label className="v2-field">
                <span>Email address</span>
                <input
                  type="email"
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  placeholder="you@example.org"
                />
              </label>
              {!sent ? (
                <button type="button" className="v2-btn" onClick={sendOtp}>
                  Send verification code
                </button>
              ) : (
                <>
                  <label className="v2-field">
                    <span>8-digit code</span>
                    <input
                      type="text"
                      value={code}
                      onChange={(e) => setCode(e.target.value)}
                      placeholder="12345678"
                      inputMode="numeric"
                    />
                  </label>
                  <button type="button" className="v2-btn v2-btn-primary" onClick={verifyOtp}>
                    Verify code
                  </button>
                </>
              )}
            </div>
          )}
          {!providers.oidc && !providers.email_otp && (
            <p className="v2-muted">No login provider is configured on this depot.</p>
          )}
          {message && <p className="v2-ok">{message}</p>}
          {error && <p className="v2-err">{error}</p>}
        </section>
      )}
    </div>
  );
}
