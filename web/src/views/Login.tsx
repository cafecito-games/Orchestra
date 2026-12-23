import { useState } from "react";
import type { FormEvent } from "react";
import { setAuthRejection, setToken } from "../api";
import type { Health } from "../types";
import { SparkIcon } from "../components/Icons";

export function Login({ health, rejection = "" }: { health: Health | null; rejection?: string }) {
  const [value, setValue] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  const tailscale = health?.authMode === "tailscale";
  const relay = health?.mode === "relay";

  async function submit(event: FormEvent) {
    event.preventDefault();
    const token = value.trim();
    if (!token || busy) return;
    setBusy(true);
    setError(null);
    try {
      const response = await fetch(relay ? "/api/mail/agents" : "/api/status", {
        headers: { Authorization: `Bearer ${token}` },
      });
      if (response.status === 401) throw new Error(`That token was rejected by the ${relay ? "relay" : "master"}.`);
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      setToken(token);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
      setBusy(false);
    }
  }

  return (
    <div className="login-wrap">
      <div className="card login-card">
        <div className="login-head">
          <div className="login-mark">
            <SparkIcon />
          </div>
          <div>
            <div className="login-title">Orchestra Console</div>
            <div className="login-sub">{health?.hostName || "control plane"}</div>
          </div>
        </div>

        {tailscale ? (
          <div className="login-body">
            <div className="login-error">{rejection}</div>
            <div className="login-hint">
              This {relay ? "relay" : "master"} admits devices by their Tailscale identity. Open the console from a
              device allowed by <code>--tailscale-allow-user</code> or <code>--tailscale-allow-tag</code>, using the{" "}
              {relay ? "relay" : "master"}'s own Tailscale address.
            </div>
            <button className="btn primary" type="button" onClick={() => setAuthRejection("")} style={{ justifyContent: "center" }}>
              Retry
            </button>
          </div>
        ) : (
          <form className="login-body" onSubmit={submit}>
            <div className="field">
              <label htmlFor="token">Bearer token</label>
              <input
                id="token"
                type="password"
                autoComplete="off"
                autoFocus
                placeholder="Paste your ORCHESTRA_TOKEN"
                value={value}
                onChange={(event) => setValue(event.target.value)}
              />
            </div>
            {error ? <div className="login-error">{error}</div> : null}
            <button className="btn primary" type="submit" disabled={busy} style={{ justifyContent: "center" }}>
              {busy ? "Connecting…" : "Connect"}
            </button>
            <div className="login-hint">
              Find your token at <code>&lt;data-dir&gt;/token</code>, or pass <code>--token</code> when
              starting <code>orchestra {relay ? "relay" : "master"}</code>. The token is held in this tab only.
            </div>
          </form>
        )}
      </div>
    </div>
  );
}
