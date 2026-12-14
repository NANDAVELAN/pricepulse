import React, { useEffect, useState } from "react";
import { getToken, signIn } from "../api/auth";
import { api } from "../api/client";

export default function LoginGate({ children }) {
  const [health, setHealth] = useState(null);
  const [signedIn, setSignedIn] = useState(() => Boolean(getToken()));
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");

  useEffect(() => {
    api.getHealth().then(setHealth).catch((err) => setError(err.message));
  }, []);

  if (health && (signedIn || !health.cognito_client_id)) return children;

  async function handleSubmit(e) {
    e.preventDefault();
    const form = new FormData(e.currentTarget);
    setBusy(true);
    setError("");
    try {
      await signIn({
        region: health.region,
        clientId: health.cognito_client_id,
        username: form.get("username").trim(),
        password: form.get("password"),
      });
      setSignedIn(true);
    } catch (err) {
      setError(err.message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <main className="login">
      {health && (
        <form className="card" onSubmit={handleSubmit}>
          <h1>PricePulse Store Console</h1>
          <label>
            Username
            <input type="text" name="username" autoComplete="username" autoCapitalize="none" required autoFocus />
          </label>
          <label>
            Password
            <input type="password" name="password" autoComplete="current-password" required />
          </label>
          <button type="submit" className="btn pri big" disabled={busy}>
            {busy ? "Signing in…" : "Sign in"}
          </button>
        </form>
      )}
      {error && <p role="alert">{error}</p>}
    </main>
  );
}
