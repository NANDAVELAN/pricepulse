import React, { useState } from "react";
import { api } from "../api/client";
import { inr2 } from "../utils/format";

export default function PricingView({ store, inventory, sync, error, isMock, cartCount, onSyncChange }) {
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState("");

  const running = sync?.status === "RUNNING";
  const done = sync?.status === "DONE";
  const resultById = Object.fromEntries((done ? sync.items : []).map((i) => [i.product_id, i]));
  const products = inventory?.items || [];

  async function run(action) {
    setBusy(true);
    setActionError("");
    try {
      onSyncChange(await action(store.store_id));
    } catch (err) {
      setActionError(err.message);
    } finally {
      setBusy(false);
    }
  }

  let message = "Prices change only when you press Sync prices.";
  if (isMock) message = "Price sync needs AWS mode.";
  else if (running) message = `Syncing… ${sync.checked} of ${sync.total || "?"} products checked. This takes about 4 minutes.`;
  else if (done) {
    const when = new Date(sync.started_at).toLocaleString("en-IN", { day: "numeric", month: "short", hour: "numeric", minute: "2-digit" });
    message = `Last sync ${when}: ${sync.changed} of ${sync.total} prices changed${sync.undone ? ", then undone" : ""}.`;
    if (cartCount > 0 && sync.changed > 0) message += " The open bill uses the current prices, so check its total.";
  }

  return (
    <section className="view">
      <div className="ph">
        <div>
          <h1>Pricing</h1>
          <p role="status">{message}</p>
        </div>
        <div className="filters">
          {done && sync.changed > 0 && !sync.undone && (
            <button type="button" className="btn" disabled={busy} onClick={() => run(api.undoPriceSync)}>
              Undo this sync
            </button>
          )}
          <button
            type="button"
            className="btn pri"
            disabled={busy || running || isMock || !store}
            onClick={() => run(api.startPriceSync)}
          >
            {running ? "Syncing…" : "Sync prices"}
          </button>
        </div>
      </div>

      {(actionError || error || sync?.error) && (
        <div className="errbox" role="alert">{actionError || error || `Sync failed: ${sync.error}`}</div>
      )}

      <div className="card tbl">
        <div className="scroll">
          <table className="stack">
            <thead>
              <tr>
                <th>Product</th>
                <th className="n">Before sync</th>
                <th className="n">Competitor</th>
                <th className="n">Price now</th>
                <th className="n">Margin</th>
                <th>Why</th>
              </tr>
            </thead>
            <tbody>
              {products.map((p) => {
                const r = resultById[p.product_id];
                const diff = r && !sync.undone ? r.new_price - r.old_price : 0;
                return (
                  <tr key={p.product_id}>
                    <td data-l="Product">
                      <b>{p.name}</b>
                      <span className="sku">{p.sku}</span>
                    </td>
                    <td className="n" data-l="Before sync">{r ? inr2(r.old_price) : "–"}</td>
                    <td className="n" data-l="Competitor">
                      {r ? (r.competitor_price === null ? "Not found" : inr2(r.competitor_price)) : inr2(p.competitor_price)}
                    </td>
                    <td className="n" data-l="Price now">
                      <b>{inr2(p.price)}</b>
                      {diff !== 0 && ` ${diff > 0 ? "▲" : "▼"}`}
                    </td>
                    <td className="n" data-l="Margin">{p.margin_pct.toFixed(1)}%</td>
                    <td data-l="Why">{r ? (sync.undone ? "Sync undone" : r.reason) : "–"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </div>
      <p className="note">
        Competitor prices come from spencers.in. A model trained on past sales picks the price with the most profit, up to 5% above
        the competitor. A price never moves more than 5% in a day and never goes below cost plus 5%.
      </p>
    </section>
  );
}
