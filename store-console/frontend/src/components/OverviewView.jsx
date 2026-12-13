import React from "react";
import { calcDelta, inr } from "../utils/format";
import HourChart from "./charts/HourChart";
import CategoryDonut from "./charts/CategoryDonut";
import ChatCard from "./ChatCard";

function Delta({ current, previous, suffix = "" }) {
  const d = calcDelta(current, previous);
  return (
    <>
      <span className={d.up ? "up" : "dn"}>
        {d.up ? "▲" : "▼"} {d.pct}%
      </span>
      {suffix ? ` ${suffix}` : ""}
    </>
  );
}

export default function OverviewView({
  overview,
  loading,
  error,
  cartCount,
  onGoBilling,
  onSeeLowStock,
}) {
  if (error) {
    return (
      <section className="view">
        <div className="errbox">{error}</div>
      </section>
    );
  }
  if (!overview || loading) {
    return (
      <section className="view">
        <div className="card">Loading store overview…</div>
      </section>
    );
  }

  const { store, kpis, hourly_sales, category_sales, top_sold, low_stock_alerts, till_state, recent_bills, source_meta } =
    overview;
  const hour = new Date().getHours();
  const greet = hour < 12 ? "Good morning" : hour < 17 ? "Good afternoon" : "Good evening";
  const isAws = source_meta?.mode === "aws";
  const compLabel = isAws ? "vs 7 days prior" : "vs last Tue";
  const dayLabel = isAws ? source_meta.refreshed_at : "Today";
  const salesDelta = calcDelta(kpis.today_sales, kpis.last_tue_sales);
  const maxTopUnits = top_sold.length ? Math.max(...top_sold.map((t) => t.units_sold), 1) : 1;

  return (
    <section className="view">
      <div className="ph">
        <div>
          <h1>{inr(kpis.today_sales)} in sales {isAws ? `on ${source_meta.refreshed_at}` : "so far today"}</h1>
          <p>
            {greet}. {store.name} is {salesDelta.up ? "up" : "down"} {salesDelta.pct}%{" "}
            {isAws ? "compared with 7 days earlier." : "on last Tuesday at the same time."}
          </p>
        </div>
        <button type="button" className="btn pri" onClick={onGoBilling}>
          <svg
            width="18"
            height="18"
            viewBox="0 0 24 24"
            fill="none"
            stroke="currentColor"
            strokeWidth="2.4"
          >
            <path d="M12 5v14M5 12h14" />
          </svg>
          Create invoice
        </button>
      </div>

      <div className="kpis">
        <div className="kpi hero">
          <div className="l">{isAws ? "Latest day sales" : "Today's sales"}</div>
          <div className="v">{inr(kpis.today_sales)}</div>
          <div className="d">
            <Delta current={kpis.today_sales} previous={kpis.last_tue_sales} suffix={compLabel} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Bills</div>
          <div className="v">{kpis.bills_count.toLocaleString("en-IN")}</div>
          <div className="d">
            <Delta current={kpis.bills_count} previous={kpis.last_tue_bills} suffix={compLabel} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Average bill</div>
          <div className="v">{inr(kpis.avg_bill)}</div>
          <div className="d">
            <Delta current={kpis.avg_bill} previous={kpis.last_tue_avg_bill} suffix={compLabel} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Items sold</div>
          <div className="v">{kpis.items_sold.toLocaleString("en-IN")}</div>
          <div className="d">
            <Delta current={kpis.items_sold} previous={kpis.last_tue_items_sold} suffix={compLabel} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Low stock</div>
          <div className="v">{kpis.low_stock_count}</div>
          <div className="d">{kpis.out_of_stock_count} out of stock</div>
        </div>
      </div>

      <div className="grid g21">
        <div className="card">
          <div className="chead">
            <h2>Sales by hour</h2>
            <span>{isAws ? `${dayLabel} vs 7 days earlier` : "Today until 6 PM vs last Tuesday"}</span>
          </div>
          <HourChart
            points={hourly_sales}
            currentLabel={isAws ? "Latest" : "Today"}
            previousLabel={isAws ? "7 days ago" : "Last Tue"}
          />
        </div>
        <div className="card">
          <div className="chead">
            <h2>Sales by category</h2>
            <span>{dayLabel}</span>
          </div>
          <CategoryDonut categories={category_sales} />
        </div>
      </div>

      <div className="grid g3">
        <div className="card">
          <div className="chead">
            <h2>Most sold</h2>
            <span>{dayLabel} · by units</span>
          </div>
          <div className="rows">
            {top_sold.map((item, idx) => (
              <div className="row" key={item.product_id}>
                <span className="rk">{idx + 1}</span>
                <div>
                  <div className="nm">{item.name}</div>
                  <div className="bar">
                    <i style={{ width: `${(item.units_sold / maxTopUnits) * 100}%` }} />
                  </div>
                </div>
                <div className="val">
                  {item.units_sold} units<small>{inr(item.revenue)}</small>
                </div>
              </div>
            ))}
          </div>
        </div>

        <div className="card">
          <div className="chead">
            <h2>Stock low alerts</h2>
            <button
              type="button"
              className="btn"
              style={{ minHeight: "34px", padding: "4px 12px", fontSize: "13px" }}
              onClick={onSeeLowStock}
            >
              View all
            </button>
          </div>
          <div>
            {low_stock_alerts.length ? (
              low_stock_alerts.slice(0, 5).map((a) => (
                <div className="alert" key={a.product_id}>
                  <div>
                    <b>{a.name}</b>
                    <small>
                      {a.stock_qty} left · reorder at {a.reorder_level} · {a.supplier_name}
                    </small>
                  </div>
                  <span className={`tag ${a.stock_status === "Out" ? "t-out" : "t-low"}`}>
                    {a.stock_status === "Out" ? "Out of stock" : "Low"}
                  </span>
                </div>
              ))
            ) : (
              <div className="empty">All products are above their reorder point.</div>
            )}
          </div>
        </div>

        <div className="card cta">
          <div className="chead" style={{ margin: 0 }}>
            <h2>Billing</h2>
            <span>
              {cartCount
                ? `${cartCount} item${cartCount > 1 ? "s" : ""} on the open bill`
                : `Next: ${till_state.next_invoice_id}`}
            </span>
          </div>
          <button type="button" className="btn pri big" onClick={onGoBilling}>
            Create invoice
          </button>
          <div>
            <div style={{ fontSize: "13px", color: "var(--mute)", fontWeight: 600, marginBottom: "2px" }}>
              Recent bills
            </div>
            <div className="recent">
              {recent_bills.slice(0, 4).map((b) => (
                <div key={b.invoice_id}>
                  <span>
                    {b.invoice_id}
                    <br />
                    <small>
                      {b.billed_at_display} · {b.item_count} items · {b.payment_mode}
                    </small>
                  </span>
                  <b>{inr(b.total_amt)}</b>
                </div>
              ))}
            </div>
          </div>
        </div>
      </div>

      <div className="grid">
        <ChatCard storeId={store.store_id} sourceMeta={source_meta} />
      </div>

      <p className="foot">
        {source_meta?.mode === "mock"
          ? "Local mock mode: FastAPI serves sample store data and scripted chat replies. Switch DATA_MODE=aws for live Redshift Gold tables and OpenRouter AI."
          : "Live mode: Ask PricePulse uses Hugging Face AI (with OpenRouter fallback) and read-only SQL queries against Redshift pricepulse_dw.gold."}
      </p>
    </section>
  );
}
