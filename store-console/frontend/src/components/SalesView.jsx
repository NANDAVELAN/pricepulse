import React from "react";
import { big, calcDelta, inr } from "../utils/format";
import PeriodBarChart from "./charts/PeriodBarChart";

const PERIODS = [
  { id: "week", label: "Week" },
  { id: "month", label: "Month" },
  { id: "quarter", label: "Quarter" },
  { id: "year", label: "Year" },
];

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

export default function SalesView({ sales, period, onSelectPeriod, loading, error }) {
  if (error) {
    return (
      <section className="view">
        <div className="errbox">{error}</div>
      </section>
    );
  }
  if (!sales || loading) {
    return (
      <section className="view">
        <div className="card">Loading sales analytics…</div>
      </section>
    );
  }

  const { store, period_name, period_label, prev_label, chart_title, kpis, bars, products_sold, category_revenue } =
    sales;
  const revDelta = calcDelta(kpis.revenue, kpis.prev_revenue);
  const maxCat = category_revenue.length ? category_revenue[0].revenue : 1;

  return (
    <section className="view">
      <div className="ph">
        <div>
          <h1>
            {period_name}: {big(kpis.revenue)}, {revDelta.up ? "up" : "down"} {revDelta.pct}% on {prev_label}
          </h1>
          <p>
            {store.name}, {store.city} · {period_label}
          </p>
        </div>
        <div className="seg">
          {PERIODS.map((p) => (
            <button
              key={p.id}
              type="button"
              className={period === p.id ? "on" : ""}
              onClick={() => onSelectPeriod(p.id)}
            >
              {p.label}
            </button>
          ))}
        </div>
      </div>

      <div className="kpis">
        <div className="kpi hero">
          <div className="l">Revenue</div>
          <div className="v">{big(kpis.revenue)}</div>
          <div className="d">
            <Delta current={kpis.revenue} previous={kpis.prev_revenue} suffix={`vs ${prev_label}`} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Bills</div>
          <div className="v">{kpis.bills_count.toLocaleString("en-IN")}</div>
          <div className="d">
            <Delta current={kpis.bills_count} previous={kpis.prev_bills_count} suffix={`vs ${prev_label}`} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Average bill</div>
          <div className="v">{inr(kpis.avg_bill)}</div>
          <div className="d">
            <Delta current={kpis.avg_bill} previous={kpis.prev_avg_bill} />
          </div>
        </div>
        <div className="kpi">
          <div className="l">Units sold</div>
          <div className="v">{kpis.units_sold.toLocaleString("en-IN")}</div>
          <div className="d">{kpis.products_sold_count} products sold</div>
        </div>
        <div className="kpi">
          <div className="l">Best {kpis.best_period_kind}</div>
          <div className="v">{kpis.best_label}</div>
          <div className="d">{inr(kpis.best_value)}</div>
        </div>
      </div>

      <div className="grid">
        <div className="card">
          <div className="chead">
            <h2>{chart_title}</h2>
            <span>{period_label}</span>
          </div>
          <PeriodBarChart bars={bars} />
        </div>
      </div>

      <div className="grid g21">
        <div className="card tbl">
          <div className="chead" style={{ padding: "16px 18px 0" }}>
            <h2>Products sold</h2>
            <span>{period_label}</span>
          </div>
          <div className="scroll">
            <table className="stack">
              <thead>
                <tr>
                  <th>#</th>
                  <th>Product</th>
                  <th>Category</th>
                  <th className="n">Units</th>
                  <th className="n">Revenue</th>
                  <th className="n">Share</th>
                </tr>
              </thead>
              <tbody>
                {products_sold.map((x) => (
                  <tr key={x.product_id}>
                    <td data-l="#">{x.rank}</td>
                    <td data-l="Product">
                      <b>{x.name}</b>
                      <span className="sku">{x.sku}</span>
                    </td>
                    <td data-l="Category">{x.category}</td>
                    <td className="n" data-l="Units">
                      {x.units.toLocaleString("en-IN")}
                    </td>
                    <td className="n" data-l="Revenue">
                      {inr(x.revenue)}
                    </td>
                    <td className="n" data-l="Share">
                      {x.share_pct.toFixed(1)}%
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="chead">
            <h2>Revenue by category</h2>
            <span>{period_label}</span>
          </div>
          <div className="rows">
            {category_revenue.map((c) => (
              <div className="row" key={c.category}>
                <span className="rk" style={{ color: c.color }}>
                  ●
                </span>
                <div>
                  <div className="nm">{c.category}</div>
                  <div className="bar">
                    <i
                      style={{
                        width: `${(c.revenue / maxCat) * 100}%`,
                        background: c.color,
                      }}
                    />
                  </div>
                </div>
                <div className="val">
                  {big(c.revenue)}
                  <small>{c.share_pct.toFixed(1)}%</small>
                </div>
              </div>
            ))}
          </div>
        </div>
      </div>
    </section>
  );
}
