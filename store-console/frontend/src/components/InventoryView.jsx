import React, { useMemo, useState } from "react";
import { inr, inr2 } from "../utils/format";

const HEADERS = [
  { key: "name", label: "Product" },
  { key: "category", label: "Category" },
  { key: "supplier_name", label: "Supplier" },
  { key: "stock_qty", label: "In stock" },
  { key: "reorder_level", label: "Reorder at", num: true },
  { key: "cost", label: "Cost", num: true },
  { key: "price", label: "Price", num: true },
  { key: "competitor_price", label: "Competitor", num: true },
  { key: "margin_pct", label: "Margin", num: true },
  { key: "stock_status", label: "Status" },
];

export default function InventoryView({
  inventory,
  loading,
  error,
  statusFilter,
  setStatusFilter,
}) {
  const [query, setQuery] = useState("");
  const [catFilter, setCatFilter] = useState("All");
  const [sortKey, setSortKey] = useState("name");
  const [sortDir, setSortDir] = useState(1);
  const [showAll, setShowAll] = useState(false);

  const items = inventory?.items || [];
  const categories = inventory?.categories || [];

  const rows = useMemo(() => {
    const q = query.trim().toLowerCase();
    const filtered = items.filter((p) => {
      if (catFilter !== "All" && p.category !== catFilter) return false;
      if (statusFilter === "Low" && p.stock_status === "OK") return false;
      if (statusFilter === "Out" && p.stock_status !== "Out") return false;
      if (q && !`${p.name}${p.sku}${p.supplier_name}`.toLowerCase().includes(q)) return false;
      return true;
    });

    return [...filtered].sort((a, b) => {
      const av = a[sortKey];
      const bv = b[sortKey];
      if (typeof av === "string") {
        return av.localeCompare(bv) * sortDir;
      }
      return (av - bv) * sortDir;
    });
  }, [items, query, catFilter, statusFilter, sortKey, sortDir]);

  if (error) {
    return (
      <section className="view">
        <div className="errbox">{error}</div>
      </section>
    );
  }
  if (!inventory || loading) {
    return (
      <section className="view">
        <div className="card">Loading inventory…</div>
      </section>
    );
  }

  const { store, kpis, source_meta } = inventory;

  function handleSort(key) {
    if (sortKey === key) {
      setSortDir((d) => -d);
    } else {
      setSortKey(key);
      setSortDir(1);
    }
  }

  return (
    <section className="view">
      <div className="ph">
        <div>
          <h1>{kpis.low_or_out_count} products need restocking</h1>
          <p>
            {store.name}, {store.city} · {kpis.active_skus} active SKUs from {kpis.suppliers_count} suppliers
          </p>
        </div>
      </div>

      <div className="kpis">
        <div className="kpi">
          <div className="l">Active SKUs</div>
          <div className="v">{kpis.active_skus}</div>
          <div className="d">{kpis.categories_count} categories</div>
        </div>
        <div className="kpi">
          <div className="l">Stock value at cost</div>
          <div className="v">{inr(kpis.stock_value_at_cost)}</div>
          <div className="d">{kpis.total_units_on_hand.toLocaleString("en-IN")} units on hand</div>
        </div>
        <div className="kpi hero">
          <div className="l">Low stock</div>
          <div className="v">{kpis.low_stock_only_count}</div>
          <div className="d">At or below reorder point</div>
        </div>
        <div className="kpi">
          <div className="l">Out of stock</div>
          <div className="v">{kpis.out_of_stock_count}</div>
          <div className="d">
            {kpis.out_of_stock_names.length
              ? `${kpis.out_of_stock_names.slice(0, 3).join(", ")}${
                  kpis.out_of_stock_names.length > 3
                    ? ` +${kpis.out_of_stock_names.length - 3} more`
                    : ""
                }`
              : "None"}
          </div>
        </div>
      </div>

      <div className="grid">
        <div>
          <div className="filters">
            <input
              type="search"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Search product, SKU or supplier"
              aria-label="Search inventory"
              autoComplete="off"
            />
            <select
              value={catFilter}
              onChange={(e) => setCatFilter(e.target.value)}
              aria-label="Category"
            >
              <option value="All">All categories</option>
              {categories.map((c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              ))}
            </select>
            <div className="seg">
              {[
                { id: "All", label: "All" },
                { id: "Low", label: "Low" },
                { id: "Out", label: "Out of stock" },
              ].map((s) => (
                <button
                  key={s.id}
                  type="button"
                  className={statusFilter === s.id ? "on" : ""}
                  onClick={() => setStatusFilter(s.id)}
                >
                  {s.label}
                </button>
              ))}
            </div>
          </div>

          <div className="card tbl">
            <div className="scroll">
              <table className="stack">
                <thead>
                  <tr>
                    {HEADERS.map((h) => (
                      <th
                        key={h.key}
                        className={`s ${h.num ? "n" : ""}`}
                        onClick={() => handleSort(h.key)}
                      >
                        {h.label}
                        {sortKey === h.key ? (sortDir > 0 ? " ▲" : " ▼") : ""}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {rows.length ? (
                    (showAll ? rows : rows.slice(0, 100)).map((p) => {
                      const barCol =
                        p.stock_status === "Out"
                          ? "var(--red)"
                          : p.stock_status === "Low"
                            ? "var(--amber)"
                            : "var(--ok)";
                      const pctWidth = Math.min(100, (p.stock_qty / (p.reorder_level * 3)) * 100);
                      return (
                        <tr key={p.product_id}>
                          <td data-l="Product">
                            <b>{p.name}</b>
                            <span className="sku">{p.sku}</span>
                          </td>
                          <td data-l="Category">{p.category}</td>
                          <td data-l="Supplier">{p.supplier_name}</td>
                          <td data-l="In stock">
                            <div className="stk">
                              <div className="bar">
                                <i style={{ width: `${pctWidth}%`, background: barCol }} />
                              </div>
                              <b>{p.stock_qty}</b>
                            </div>
                          </td>
                          <td className="n" data-l="Reorder at">
                            {p.reorder_level}
                          </td>
                          <td className="n" data-l="Cost">
                            {inr2(p.cost)}
                          </td>
                          <td className="n" data-l="Price">
                            {inr2(p.price)}
                          </td>
                          <td className="n" data-l="Competitor">
                            {inr2(p.competitor_price)}{" "}
                            <span
                              className={p.competitor_gap_pct > 0 ? "dn" : "up"}
                              style={{ fontSize: "12px" }}
                            >
                              {p.competitor_gap_pct > 0 ? "+" : ""}
                              {p.competitor_gap_pct.toFixed(0)}%
                            </span>
                          </td>
                          <td className="n" data-l="Margin">
                            {p.margin_pct.toFixed(1)}%
                          </td>
                          <td data-l="Status">
                            <span
                              className={`tag ${
                                p.stock_status === "Out"
                                  ? "t-out"
                                  : p.stock_status === "Low"
                                    ? "t-low"
                                    : "t-ok"
                              }`}
                            >
                              {p.stock_status === "Out"
                                ? "Out of stock"
                                : p.stock_status === "Low"
                                  ? "Low"
                                  : "In stock"}
                            </span>
                          </td>
                        </tr>
                      );
                    })
                  ) : (
                    <tr>
                      <td colSpan={10} className="empty">
                        No products match these filters.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>

          <p className="note">
            Showing {showAll ? rows.length : Math.min(rows.length, 100)} of {rows.length} matching products (
            {kpis.active_skus} active SKUs). Competitor column shows our price vs the latest competitor observation
            (red = we are dearer). {source_meta?.label || "Sample data"}.{" "}
            {rows.length > 100 && (
              <button
                type="button"
                className="btn"
                style={{ minHeight: "30px", padding: "2px 10px", fontSize: "12px", marginLeft: "6px" }}
                onClick={() => setShowAll((v) => !v)}
              >
                {showAll ? "Show top 100" : `Show all ${rows.length}`}
              </button>
            )}
          </p>
        </div>
      </div>
    </section>
  );
}
