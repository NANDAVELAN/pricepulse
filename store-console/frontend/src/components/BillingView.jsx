import React, { useMemo, useRef, useState } from "react";
import { api } from "../api/client";
import { buildCheckoutPayload, computeBillPreview } from "../utils/billing";
import { inr, inr2 } from "../utils/format";

const PAY_MODES = ["Cash", "Card", "UPI"];

export default function BillingView({
  store,
  nextInvoiceId,
  inventory,
  cart,
  setCart,
  payMode,
  setPayMode,
  discountPct,
  setDiscountPct,
  eventIdRef,
  onBillCompleted,
  searchInputRef,
}) {
  const [query, setQuery] = useState("");
  const [selectedCat, setSelectedCat] = useState("All");
  const [flash, setFlash] = useState("");
  const [submitting, setSubmitting] = useState(false);

  const items = inventory?.items || [];
  const categories = useMemo(
    () => ["All", ...(inventory?.categories || [])],
    [inventory]
  );

  const productsById = useMemo(
    () => Object.fromEntries(items.map((p) => [p.product_id, p])),
    [items]
  );

  const cartQtyMap = useMemo(
    () => Object.fromEntries(cart.map((l) => [l.product_id, l.qty])),
    [cart]
  );

  const filteredProducts = useMemo(() => {
    const q = query.trim().toLowerCase();
    return items.filter(
      (p) =>
        (selectedCat === "All" || p.category === selectedCat) &&
        (!q || p.name.toLowerCase().includes(q) || p.sku.toLowerCase().includes(q))
    );
  }, [items, selectedCat, query]);

  const calc = useMemo(
    () => computeBillPreview(cart, productsById, discountPct),
    [cart, productsById, discountPct]
  );

  function addItem(productId, delta = 1) {
    const prod = productsById[productId];
    if (!prod) return;
    const cur = cartQtyMap[productId] || 0;
    const want = cur + delta;
    if (want > prod.stock_qty) {
      setFlash(`Only ${prod.stock_qty} ${prod.name} in stock.`);
      return;
    }
    setFlash("");
    if (want <= 0) {
      setCart((prev) => prev.filter((l) => l.product_id !== productId));
    } else if (cur > 0) {
      setCart((prev) =>
        prev.map((l) => (l.product_id === productId ? { ...l, qty: want } : l))
      );
    } else {
      setCart((prev) => [...prev, { product_id: productId, qty: want }]);
    }
  }

  async function handleBill() {
    if (!cart.length || submitting || !store) return;
    setSubmitting(true);
    setFlash("");
    try {
      const payload = buildCheckoutPayload(cart, payMode, discountPct, eventIdRef.current);
      const res = await api.createBill(store.store_id, payload);
      setCart([]);
      setDiscountPct(0);
      onBillCompleted(res);
    } catch (err) {
      setFlash(err.message || "Billing failed.");
    } finally {
      setSubmitting(false);
    }
  }

  const nowMeta = new Date().toLocaleString("en-IN", {
    day: "numeric",
    month: "short",
    hour: "numeric",
    minute: "2-digit",
  });

  return (
    <section className="view">
      <div className="ph">
        <div>
          <h1>Billing &amp; POS</h1>
          <p>Scan or search an item, set the quantity, then bill.</p>
        </div>
      </div>

      <div className="pos">
        <div>
          <div className="filters">
            <input
              ref={searchInputRef}
              type="search"
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  const first = filteredProducts.find((p) => p.stock_qty > 0);
                  if (first) {
                    addItem(first.product_id, 1);
                    setQuery("");
                  }
                }
              }}
              placeholder="Search name or SKU, press Enter to add"
              aria-label="Search products"
              autoComplete="off"
            />
          </div>

          <div className="chips">
            {categories.map((cat) => (
              <button
                key={cat}
                type="button"
                className={selectedCat === cat ? "on" : ""}
                onClick={() => setSelectedCat(cat)}
              >
                {cat}
              </button>
            ))}
          </div>

          <div className="pgrid">
            {filteredProducts.length ? (
              filteredProducts.slice(0, 60).map((p) => {
                const q = cartQtyMap[p.product_id] || 0;
                return (
                  <button
                    key={p.product_id}
                    type="button"
                    className="prod"
                    disabled={p.stock_qty === 0}
                    onClick={() => addItem(p.product_id, 1)}
                  >
                    {q > 0 && <span className="q">×{q}</span>}
                    <span className="ct">
                      {p.category} · {p.sku}
                    </span>
                    <span className="nm">{p.name}</span>
                    <span className="ft">
                      <span className="pr">{inr(p.price)}</span>
                      <span className="sk">
                        {p.stock_qty === 0 ? "Out of stock" : `${p.stock_qty} in stock`}
                      </span>
                    </span>
                  </button>
                );
              })
            ) : (
              <div className="empty" style={{ gridColumn: "1 / -1" }}>
                {inventory ? "No products match that search." : "Products are not loaded yet."}
              </div>
            )}
          </div>
          {filteredProducts.length > 60 && (
            <p className="note">
              Showing first 60 of {filteredProducts.length} matching products. Narrow with search or category chips.
            </p>
          )}
        </div>

        <div className="card bill">
          <div className="bhead">
            <div>
              <b>{nextInvoiceId || "INV-..."}</b>
              <small>
                {store ? `${store.name}, ${store.city} · Cashier ${store.cashier}` : ""} · {nowMeta}
              </small>
            </div>
            <button
              type="button"
              className="btn"
              style={{ minHeight: "36px", padding: "4px 12px", fontSize: "13px" }}
              onClick={() => {
                setCart([]);
                setDiscountPct(0);
                setFlash("");
              }}
            >
              Clear
            </button>
          </div>

          <div className="lines">
            {cart.length ? (
              cart.map((l) => {
                const p = productsById[l.product_id];
                if (!p) return null;
                return (
                  <div className="line" key={l.product_id}>
                    <div className="nm">
                      {p.name}
                      <small>{inr2(p.price)} each</small>
                    </div>
                    <div className="qty">
                      <button
                        type="button"
                        aria-label="Decrease"
                        onClick={() => addItem(l.product_id, -1)}
                      >
                        −
                      </button>
                      <span>{l.qty}</span>
                      <button
                        type="button"
                        aria-label="Increase"
                        onClick={() => addItem(l.product_id, 1)}
                      >
                        +
                      </button>
                    </div>
                    <div className="amt">{inr2(p.price * l.qty)}</div>
                    <button
                      type="button"
                      className="x"
                      aria-label={`Remove ${p.name}`}
                      onClick={() => addItem(l.product_id, -l.qty)}
                    >
                      ×
                    </button>
                  </div>
                );
              })
            ) : (
              <div className="empty">
                No items yet.
                <br />
                Tap a product or scan a barcode to start the bill.
              </div>
            )}
          </div>

          <div className="tot">
            <div>
              <span>
                Subtotal · {calc.items} item{calc.items === 1 ? "" : "s"}
              </span>
              <span>{inr2(calc.sub)}</span>
            </div>
            <div>
              <label htmlFor="disc">Discount (%)</label>
              <span>
                <input
                  id="disc"
                  type="number"
                  min="0"
                  max="50"
                  step="1"
                  value={discountPct}
                  onChange={(e) => {
                    const val = Math.min(50, Math.max(0, Number(e.target.value) || 0));
                    setDiscountPct(val);
                  }}
                />{" "}
                <span style={{ display: "inline-block", width: "84px", textAlign: "right" }}>
                  −{inr2(calc.dis)}
                </span>
              </span>
            </div>
            <div>
              <span>GST</span>
              <span>{inr2(calc.tax)}</span>
            </div>
            <div>
              <span>Round off</span>
              <span>
                {calc.ro >= 0 ? "+" : "−"}
                {inr2(Math.abs(calc.ro))}
              </span>
            </div>
            <div className="grand">
              <span>Total</span>
              <span>{inr(calc.tot)}</span>
            </div>
          </div>

          <div className="payrow">
            <div className="seg">
              {PAY_MODES.map((m) => (
                <button
                  key={m}
                  type="button"
                  className={payMode === m ? "on" : ""}
                  onClick={() => setPayMode(m)}
                >
                  {m}
                </button>
              ))}
            </div>
            <div className="flash" role="status">
              {flash}
            </div>
            <button
              type="button"
              className="btn pri big"
              disabled={!cart.length || submitting}
              onClick={handleBill}
            >
              {submitting
                ? "Billing…"
                : calc.tot
                  ? `Bill ${inr(calc.tot)} · ${payMode}`
                  : "Bill"}
            </button>
          </div>
        </div>
      </div>
    </section>
  );
}
