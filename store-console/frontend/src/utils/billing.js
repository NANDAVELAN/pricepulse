const round2 = (v) => Math.round((v + 1e-12) * 100) / 100;

// Splits an amount by share. The last line takes the remainder. Mirrors _apportion in backend/services/billing.py.
function apportion(amount, shares) {
  let used = 0;
  return shares.map((share, i) => {
    if (i === shares.length - 1) return round2(amount - used);
    const part = round2(amount * share);
    used = round2(used + part);
    return part;
  });
}

export function computeBillPreview(cart, productsById, discountPct) {
  const lines = cart
    .filter((l) => productsById[l.product_id])
    .map((l) => {
      const p = productsById[l.product_id];
      return { sub: round2(p.price * l.qty), rate: p.tax_rate_pct };
    });
  const sub = lines.reduce((acc, l) => round2(acc + l.sub), 0);
  const dis = round2((sub * discountPct) / 100);
  const discounts = apportion(dis, lines.map((l) => (sub > 0 ? l.sub / sub : 1 / lines.length)));
  const tax = round2(
    lines.reduce((acc, l, i) => acc + round2((round2(l.sub - discounts[i]) * l.rate) / 100), 0)
  );
  const raw = round2(round2(sub - dis) + tax);
  const tot = Math.round(raw);
  return {
    sub,
    dis,
    tax,
    ro: round2(tot - raw),
    tot,
    items: cart.reduce((acc, l) => acc + l.qty, 0),
  };
}

export function newEventId() {
  return typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
    ? crypto.randomUUID()
    : "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
        const r = (Math.random() * 16) | 0;
        const v = c === "x" ? r : (r & 0x3) | 0x8;
        return v.toString(16);
      });
}

export function buildCheckoutPayload(cart, paymentMode, discountPct, eventId) {
  return {
    event_id: eventId,
    payment_mode: paymentMode,
    discount_pct: Number(discountPct) || 0,
    lines: cart.map((l) => ({
      product_id: l.product_id,
      qty: l.qty,
    })),
  };
}
