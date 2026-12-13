const round2 = (v) => Math.round((v + 1e-12) * 100) / 100;

export function computeBillPreview(cart, productsById, discountPct) {
  const sub = round2(
    cart.reduce((acc, l) => acc + (productsById[l.product_id]?.price || 0) * l.qty, 0)
  );
  const dis = round2((sub * discountPct) / 100);
  const taxable = round2(sub - dis);
  const tax = round2(taxable * 0.05);
  const raw = round2(taxable + tax);
  const tot = Math.round(raw);
  const ro = round2(tot - raw);
  const items = cart.reduce((acc, l) => acc + l.qty, 0);
  return {
    sub,
    dis,
    taxable,
    tax,
    ro,
    tot,
    items,
    lineCount: cart.length,
  };
}

export function formatLocalIso(now) {
  const offsetMin = -now.getTimezoneOffset();
  const sign = offsetMin >= 0 ? "+" : "-";
  const abs = Math.abs(offsetMin);
  const hh = String(Math.floor(abs / 60)).padStart(2, "0");
  const mm = String(abs % 60).padStart(2, "0");
  const pad = (n) => String(n).padStart(2, "0");
  return (
    `${now.getFullYear()}-${pad(now.getMonth() + 1)}-${pad(now.getDate())}` +
    `T${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}${sign}${hh}:${mm}`
  );
}

export function buildCheckoutPayload(cart, paymentMode, discountPct) {
  const now = new Date();
  const eventId =
    typeof crypto !== "undefined" && typeof crypto.randomUUID === "function"
      ? crypto.randomUUID()
      : "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, (c) => {
          const r = (Math.random() * 16) | 0;
          const v = c === "x" ? r : (r & 0x3) | 0x8;
          return v.toString(16);
        });

  return {
    event_id: eventId,
    event_ts: now.toISOString(),
    billed_at_local: formatLocalIso(now),
    payment_mode: paymentMode,
    discount_pct: Number(discountPct) || 0,
    lines: cart.map((l) => ({
      product_id: l.product_id,
      qty: l.qty,
    })),
  };
}
