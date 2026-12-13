export const inr = (n) => "₹" + Math.round(n).toLocaleString("en-IN");

export const inr2 = (n) =>
  "₹" + Number(n).toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

export const big = (n) =>
  n >= 1e7
    ? "₹" + (n / 1e7).toFixed(2) + " Cr"
    : n >= 1e5
      ? "₹" + (n / 1e5).toFixed(2) + " L"
      : inr(n);

export const ax = (n) =>
  n >= 1e7
    ? "₹" + (n / 1e7).toFixed(1) + "Cr"
    : n >= 1e5
      ? "₹" + Number((n / 1e5).toFixed(1)) + "L"
      : n >= 1e3
        ? "₹" + Math.round(n / 1e3) + "k"
        : "₹" + Math.round(n);

export function calcDelta(current, previous) {
  if (!previous) return { pct: 0, up: true };
  const c = (current / previous - 1) * 100;
  return { pct: Math.abs(c).toFixed(1), up: c >= 0 };
}

export function scaleAxis(max) {
  const safeMax = Math.max(max || 1, 1);
  const raw = safeMax / 4;
  const p = Math.pow(10, Math.floor(Math.log10(raw)));
  const n = raw / p;
  const s = (n <= 1 ? 1 : n <= 2 ? 2 : n <= 2.5 ? 2.5 : n <= 5 ? 5 : 10) * p;
  return { step: s, top: Math.ceil(safeMax / s) * s };
}
