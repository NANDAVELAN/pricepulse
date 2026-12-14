import { getToken, signOut } from "./auth";

async function requestJson(url, options = {}) {
  const token = getToken();
  const res = await fetch(url, {
    headers: {
      "Content-Type": "application/json",
      ...(token && { Authorization: `Bearer ${token}` }),
      ...(options.headers || {}),
    },
    ...options,
  });
  if (res.status === 401 && token) signOut(); // the login has ended
  if (!res.ok) {
    let detail = `Request failed (${res.status})`;
    try {
      const data = await res.json();
      if (data?.detail) detail = typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail);
    } catch {
      // ignore non-JSON body
    }
    throw new Error(detail);
  }
  return res.json();
}

export const api = {
  getHealth: () => requestJson("/api/health"),
  getStores: () => requestJson("/api/stores"),
  getOverview: (storeId) => requestJson(`/api/stores/${encodeURIComponent(storeId)}/overview`),
  getInventory: (storeId, params = {}) => {
    const qs = new URLSearchParams();
    if (params.q) qs.set("q", params.q);
    if (params.category && params.category !== "All") qs.set("category", params.category);
    if (params.status && params.status !== "All") qs.set("status", params.status);
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return requestJson(`/api/stores/${encodeURIComponent(storeId)}/inventory${suffix}`);
  },
  getSales: (storeId, period = "month") =>
    requestJson(`/api/stores/${encodeURIComponent(storeId)}/sales?period=${encodeURIComponent(period)}`),
  createBill: (storeId, payload) =>
    requestJson(`/api/stores/${encodeURIComponent(storeId)}/bills`, {
      method: "POST",
      body: JSON.stringify(payload),
    }),
  getPriceSync: (storeId) => requestJson(`/api/stores/${encodeURIComponent(storeId)}/price-sync`),
  startPriceSync: (storeId) =>
    requestJson(`/api/stores/${encodeURIComponent(storeId)}/price-sync`, { method: "POST" }),
  undoPriceSync: (storeId) =>
    requestJson(`/api/stores/${encodeURIComponent(storeId)}/price-sync/undo`, { method: "POST" }),
  sendChat: (payload) =>
    requestJson("/api/chat", {
      method: "POST",
      body: JSON.stringify(payload),
    }),
};
