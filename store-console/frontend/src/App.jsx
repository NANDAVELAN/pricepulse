import React, { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api/client";
import Sidebar from "./components/Sidebar";
import TopBar from "./components/TopBar";
import OverviewView from "./components/OverviewView";
import BillingView from "./components/BillingView";
import InventoryView from "./components/InventoryView";
import SalesView from "./components/SalesView";
import PricingView from "./components/PricingView";
import ReceiptModal from "./components/ReceiptModal";
import { newEventId } from "./utils/billing";

const VALID_VIEWS = new Set(["overview", "billing", "inventory", "sales", "pricing"]);

function getHashView() {
  const h = window.location.hash.replace(/^#/, "");
  return VALID_VIEWS.has(h) ? h : "overview";
}

export default function App() {
  const [stores, setStores] = useState([]);
  const [activeStoreId, setActiveStoreId] = useState(null);
  const [activeView, setActiveView] = useState(getHashView);
  const [period, setPeriod] = useState("month");
  const [invStatusFilter, setInvStatusFilter] = useState("All");

  const [overview, setOverview] = useState(null);
  const [inventory, setInventory] = useState(null);
  const [sales, setSales] = useState(null);
  const [priceSync, setPriceSync] = useState(null);
  const [loadingMap, setLoadingMap] = useState({});
  const [errorMap, setErrorMap] = useState({});
  const [reloadKey, setReloadKey] = useState(0);
  const latestRequest = useRef({});

  // POS bill state
  const [cart, setCart] = useState([]);
  const [payMode, setPayMode] = useState("UPI");
  const [discountPct, setDiscountPct] = useState(0);
  const [receiptEvent, setReceiptEvent] = useState(null);

  const billingSearchRef = useRef(null);

  // One id per cart: retrying the same bill reuses it, so the bill is stored once
  const eventIdRef = useRef(null);
  useEffect(() => {
    eventIdRef.current = newEventId();
  }, [cart]);

  const navigate = useCallback((view) => {
    const target = VALID_VIEWS.has(view) ? view : "overview";
    window.location.hash = target;
    setActiveView(target);
  }, []);

  useEffect(() => {
    const onHash = () => setActiveView(getHashView());
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  useEffect(() => {
    let cancelled = false;
    api
      .getStores()
      .then((res) => {
        if (!cancelled && res.stores?.length) {
          setStores(res.stores);
          setActiveStoreId((prev) =>
            prev && res.stores.some((s) => s.store_id === prev)
              ? prev
              : res.stores[0].store_id
          );
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setErrorMap((e) => ({ ...e, overview: err.message }));
        }
      });
    return () => {
      cancelled = true;
    };
  }, []);

  // Only the newest request of each kind may update the screen, so a slow reply for another store is ignored
  const load = useCallback(async (kind, request, setData) => {
    const id = (latestRequest.current[kind] || 0) + 1;
    latestRequest.current[kind] = id;
    const isLatest = () => latestRequest.current[kind] === id;
    setLoadingMap((m) => ({ ...m, [kind]: true }));
    setErrorMap((e) => ({ ...e, [kind]: null }));
    try {
      const data = await request();
      if (isLatest()) setData(data);
    } catch (err) {
      if (isLatest()) setErrorMap((e) => ({ ...e, [kind]: err.message }));
    } finally {
      if (isLatest()) setLoadingMap((m) => ({ ...m, [kind]: false }));
    }
  }, []);

  // Load overview & inventory whenever the store changes or a bill completes
  useEffect(() => {
    if (!activeStoreId) return;
    load("overview", () => api.getOverview(activeStoreId), setOverview);
    load("inventory", () => api.getInventory(activeStoreId), setInventory);
  }, [activeStoreId, reloadKey, load]);

  // Load sales whenever store or period changes or a bill completes
  useEffect(() => {
    if (!activeStoreId) return;
    load("sales", () => api.getSales(activeStoreId, period), setSales);
  }, [activeStoreId, period, reloadKey, load]);

  const loadPriceSync = useCallback(
    () => load("priceSync", () => api.getPriceSync(activeStoreId), setPriceSync),
    [activeStoreId, load]
  );

  useEffect(() => {
    if (activeStoreId) loadPriceSync();
  }, [activeStoreId, loadPriceSync]);

  // While a sync runs, check it every 5 seconds. When it ends, reload the prices.
  const syncRunning = priceSync?.status === "RUNNING";
  useEffect(() => {
    if (!syncRunning) return;
    const id = setInterval(loadPriceSync, 5000);
    return () => {
      clearInterval(id);
      setReloadKey((k) => k + 1);
    };
  }, [syncRunning, loadPriceSync]);

  function handlePriceSyncChange(status) {
    if (status.store_id !== activeStoreId) return;
    setPriceSync(status);
    if (status.undone) setReloadKey((k) => k + 1);
  }

  function handleSelectStore(sid) {
    if (sid === activeStoreId) return;
    setActiveStoreId(sid);
    setOverview(null);
    setInventory(null);
    setSales(null);
    setPriceSync(null);
    setCart([]);
    setDiscountPct(0);
  }

  function handleBillCompleted(res) {
    setReceiptEvent(res.event);
    setReloadKey((k) => k + 1);
    // In AWS mode the bill reaches Redshift after about 75 seconds, so load the screens again then
    if (sourceMeta?.mode === "aws") setTimeout(() => setReloadKey((k) => k + 1), 90_000);
  }

  const currentStore =
    stores.find((s) => s.store_id === activeStoreId) || overview?.store || null;
  const lowCount =
    inventory?.kpis?.low_or_out_count ?? overview?.kpis?.low_stock_count ?? 0;
  const sourceMeta = overview?.source_meta || inventory?.source_meta;

  return (
    <div className="app">
      <Sidebar
        activeView={activeView}
        onNavigate={navigate}
        lowCount={lowCount}
        sourceMeta={sourceMeta}
      />

      <div className="main">
        <TopBar
          stores={stores}
          activeStoreId={activeStoreId}
          onSelectStore={handleSelectStore}
          activeView={activeView}
          sourceLabel={sourceMeta?.label}
        />

        {activeView === "overview" && (
          <OverviewView
            overview={overview}
            loading={loadingMap.overview && !overview}
            error={errorMap.overview}
            cartCount={cart.length}
            onGoBilling={() => navigate("billing")}
            onSeeLowStock={() => {
              setInvStatusFilter("Low");
              navigate("inventory");
            }}
          />
        )}

        {activeView === "billing" && (
          <BillingView
            store={currentStore}
            nextInvoiceId={overview?.till_state?.next_invoice_id}
            inventory={inventory}
            cart={cart}
            setCart={setCart}
            payMode={payMode}
            setPayMode={setPayMode}
            discountPct={discountPct}
            setDiscountPct={setDiscountPct}
            eventIdRef={eventIdRef}
            onBillCompleted={handleBillCompleted}
            searchInputRef={billingSearchRef}
          />
        )}

        {activeView === "inventory" && (
          <InventoryView
            inventory={inventory}
            loading={loadingMap.inventory && !inventory}
            error={errorMap.inventory}
            statusFilter={invStatusFilter}
            setStatusFilter={setInvStatusFilter}
          />
        )}

        {activeView === "sales" && (
          <SalesView
            sales={sales}
            period={period}
            onSelectPeriod={setPeriod}
            loading={loadingMap.sales && !sales}
            error={errorMap.sales}
          />
        )}

        {activeView === "pricing" && (
          <PricingView
            store={currentStore}
            inventory={inventory}
            sync={priceSync}
            error={errorMap.priceSync || errorMap.inventory}
            isMock={sourceMeta?.mode === "mock"}
            cartCount={cart.length}
            onSyncChange={handlePriceSyncChange}
          />
        )}
      </div>

      <ReceiptModal
        event={receiptEvent}
        isMock={sourceMeta?.mode !== "aws"}
        onNewBill={() => {
          setReceiptEvent(null);
          setTimeout(() => billingSearchRef.current?.focus(), 0);
        }}
        onBackToOverview={() => {
          setReceiptEvent(null);
          navigate("overview");
        }}
        onClose={() => setReceiptEvent(null)}
      />
    </div>
  );
}
