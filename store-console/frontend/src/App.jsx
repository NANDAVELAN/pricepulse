import React, { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api/client";
import Sidebar from "./components/Sidebar";
import TopBar from "./components/TopBar";
import OverviewView from "./components/OverviewView";
import BillingView from "./components/BillingView";
import InventoryView from "./components/InventoryView";
import SalesView from "./components/SalesView";
import ReceiptModal from "./components/ReceiptModal";

const VALID_VIEWS = new Set(["overview", "billing", "inventory", "sales"]);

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
  const [loadingMap, setLoadingMap] = useState({});
  const [errorMap, setErrorMap] = useState({});
  const [overviewVersion, setOverviewVersion] = useState(0);

  // POS bill state
  const [cart, setCart] = useState([]);
  const [payMode, setPayMode] = useState("UPI");
  const [discountPct, setDiscountPct] = useState(0);
  const [receiptEvent, setReceiptEvent] = useState(null);

  const billingSearchRef = useRef(null);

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

  const loadOverview = useCallback(async (sid) => {
    setLoadingMap((m) => ({ ...m, overview: true }));
    setErrorMap((e) => ({ ...e, overview: null }));
    try {
      const data = await api.getOverview(sid);
      setOverview(data);
    } catch (err) {
      setErrorMap((e) => ({ ...e, overview: err.message }));
    } finally {
      setLoadingMap((m) => ({ ...m, overview: false }));
    }
  }, []);

  const loadInventory = useCallback(async (sid) => {
    setLoadingMap((m) => ({ ...m, inventory: true }));
    setErrorMap((e) => ({ ...e, inventory: null }));
    try {
      const data = await api.getInventory(sid);
      setInventory(data);
    } catch (err) {
      setErrorMap((e) => ({ ...e, inventory: err.message }));
    } finally {
      setLoadingMap((m) => ({ ...m, inventory: false }));
    }
  }, []);

  const loadSales = useCallback(async (sid, per) => {
    setLoadingMap((m) => ({ ...m, sales: true }));
    setErrorMap((e) => ({ ...e, sales: null }));
    try {
      const data = await api.getSales(sid, per);
      setSales(data);
    } catch (err) {
      setErrorMap((e) => ({ ...e, sales: err.message }));
    } finally {
      setLoadingMap((m) => ({ ...m, sales: false }));
    }
  }, []);

  // Load overview & inventory whenever store changes
  useEffect(() => {
    if (!activeStoreId) return;
    loadOverview(activeStoreId);
    loadInventory(activeStoreId);
  }, [activeStoreId, loadOverview, loadInventory]);

  // Load sales whenever store or period changes (or when switching to sales)
  useEffect(() => {
    if (!activeStoreId) return;
    loadSales(activeStoreId, period);
  }, [activeStoreId, period, loadSales]);

  function handleSelectStore(sid) {
    setActiveStoreId(sid);
    setCart([]);
    setDiscountPct(0);
    setOverviewVersion((v) => v + 1);
  }

  function handleBillCompleted(res) {
    setReceiptEvent(res.event);
    setOverviewVersion((v) => v + 1);
    loadOverview(activeStoreId);
    loadInventory(activeStoreId);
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
            overviewVersion={overviewVersion}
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
