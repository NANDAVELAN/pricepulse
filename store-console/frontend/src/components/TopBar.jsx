import React, { useEffect, useRef, useState } from "react";
import { getToken, signOut } from "../api/auth";

const VIEW_LABELS = {
  overview: "Overview",
  billing: "Billing & POS",
  inventory: "Inventory",
  sales: "Sales",
  pricing: "Pricing",
};

function formatClock() {
  return new Date().toLocaleString("en-IN", {
    weekday: "short",
    day: "numeric",
    month: "short",
    hour: "numeric",
    minute: "2-digit",
  });
}

export default function TopBar({
  stores,
  activeStoreId,
  onSelectStore,
  activeView,
  sourceLabel,
}) {
  const [menuOpen, setMenuOpen] = useState(false);
  const [clock, setClock] = useState(formatClock);
  const wrapRef = useRef(null);

  useEffect(() => {
    const id = setInterval(() => setClock(formatClock()), 15000);
    return () => clearInterval(id);
  }, []);

  useEffect(() => {
    function handleDocClick(e) {
      if (wrapRef.current && !wrapRef.current.contains(e.target)) {
        setMenuOpen(false);
      }
    }
    function handleKey(e) {
      if (e.key === "Escape") setMenuOpen(false);
    }
    document.addEventListener("click", handleDocClick);
    document.addEventListener("keydown", handleKey);
    return () => {
      document.removeEventListener("click", handleDocClick);
      document.removeEventListener("keydown", handleKey);
    };
  }, []);

  const current = stores.find((s) => s.store_id === activeStoreId) || stores[0];

  return (
    <header className="top">
      <div className="storewrap" ref={wrapRef}>
        <button
          type="button"
          className="storebtn"
          aria-haspopup="true"
          aria-expanded={menuOpen}
          onClick={(e) => {
            e.stopPropagation();
            setMenuOpen((v) => !v);
          }}
        >
          {current ? (
            <>
              <span className="sid">{current.store_id}</span>
              <span>
                {current.name}
                <small> · {current.city}</small>
              </span>
              <svg
                width="14"
                height="14"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2.4"
              >
                <path d="M6 9l6 6 6-6" />
              </svg>
            </>
          ) : (
            <span>Loading stores…</span>
          )}
        </button>

        <div className={`menu ${menuOpen ? "open" : ""}`} role="menu">
          <p>Switch store · gold_dim_stores</p>
          {stores.map((s) => (
            <button
              key={s.store_id}
              type="button"
              role="menuitem"
              className={s.store_id === activeStoreId ? "on" : ""}
              onClick={() => {
                setMenuOpen(false);
                onSelectStore(s.store_id);
              }}
            >
              <span className="sid">{s.store_id}</span>
              <span>
                {s.name}, {s.city}
              </span>
            </button>
          ))}
        </div>
      </div>

      <span className="crumb">{VIEW_LABELS[activeView] || "Overview"}</span>

      <div className="tright">
        <span className="pill">{sourceLabel || "Sample data"}</span>
        <span className="clock">{clock}</span>
        {getToken() && (
          <button type="button" className="btn" onClick={signOut}>
            Sign out
          </button>
        )}
      </div>
    </header>
  );
}
