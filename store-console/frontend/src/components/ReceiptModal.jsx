import React, { useEffect, useRef } from "react";

export default function ReceiptModal({ event, isMock, onNewBill, onBackToOverview, onClose }) {
  const newBtnRef = useRef(null);

  useEffect(() => {
    if (!event) return;
    newBtnRef.current?.focus();
    const onKey = (e) => {
      if (e.key === "Escape") onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [event, onClose]);

  if (!event) return null;

  const billedDate = new Date(event.event_ts);
  const dateStr = billedDate.toLocaleDateString("en-IN");
  const timeStr = billedDate.toLocaleTimeString("en-IN", {
    hour: "2-digit",
    minute: "2-digit",
  });

  return (
    <div
      className="modal open"
      role="dialog"
      aria-modal="true"
      aria-label="Receipt"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="rcpt">
        <h3>PricePulse {event.store_name}</h3>
        <div className="c">
          {event.city} · Store {event.store_id}
        </div>
        <hr />
        <div className="r">
          <span>{event.invoice_id}</span>
          <span>{dateStr}</span>
        </div>
        <div className="r">
          <span>Cashier {event.cashier_name}</span>
          <span>{timeStr}</span>
        </div>
        <hr />

        {event.lines.map((line) => (
          <React.Fragment key={line.line_item_seq}>
            <div>{line.product_name}</div>
            <div className="r">
              <span>
                &nbsp;&nbsp;{line.qty} × {line.unit_price.toFixed(2)}
              </span>
              <span>{line.line_subtotal_amt.toFixed(2)}</span>
            </div>
          </React.Fragment>
        ))}

        <hr />
        <div className="r">
          <span>Subtotal</span>
          <span>{event.subtotal_amt.toFixed(2)}</span>
        </div>
        {event.discount_amt > 0 && (
          <div className="r">
            <span>Discount {event.discount_pct}%</span>
            <span>-{event.discount_amt.toFixed(2)}</span>
          </div>
        )}
        <div className="r">
          <span>GST {event.gst_rate_pct}%</span>
          <span>{event.gst_amt.toFixed(2)}</span>
        </div>
        <div className="r">
          <span>Round off</span>
          <span>{event.round_off_amt.toFixed(2)}</span>
        </div>
        <hr />
        <div className="r gt">
          <span>TOTAL</span>
          <span>₹{Math.round(event.total_amt).toLocaleString("en-IN")}.00</span>
        </div>
        <div className="r">
          <span>Paid by</span>
          <span>
            {event.payment_mode} ({event.payment_status})
          </span>
        </div>
        <hr />
        <div className="c">
          {event.item_count} items ({event.line_count} lines) · Thank you for shopping
        </div>
        <div className="c" style={{ color: "#777", fontSize: "11px" }}>
          {isMock ? "Sample receipt" : "Live POS receipt"} · {event.event_id.slice(0, 8)}
        </div>

        <div className="acts">
          <button type="button" className="btn" onClick={onBackToOverview}>
            Back to overview
          </button>
          <button
            type="button"
            className="btn pri"
            ref={newBtnRef}
            onClick={onNewBill}
          >
            New bill
          </button>
        </div>
      </div>
    </div>
  );
}
