import React from "react";
import { ax, inr } from "../../utils/format";

export default function CategoryDonut({ categories }) {
  const total = categories.reduce((sum, c) => sum + c.revenue, 0) || 1;
  const r = 58;
  const C = 2 * Math.PI * r;
  let offset = 0;

  return (
    <div className="donut">
      <svg viewBox="0 0 160 160" width="150" height="150" role="img" aria-label="Category share donut">
        {categories.map((c) => {
          const len = (c.revenue / total) * C;
          const curOffset = offset;
          offset += len;
          return (
            <circle
              key={c.category}
              r={r}
              cx="80"
              cy="80"
              fill="none"
              stroke={c.color}
              strokeWidth="24"
              strokeDasharray={`${Math.max(0, len - 1.5)} ${C}`}
              strokeDashoffset={-curOffset}
              transform="rotate(-90 80 80)"
            />
          );
        })}
        <text x="80" y="76" textAnchor="middle" style={{ fontSize: "11px" }}>
          Item sales
        </text>
        <text
          x="80"
          y="95"
          textAnchor="middle"
          style={{ fontSize: "15px", fontWeight: 800, fill: "var(--ink)" }}
        >
          {ax(total)}
        </text>
      </svg>

      <div className="legend">
        {categories.map((c) => (
          <div key={c.category}>
            <i style={{ background: c.color }} />
            <span>{c.category}</span>
            <b>{inr(c.revenue)}</b>
            <em>{Math.round((c.revenue / total) * 100)}%</em>
          </div>
        ))}
      </div>
    </div>
  );
}
