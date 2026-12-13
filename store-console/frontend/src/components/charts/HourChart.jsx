import React, { useEffect, useRef, useState } from "react";
import { ax, scaleAxis } from "../../utils/format";

export default function HourChart({ points, currentLabel, previousLabel }) {
  const svgRef = useRef(null);
  const [size, setSize] = useState({ width: 0, height: 300 });

  useEffect(() => {
    const el = svgRef.current;
    if (!el) return;
    const update = () => {
      if (el.clientWidth > 0) {
        setSize({ width: el.clientWidth, height: el.clientHeight || 300 });
      }
    };
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  if (!points || !points.length) {
    return <div className="fig" />;
  }

  const W = size.width;
  const H = size.height;
  const todayPts = points.filter((p) => p.today !== null && p.today !== undefined);
  const lastPts = points;
  const maxVal = Math.max(
    ...todayPts.map((p) => p.today),
    ...lastPts.map((p) => p.last_tue),
    1
  );
  const { step, top } = scaleAxis(maxVal);

  const m = { l: 52, r: W < 520 ? 60 : 78, t: 18, b: 28 };
  const pw = Math.max(W - m.l - m.r, 10);
  const ph = Math.max(H - m.t - m.b, 10);
  const denom = Math.max(lastPts.length - 1, 1);
  const x = (i) => m.l + (i * pw) / denom;
  const y = (v) => m.t + ph - (v / top) * ph;

  const yTicks = [];
  for (let v = 0; v <= top + 1e-6; v += step) {
    yTicks.push(v);
  }
  const ev = W < 520 ? 4 : 2;
  const lp = lastPts.map((p, i) => `${i ? "L" : "M"}${x(i)},${y(p.last_tue)}`).join("");
  const tp = todayPts.map((p, i) => `${i ? "L" : "M"}${x(i)},${y(p.today)}`).join("");
  const n = Math.max(todayPts.length - 1, 0);
  const areaPath =
    todayPts.length > 0 ? `${tp}L${x(n)},${y(0)}L${x(0)},${y(0)}Z` : "";

  return (
    <div className="fig">
      <svg
        ref={svgRef}
        role="img"
        aria-label={`Sales by hour: ${currentLabel} compared with ${previousLabel}`}
      >
        {W > 0 && (
          <>
            <defs>
              <linearGradient id="ga" x1="0" x2="0" y1="0" y2="1">
                <stop offset="0" stopColor="var(--mark)" stopOpacity=".35" />
                <stop offset="1" stopColor="var(--mark)" stopOpacity="0" />
              </linearGradient>
            </defs>

            {yTicks.map((v, idx) => (
              <g key={idx}>
                <line
                  x1={m.l}
                  x2={W - m.r}
                  y1={y(v)}
                  y2={y(v)}
                  stroke="var(--line)"
                />
                <text x={m.l - 8} y={y(v) + 4} textAnchor="end">
                  {ax(v)}
                </text>
              </g>
            ))}

            {lastPts.map((p, i) =>
              i % ev === 0 ? (
                <text key={p.hour} x={x(i)} y={H - 8} textAnchor="middle">
                  {p.label}
                </text>
              ) : null
            )}

            <path
              d={lp}
              fill="none"
              stroke="var(--mute)"
              strokeWidth="1.5"
              strokeDasharray="4 4"
            />
            {todayPts.length > 0 && (
              <>
                <path d={areaPath} fill="url(#ga)" />
                <path
                  d={tp}
                  fill="none"
                  stroke="var(--mark)"
                  strokeWidth="3"
                  strokeLinejoin="round"
                />
                <circle
                  cx={x(n)}
                  cy={y(todayPts[n].today)}
                  r="5"
                  fill="var(--mark)"
                  stroke="var(--panel)"
                  strokeWidth="2"
                />
                <text
                  className="lbl"
                  x={x(n)}
                  y={y(todayPts[n].today) - 12}
                  textAnchor="middle"
                >
                  {currentLabel} {ax(todayPts[n].today)}
                </text>
              </>
            )}

            <text x={x(lastPts.length - 1) + 6} y={y(lastPts[lastPts.length - 1].last_tue) + 4}>
              {previousLabel}
            </text>
          </>
        )}
      </svg>
    </div>
  );
}
