import React, { useEffect, useRef, useState } from "react";
import { ax, inr, scaleAxis } from "../../utils/format";

export default function PeriodBarChart({ bars }) {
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

  if (!bars || !bars.length) {
    return <div className="fig" />;
  }

  const W = size.width;
  const H = size.height;
  const m = { l: 54, r: 10, t: 26, b: 28 };
  const pw = Math.max(W - m.l - m.r, 10);
  const ph = Math.max(H - m.t - m.b, 10);
  const n = bars.length;
  const { step, top } = scaleAxis(Math.max(...bars.map((b) => b.value), 1));
  const bw = pw / n;
  const gap = Math.min(10, bw * 0.28);
  const y = (v) => m.t + ph - (v / top) * ph;

  const yTicks = [];
  for (let v = 0; v <= top + 1e-6; v += step) {
    yTicks.push(v);
  }
  const mi = bars.reduce((best, b, i) => (b.value > bars[best].value ? i : best), 0);
  const every = Math.max(1, Math.ceil((n * 46) / pw));
  const px = m.l + mi * bw + bw / 2;

  return (
    <div className="fig">
      <svg
        ref={svgRef}
        role="img"
        aria-label="Revenue over the selected period"
      >
        {W > 0 && (
          <>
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

            {bars.map((b, i) => {
              const bx = m.l + i * bw + gap / 2;
              const h = Math.max(0, y(0) - y(b.value));
              return (
                <g key={`${b.label}-${i}`}>
                  <rect
                    x={bx}
                    y={y(b.value)}
                    width={Math.max(1, bw - gap)}
                    height={h}
                    rx="3"
                    fill="var(--mark)"
                    fillOpacity={i === mi ? 1 : 0.5}
                  >
                    <title>
                      {b.label}: {inr(b.value)}
                    </title>
                  </rect>
                  {(i % every === 0 || (i === n - 1 && n <= 13)) && (
                    <text x={bx + (bw - gap) / 2} y={H - 8} textAnchor="middle">
                      {b.label}
                    </text>
                  )}
                </g>
              );
            })}

            <text
              className="lbl"
              x={Math.min(Math.max(px, m.l + 40), W - 50)}
              y={y(bars[mi].value) - 8}
              textAnchor="middle"
            >
              Peak {ax(bars[mi].value)}
            </text>
          </>
        )}
      </svg>
    </div>
  );
}
