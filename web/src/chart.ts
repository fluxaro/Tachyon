import { el } from "./dom";

export interface ChartSeries {
  label: string;
  values: number[];
  stroke: string;
  dash?: string;
}

const SVG_NS = "http://www.w3.org/2000/svg";

function svgEl<K extends keyof SVGElementTagNameMap>(
  tag: K,
  attrs: Record<string, string>
): SVGElementTagNameMap[K] {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, v);
  }
  return node;
}

export function renderLineChart(
  title: string,
  labels: string[],
  series: ChartSeries[],
  unit = "ms"
): HTMLElement {
  const w = 560;
  const h = 190;
  const padL = 44;
  const padR = 12;
  const padT = 14;
  const padB = 26;
  const plotW = w - padL - padR;
  const plotH = h - padT - padB;

  let maxVal = 1;
  for (const s of series) {
    for (const v of s.values) {
      if (v > maxVal) maxVal = v;
    }
  }

  const svg = svgEl("svg", {
    viewBox: `0 0 ${w} ${h}`,
    width: "100%",
    height: String(h),
    role: "img",
    "aria-label": title
  });

  for (let i = 0; i <= 4; i++) {
    const y = padT + (plotH * i) / 4;
    svg.appendChild(
      svgEl("line", {
        x1: String(padL),
        y1: y.toFixed(1),
        x2: String(w - padR),
        y2: y.toFixed(1),
        stroke: "currentColor",
        "stroke-opacity": "0.14"
      })
    );
    const val = Math.round(maxVal * (1 - i / 4));
    const txt = svgEl("text", {
      x: String(padL - 6),
      y: (y + 3).toFixed(1),
      "text-anchor": "end",
      fill: "currentColor",
      opacity: "0.65",
      "font-size": "10"
    });
    txt.textContent = `${val}`;
    svg.appendChild(txt);
  }

  const n = Math.max(labels.length, 1);
  for (const s of series) {
    if (s.values.length === 0) continue;
    const pts = s.values
      .map((v, idx) => {
        const x = padL + (n === 1 ? plotW / 2 : (plotW * idx) / (n - 1));
        const y = padT + plotH - (v / maxVal) * plotH;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
    svg.appendChild(
      svgEl("polyline", {
        fill: "none",
        stroke: s.stroke,
        "stroke-width": "2",
        ...(s.dash ? { "stroke-dasharray": s.dash } : {}),
        points: pts
      })
    );
  }

  if (labels.length > 0) {
    const firstLbl = svgEl("text", {
      x: String(padL),
      y: String(h - 6),
      fill: "currentColor",
      opacity: "0.65",
      "font-size": "10"
    });
    firstLbl.textContent = labels[0] ?? "";
    svg.appendChild(firstLbl);

    const lastLbl = svgEl("text", {
      x: String(w - padR),
      y: String(h - 6),
      "text-anchor": "end",
      fill: "currentColor",
      opacity: "0.65",
      "font-size": "10"
    });
    lastLbl.textContent = labels[labels.length - 1] ?? "";
    svg.appendChild(lastLbl);
  }

  const legend = el(
    "div",
    { class: "row muted mono" },
    ...series.map((s) =>
      el("span", { style: `border-left: 4px solid ${s.stroke}; padding-left: 6px;` }, `${s.label} (${unit})`)
    )
  );

  return el("div", { class: "card stack" }, el("h3", null, title), svg, legend);
}
