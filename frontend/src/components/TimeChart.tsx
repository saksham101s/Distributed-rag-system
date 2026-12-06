import { useEffect, useRef } from "react";
import uPlot from "uplot";
import { PREFS_EVENT } from "../lib/prefs";

export interface ChartSeries {
  label: string;
  values: (number | null)[];
  /** CSS custom property holding the line color, e.g. "--chart-1". */
  color: string;
  fill?: boolean;
  dashed?: boolean;
}

function cssVar(el: Element, name: string): string {
  return getComputedStyle(el).getPropertyValue(name).trim() || "#888";
}

/** Small time-series chart (uPlot). `x` is Unix seconds. Rebuilt when the theme changes so colors follow it. */
export function TimeChart({
  x,
  series,
  height = 180,
  format = (v) => String(v),
  label,
}: {
  x: number[];
  series: ChartSeries[];
  height?: number;
  format?: (v: number) => string;
  label: string;
}) {
  const host = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);
  const data = useRef<uPlot.AlignedData>([x, ...series.map((s) => s.values)] as uPlot.AlignedData);
  data.current = [x, ...series.map((s) => s.values)] as uPlot.AlignedData;
  const shape = series.map((s) => `${s.label}${s.color}${s.fill}${s.dashed}`).join("|");

  useEffect(() => {
    const el = host.current;
    if (!el) return;
    let disposed = false;

    // No 2D canvas (e.g. jsdom): skip the plot; uPlot would fail asynchronously on its first draw
    const canDraw = (() => {
      try {
        return !!document.createElement("canvas").getContext("2d");
      } catch {
        return false;
      }
    })();
    const build = () => {
      if (!canDraw) return;
      plot.current?.destroy();
      const axis = cssVar(el, "--text-3");
      const grid = cssVar(el, "--line-1");
      const font = `11px ${cssVar(el, "--font-sans")}`;
      const opts: uPlot.Options = {
        width: el.clientWidth || 300,
        height,
        legend: { show: false },
        cursor: { y: false, points: { size: 6 }, drag: { x: false, y: false } },
        scales: { x: { time: true }, y: { range: (_u, _min, max) => [0, Math.max(1, max * 1.15)] } },
        axes: [
          {
            stroke: axis,
            font,
            grid: { show: false },
            ticks: { stroke: grid, size: 4 },
            size: 28,
            // One line, local clock time: the window is at most an hour
            values: (_u, vals) => vals.map((v) => new Date(v * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })),
          },
          { stroke: axis, font, grid: { stroke: grid, width: 1 }, ticks: { show: false }, size: 56, values: (_u, vals) => vals.map((v) => format(v)) },
        ],
        series: [
          {},
          ...series.map((s) => {
            const color = cssVar(el, s.color);
            return {
              label: s.label,
              stroke: color,
              width: 1.5,
              dash: s.dashed ? [4, 4] : undefined,
              fill: s.fill ? `${color}1f` : undefined,
              spanGaps: false,
              // A line needs two points: show dots while a series has only a few values (e.g. one busy bucket)
              points: { show: s.values.filter((v) => v != null).length <= 2, size: 6 },
              value: (_u: uPlot, v: number | null) => (v == null ? "–" : format(v)),
            };
          }),
        ],
      };
      try {
        plot.current = new uPlot(opts, data.current, el);
      } catch {
        plot.current = null; // no canvas (e.g. a test DOM): the legend and the panel text still describe the data
      }
    };

    build();
    const ro = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => {
      if (!disposed && plot.current) plot.current.setSize({ width: el.clientWidth, height });
    });
    ro?.observe(el);
    const media = window.matchMedia?.("(prefers-color-scheme: dark)");
    const rebuild = () => !disposed && build();
    media?.addEventListener("change", rebuild);
    window.addEventListener(PREFS_EVENT, rebuild);
    return () => {
      disposed = true;
      ro?.disconnect();
      media?.removeEventListener("change", rebuild);
      window.removeEventListener(PREFS_EVENT, rebuild);
      plot.current?.destroy();
      plot.current = null;
    };
  }, [height, shape]);

  useEffect(() => {
    plot.current?.setData(data.current);
  });

  return (
    <figure className="time-chart" aria-label={label}>
      <div ref={host} />
      <figcaption className="chart-legend">
        {series.map((s) => (
          <span key={s.label}>
            <i style={{ background: `var(${s.color})` }} className={s.dashed ? "dashed" : undefined} aria-hidden />
            {s.label}
          </span>
        ))}
      </figcaption>
    </figure>
  );
}
