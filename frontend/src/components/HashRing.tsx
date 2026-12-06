import { ReactNode, useContext, useMemo } from "react";
import { shardSlot } from "../lib/format";
import { VNode, virtualNodes } from "../lib/ring";
import { ShardsContext } from "./ui";

export interface RingShard {
  id: string;
  healthy: boolean;
}

/** Point on a circle; angle 0 = 12 o'clock, clockwise, in turns (0..1). */
export function polar(cx: number, cy: number, r: number, turns: number): [number, number] {
  const a = turns * 2 * Math.PI - Math.PI / 2;
  return [cx + r * Math.cos(a), cy + r * Math.sin(a)];
}

/** Clockwise arc path from `from` to `to` (turns). */
export function arcPath(cx: number, cy: number, r: number, from: number, to: number): string {
  const sweep = ((to - from) % 1 + 1) % 1;
  const [x1, y1] = polar(cx, cy, r, from);
  const [x2, y2] = polar(cx, cy, r, from + sweep);
  return `M ${x1} ${y1} A ${r} ${r} 0 ${sweep > 0.5 ? 1 : 0} 1 ${x2} ${y2}`;
}

/** The consistent hash ring as it really is: one tick per virtual node, at its md5 position, colored by shard.
 * Shards that are down keep their ticks, dimmed, because the ring skips them only while they're out. */
export function HashRing({
  shards,
  perShard = 100,
  size = 280,
  label,
  children,
  className,
}: {
  shards: RingShard[];
  perShard?: number;
  size?: number;
  label: string;
  /** Extra SVG drawn on top, in the same coordinate space (viewBox 0 0 size size). */
  children?: (geo: { cx: number; cy: number; r: number; ring: VNode[] }) => ReactNode;
  className?: string;
}) {
  const all = useContext(ShardsContext);
  const ids = shards.map((s) => s.id);
  const ring = useMemo(() => virtualNodes(ids, perShard), [ids.join(","), perShard]);
  const healthy = new Set(shards.filter((s) => s.healthy).map((s) => s.id));
  const cx = size / 2;
  const cy = size / 2;
  const r = size / 2 - 22;
  const tick = Math.max(6, size / 28);

  return (
    <svg viewBox={`0 0 ${size} ${size}`} className={`hash-ring${className ? ` ${className}` : ""}`} role="img" aria-label={label}>
      <circle cx={cx} cy={cy} r={r} className="ring-track" />
      {ids.map((id) => (
        <g key={id} className={`ring-shard slot-${shardSlot(id, all.length ? all : ids)}${healthy.has(id) ? "" : " is-down"}`}>
          {ring
            .filter((v) => v.shard === id)
            .map((v, i) => {
              const [x1, y1] = polar(cx, cy, r - tick / 2, v.pos);
              const [x2, y2] = polar(cx, cy, r + tick / 2, v.pos);
              return <line key={i} x1={x1} y1={y1} x2={x2} y2={y2} />;
            })}
        </g>
      ))}
      {children?.({ cx, cy, r, ring })}
    </svg>
  );
}
