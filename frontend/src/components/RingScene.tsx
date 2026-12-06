import { useEffect, useMemo, useState } from "react";
import { ownersOf, ringPosition, virtualNodes } from "../lib/ring";
import { HashRing, arcPath, polar } from "./HashRing";

const SHARDS = ["shard_0", "shard_1", "shard_2"];
const KEY = "raft-notes";
const PHASE_MS = 3200;

/** The story of one document, told on the real ring (md5 positions, 100 virtual nodes per shard). */
export function RingScene({ size = 440 }: { size?: number }) {
  const ring = useMemo(() => virtualNodes(SHARDS, 100), []);
  const owners = useMemo(() => ownersOf(KEY, ring, 2), [ring]);
  const keyPos = ringPosition(KEY);
  // First virtual node of each owner clockwise from the key
  const ownerPos = useMemo(() => {
    const after = [...ring.filter((v) => v.pos >= keyPos), ...ring.filter((v) => v.pos < keyPos)];
    return owners.map((o) => after.find((v) => v.shard === o)!.pos);
  }, [ring, owners, keyPos]);
  const [primary, replica] = owners;

  const phases = [
    { title: "Hash the id", text: `The id "${KEY}" hashes to one point on the ring.` },
    { title: "Find the owners", text: `Walking clockwise, the first two shards own it: ${primary} and ${replica}.` },
    { title: "Lose a shard", text: `${primary} stops answering and drops out of the ring.` },
    { title: "Answer anyway", text: `Questions go to every live shard, so ${replica}'s copy answers.` },
    { title: "Repair", text: `${primary} comes back and repair copies anything it missed.` },
  ];

  const reduced = typeof window !== "undefined" && window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
  const [phase, setPhase] = useState(reduced ? 3 : 0);
  const [playing, setPlaying] = useState(!reduced);

  useEffect(() => {
    if (!playing) return;
    const t = setTimeout(() => setPhase((p) => (p + 1) % phases.length), PHASE_MS);
    return () => clearTimeout(t);
  }, [phase, playing, phases.length]);

  const down = phase === 2 || phase === 3;

  return (
    <figure className="ring-scene">
      <HashRing
        size={size}
        perShard={100}
        shards={SHARDS.map((id) => ({ id, healthy: !(down && id === primary) }))}
        label={`Consistent hash ring. ${phases[phase].text}`}
        className={`scene phase-${phase}`}
      >
        {({ cx, cy, r }) => {
          const [kx, ky] = polar(cx, cy, r, keyPos);
          const [lx, ly] = polar(cx, cy, r + 30, keyPos);
          const [px, py] = polar(cx, cy, r, ownerPos[0]);
          const [qx, qy] = polar(cx, cy, r, ownerPos[1]);
          return (
            <g className="scene-overlay">

              <path d={arcPath(cx, cy, r + 14, keyPos, ownerPos[1])} className={`scene-walk${phase >= 1 ? " on" : ""}`} pathLength={1} />
              <circle cx={px} cy={py} r={6} className={`scene-owner${phase >= 1 ? " on" : ""}${down ? " lost" : ""}`} />
              <circle cx={qx} cy={qy} r={6} className={`scene-owner${phase >= 1 ? " on" : ""}`} />

              <line x1={cx} y1={cy} x2={qx} y2={qy} className={`scene-query${phase === 3 ? " on" : ""}`} pathLength={1} />
              <line x1={cx} y1={cy} x2={px} y2={py} className={`scene-query failed${phase === 3 ? " on" : ""}`} pathLength={1} />
              <path d={arcPath(cx, cy, r - 16, ownerPos[0], ownerPos[1])} className={`scene-repair${phase === 4 ? " on" : ""}`} pathLength={1} />

              <circle cx={cx} cy={cy} r={40} className="scene-core" />
              <text x={cx} y={cy + 4} className="scene-core-label">coordinator</text>
              <circle cx={kx} cy={ky} r={5} className="scene-key" />
              <text x={lx} y={ly} className="scene-key-label" textAnchor={lx < cx ? "end" : "start"}>
                {KEY}
              </text>
            </g>
          );
        }}
      </HashRing>
      <figcaption>
        <ol className="scene-steps">
          {phases.map((p, i) => (
            <li key={p.title}>
              <button
                type="button"
                aria-current={i === phase ? "step" : undefined}
                onClick={() => {
                  setPhase(i);
                  setPlaying(false);
                }}
              >
                <span className="scene-step-title">{p.title}</span>
              </button>
            </li>
          ))}
        </ol>
        <p className="scene-text" aria-live="off">
          {phases[phase].text}
        </p>
        <button type="button" className="button small quiet scene-toggle" onClick={() => setPlaying((p) => !p)}>
          {playing ? "Pause" : "Play"}
        </button>
      </figcaption>
    </figure>
  );
}
