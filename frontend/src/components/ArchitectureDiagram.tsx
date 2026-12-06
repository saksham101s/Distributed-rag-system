/** Static system diagram: browser → coordinator → three shards, with Redis shared state. Drawn in SVG so it scales
 * and follows the theme (colors come from CSS). */
export function ArchitectureDiagram() {
  const shards = [
    { id: "shard_0", y: 36, slot: 1 },
    { id: "shard_1", y: 172, slot: 2 },
    { id: "shard_2", y: 308, slot: 3 },
  ];
  return (
    <svg viewBox="0 0 880 470" className="arch-diagram" role="img" aria-labelledby="arch-title arch-desc">
      <title id="arch-title">System architecture</title>
      <desc id="arch-desc">
        The browser talks to the coordinator over REST and server-sent events. The coordinator holds the hash ring, scatter-gather and
        repair, keeps shared state in Redis, and calls three shards over gRPC. Each shard has a FAISS and BM25 index backed by a
        write-ahead log and snapshots.
      </desc>
      <defs>
        <marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
          <path d="M0 0 L8 4 L0 8 z" className="arch-arrowhead" />
        </marker>
      </defs>

      <g className="arch-node">
        <rect x="16" y="190" width="150" height="92" rx="6" />
        <text x="32" y="222" className="arch-title">Browser</text>
        <text x="32" y="244" className="arch-sub">React console</text>
        <text x="32" y="262" className="arch-sub">this app</text>
      </g>

      <path d="M166 236 H 238" className="arch-edge" markerEnd="url(#arrow)" />
      <text x="202" y="226" className="arch-edge-label" textAnchor="middle">REST, SSE</text>

      <g className="arch-node arch-primary">
        <rect x="240" y="36" width="300" height="372" rx="6" />
        <text x="260" y="66" className="arch-title">Coordinator</text>
        <text x="260" y="86" className="arch-sub">FastAPI, one or more behind a proxy</text>
        {[
          ["Hash ring", "100 virtual nodes per shard"],
          ["Scatter-gather", "parallel search, rank fusion, re-rank"],
          ["Heartbeat and repair", "digest-based, leader only"],
          ["Embeddings and LLM", "MiniLM, Claude / Gemini / mock"],
        ].map(([t, s], i) => (
          <g key={t} className="arch-part">
            <rect x="260" y={106 + i * 72} width="260" height="58" rx="4" />
            <text x="276" y={130 + i * 72} className="arch-part-title">{t}</text>
            <text x="276" y={150 + i * 72} className="arch-sub">{s}</text>
          </g>
        ))}
      </g>

      {shards.map((s) => (
        <g key={s.id}>
          <path d={`M540 ${s.y + 50} H 652`} className="arch-edge" markerEnd="url(#arrow)" />
          <g className={`arch-node arch-shard slot-${s.slot}`}>
            <rect x="654" y={s.y} width="210" height="100" rx="6" />
            <rect x="654" y={s.y} width="4" height="100" className="arch-shard-bar" />
            <text x="672" y={s.y + 28} className="arch-title mono">{s.id}</text>
            <text x="672" y={s.y + 50} className="arch-sub">FAISS (flat or HNSW) + BM25</text>
            <text x="672" y={s.y + 70} className="arch-sub">write-ahead log + snapshot</text>
          </g>
        </g>
      ))}
      <text x="597" y="208" className="arch-edge-label" textAnchor="middle">gRPC</text>

      <path d="M390 408 V 424" className="arch-edge" markerStart="url(#arrow)" markerEnd="url(#arrow)" />
      <g className="arch-node">
        <rect x="240" y="426" width="300" height="40" rx="6" />
        <text x="260" y="451" className="arch-title">Redis</text>
        <text x="318" y="451" className="arch-sub">cache, tombstones, versions, leader lease</text>
      </g>
    </svg>
  );
}
