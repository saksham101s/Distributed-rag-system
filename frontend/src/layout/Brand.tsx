import { Link } from "react-router";

/** The mark: a ring cut into three arcs, one per shard, with a gap where a failed shard would be. */
export function BrandMark({ size = 22 }: { size?: number }) {
  return (
    <svg width={size} height={size} viewBox="0 0 24 24" aria-hidden className="brand-mark">
      <circle cx="12" cy="12" r="8.5" fill="none" strokeWidth="3" className="brand-mark-a" strokeDasharray="15 38.4" strokeDashoffset="0" transform="rotate(-90 12 12)" />
      <circle cx="12" cy="12" r="8.5" fill="none" strokeWidth="3" className="brand-mark-b" strokeDasharray="15 38.4" strokeDashoffset="-17.8" transform="rotate(-90 12 12)" />
      <circle cx="12" cy="12" r="8.5" fill="none" strokeWidth="3" className="brand-mark-c" strokeDasharray="15 38.4" strokeDashoffset="-35.6" transform="rotate(-90 12 12)" />
      <circle cx="12" cy="12" r="2.2" className="brand-mark-core" />
    </svg>
  );
}

export function Brand({ to = "/" }: { to?: string }) {
  return (
    <Link to={to} className="brand" aria-label="Distributed RAG home">
      <BrandMark />
      <span>Distributed RAG</span>
    </Link>
  );
}
