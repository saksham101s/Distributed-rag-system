import { AnimatePresence, motion } from "motion/react";
import { useEffect, useState } from "react";
import { FeedEvent } from "../hooks/useClusterEvents";
import { RepairSummary } from "../lib/api";
import { clockTime, formatMs, timeAgo } from "../lib/format";
import { Icon, IconName } from "./Icon";

export const EVENT_META: Record<FeedEvent["type"], { icon: IconName; tone: "ok" | "warn" | "bad" | "info" | "neutral"; label: string }> = {
  node_down: { icon: "down", tone: "bad", label: "Shard down" },
  node_up: { icon: "up", tone: "ok", label: "Shard up" },
  repair_completed: { icon: "repair", tone: "info", label: "Repair" },
  document_ingested: { icon: "plus", tone: "neutral", label: "Ingest" },
  document_deleted: { icon: "trash", tone: "neutral", label: "Delete" },
  fault_injected: { icon: "bolt", tone: "warn", label: "Fault" },
  node_added: { icon: "plus", tone: "info", label: "Shard added" },
  node_removed: { icon: "trash", tone: "neutral", label: "Shard removed" },
  leader_changed: { icon: "key", tone: "info", label: "Leader" },
};

export function repairText(s: Partial<RepairSummary>): string {
  const parts = [];
  if (s.copied) parts.push(`copied ${s.copied}`);
  if (s.trimmed) parts.push(`trimmed ${s.trimmed}`);
  if (s.tombstoned) parts.push(`removed ${s.tombstoned} deleted`);
  return parts.length ? parts.join(", ") : "nothing to fix";
}

export function repairScopeText(s: Partial<RepairSummary>): string | null {
  if (s.scope === "none") return "digests unchanged, nothing listed";
  if (s.scope === "incremental") return `incremental: ${s.buckets_checked} changed bucket${s.buckets_checked === 1 ? "" : "s"}`;
  if (s.scope === "full") return "full pass";
  return null;
}

export function describeEvent(e: FeedEvent): string {
  const d = e.data;
  switch (e.type) {
    case "node_down":
      return `${d.shard_id} stopped responding and left the ring`;
    case "node_up":
      return `${d.shard_id} is back in the ring`;
    case "repair_completed":
      return `Repair ${repairText(d)} across ${d.documents_seen} docs${d.scope === "incremental" ? ` (${d.buckets_checked} changed buckets)` : ""} in ${formatMs(d.duration_ms)}${d.errors?.length ? ` (${d.errors.length} errors)` : ""}`;
    case "node_added":
      return `${d.shard_id} was added at ${d.address}`;
    case "node_removed":
      return `${d.shard_id} was drained and removed`;
    case "leader_changed":
      return d.leader ? `Coordinator ${d.coordinator_id} took over repair` : `Coordinator ${d.coordinator_id} handed repair over`;
    case "document_ingested": {
      const failed = Object.keys(d.failed_shards ?? {});
      return `Ingested ${d.doc_id} (${d.chunks} chunk${d.chunks === 1 ? "" : "s"}) on ${(d.target_shards ?? []).join(", ")}${failed.length ? `, failed on ${failed.join(", ")}` : ""}`;
    }
    case "document_deleted":
      return `Deleted ${d.doc_id}`;
    case "fault_injected":
      if (d.requested === "wipe") return `Wiped ${d.shard_id}'s memory`;
      if (d.requested === "none") return `Cleared the fault on ${d.shard_id}`;
      if (d.requested === "slow") return `Slowed ${d.shard_id} by ${formatMs(d.latency_ms)} per call`;
      return `Took ${d.shard_id} down`;
  }
}

/** Re-renders every 10 s so relative times stay right. */
export function useNow(intervalMs = 10_000): number {
  const [now, setNow] = useState(Date.now);
  useEffect(() => {
    const t = setInterval(() => setNow(Date.now()), intervalMs);
    return () => clearInterval(t);
  }, [intervalMs]);
  return now;
}

export function EventFeed({
  events,
  limit,
  compact = false,
  empty = "No activity yet. Ingest a document or take a shard down to see events here.",
}: {
  events: FeedEvent[];
  limit?: number;
  compact?: boolean;
  empty?: string;
}) {
  const now = useNow();
  const shown = limit ? events.slice(0, limit) : events;
  if (!shown.length) return <p className="muted small feed-empty">{empty}</p>;
  return (
    <ol className={`event-feed${compact ? " compact" : ""}`}>
      <AnimatePresence initial={false}>
        {shown.map((e) => {
          const meta = EVENT_META[e.type];
          return (
            <motion.li
              key={e.id}
              layout="position"
              className={`event tone-${meta.tone}`}
              initial={{ opacity: 0, height: 0 }}
              animate={{ opacity: 1, height: "auto" }}
              exit={{ opacity: 0, height: 0 }}
              transition={{ duration: 0.2, ease: [0.2, 0.8, 0.2, 1] }}
            >
              <span className="event-icon">
                <Icon name={meta.icon} size={14} />
              </span>
              <span className="event-text">{describeEvent(e)}</span>
              <time className="event-time" dateTime={new Date(e.timestamp * 1000).toISOString()} title={clockTime(e.timestamp)}>
                {timeAgo(e.timestamp, now)}
              </time>
            </motion.li>
          );
        })}
      </AnimatePresence>
    </ol>
  );
}
