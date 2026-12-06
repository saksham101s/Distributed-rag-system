import { useEffect, useRef, useState } from "react";
import { ClusterStatus, Stats, api, eventsUrl } from "../lib/api";

export type FeedEventType =
  | "node_down"
  | "node_up"
  | "repair_completed"
  | "document_ingested"
  | "document_deleted"
  | "fault_injected"
  | "node_added"
  | "node_removed"
  | "leader_changed";

export interface FeedEvent {
  id: number;
  type: FeedEventType;
  timestamp: number;
  data: Record<string, any>;
}

const FEED_TYPES: FeedEventType[] = [
  "node_down",
  "node_up",
  "repair_completed",
  "document_ingested",
  "document_deleted",
  "fault_injected",
  "node_added",
  "node_removed",
  "leader_changed",
];

// Events that can change the document catalog, so views showing it should refetch
const CATALOG_EVENTS = new Set<FeedEventType>([
  "document_ingested",
  "document_deleted",
  "repair_completed",
  "fault_injected",
  "node_up",
  "node_down",
  "node_removed",
]);

export interface ClusterFeed {
  status: ClusterStatus | null;
  /** Rolling query statistics, pushed every heartbeat. */
  stats: Stats | null;
  events: FeedEvent[];
  connected: boolean;
  /** Bumps whenever an event may have changed the document catalog. */
  catalogVersion: number;
}

/** Subscribes to GET /api/v1/cluster/events. EventSource reconnects on its own; ids de-duplicate the replayed history. */
export function useClusterEvents(apiKey: string, maxEvents = 200): ClusterFeed {
  const [status, setStatus] = useState<ClusterStatus | null>(null);
  const [stats, setStats] = useState<Stats | null>(null);
  const [events, setEvents] = useState<FeedEvent[]>([]);
  const [connected, setConnected] = useState(false);
  const [catalogVersion, setCatalogVersion] = useState(0);
  const seen = useRef(new Set<number>());

  useEffect(() => {
    let source: EventSource | null = null;
    let disposed = false;
    let retry: ReturnType<typeof setTimeout> | undefined;

    // With an API key, the stream URL carries a signed stream token (fetched with the key in a header). When the
    // stream closes for good (e.g. the token expired), get a new token and reconnect.
    const connect = () => {
      if (!apiKey) {
        open("");
        return;
      }
      api
        .streamToken()
        .then((t) => !disposed && open(t.token))
        .catch(() => {
          if (!disposed) retry = setTimeout(connect, 3000);
        });
    };

    const open = (token: string) => {
      const es = new EventSource(eventsUrl(token));
      source = es;
      attach(es);
    };

    const attach = (es: EventSource) => {
      es.onopen = () => setConnected(true);
      es.onerror = () => {
        setConnected(es.readyState === EventSource.OPEN);
        // EventSource hides the HTTP status; a plain request tells us if the failure was a 401 (it notifies the app)
        if (es.readyState !== EventSource.OPEN) api.status().catch(() => {});
        // A rejected stream (expired token) is closed for good; EventSource only retries network errors itself
        if (apiKey && es.readyState === EventSource.CLOSED && !disposed) {
          es.close();
          retry = setTimeout(connect, 2000);
        }
      };
      const source = es; // listeners below attach to this connection

      source.addEventListener("cluster_status", (e) => {
        setStatus(JSON.parse((e as MessageEvent).data));
        setConnected(true);
      });

      source.addEventListener("stats", (e) => setStats(JSON.parse((e as MessageEvent).data)));

      for (const type of FEED_TYPES) {
        source.addEventListener(type, (e) => {
          const msg = e as MessageEvent;
          const id = Number(msg.lastEventId);
          if (seen.current.has(id)) return;
          seen.current.add(id);
          const { timestamp, ...data } = JSON.parse(msg.data);
          setEvents((prev) =>
            [{ id, type, timestamp, data }, ...prev].slice(0, maxEvents),
          );
          if (CATALOG_EVENTS.has(type)) setCatalogVersion((v) => v + 1);
        });
      }
    };

    connect();
    return () => {
      disposed = true;
      clearTimeout(retry);
      source?.close();
    };
  }, [apiKey, maxEvents]);

  return { status, stats, events, connected, catalogVersion };
}
