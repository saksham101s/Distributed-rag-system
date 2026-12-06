import { useMemo, useState } from "react";
import { EVENT_META, EventFeed, describeEvent } from "../components/EventFeed";
import { Section } from "../components/ui";
import { useAppData } from "../context/AppData";
import { FeedEvent, FeedEventType } from "../hooks/useClusterEvents";
import { PageHeader } from "../layout/PageHeader";

type Filter = "all" | "shards" | "documents" | "repair";

const FILTERS: { id: Filter; label: string; types: FeedEventType[] | null }[] = [
  { id: "all", label: "All", types: null },
  { id: "shards", label: "Shards", types: ["node_down", "node_up", "node_added", "node_removed", "fault_injected", "leader_changed"] },
  { id: "documents", label: "Documents", types: ["document_ingested", "document_deleted"] },
  { id: "repair", label: "Repair", types: ["repair_completed"] },
];

export function ActivityPage() {
  const { events, connected } = useAppData();
  const [filter, setFilter] = useState<Filter>("all");
  const [query, setQuery] = useState("");

  const shown = useMemo(() => {
    const types = FILTERS.find((f) => f.id === filter)?.types;
    const q = query.trim().toLowerCase();
    return events.filter(
      (e: FeedEvent) => (!types || types.includes(e.type)) && (!q || describeEvent(e).toLowerCase().includes(q) || EVENT_META[e.type].label.toLowerCase().includes(q)),
    );
  }, [events, filter, query]);

  const counts = useMemo(() => {
    const c: Record<Filter, number> = { all: events.length, shards: 0, documents: 0, repair: 0 };
    for (const f of FILTERS.slice(1)) c[f.id] = events.filter((e) => f.types!.includes(e.type)).length;
    return c;
  }, [events]);

  return (
    <div className="page">
      <PageHeader
        title="Activity"
        description="Everything the cluster reported since this page connected, newest first, including the recent history the coordinator replays on connect."
      />
      <Section
        title={`${shown.length} event${shown.length === 1 ? "" : "s"}`}
        description={connected ? "Live" : "Reconnecting to the event stream"}
        actions={
          <>
            <div className="segmented" role="radiogroup" aria-label="Event type">
              {FILTERS.map((f) => (
                <button key={f.id} type="button" role="radio" aria-checked={filter === f.id} onClick={() => setFilter(f.id)}>
                  {f.label} <span className="muted">{counts[f.id]}</span>
                </button>
              ))}
            </div>
            <label className="visually-hidden" htmlFor="activity-search">
              Search events
            </label>
            <input id="activity-search" className="search" type="search" placeholder="Search events" value={query} onChange={(e) => setQuery(e.target.value)} />
          </>
        }
      >
        <EventFeed events={shown} empty={events.length ? "No events match this filter." : undefined} />
      </Section>
    </div>
  );
}
