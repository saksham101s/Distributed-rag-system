import { Link } from "react-router";
import { ClusterFacts } from "../components/ClusterView";
import { EventFeed } from "../components/EventFeed";
import { HashRing } from "../components/HashRing";
import { Icon } from "../components/Icon";
import { TimeChart } from "../components/TimeChart";
import { EmptyState, Section, ShardBadge, StatusDot } from "../components/ui";
import { useAppData } from "../context/AppData";
import { PageHeader } from "../layout/PageHeader";
import { formatCount, formatMs } from "../lib/format";

function GettingStarted() {
  return (
    <section className="getting-started" aria-labelledby="gs-title">
      <h2 id="gs-title">Start here</h2>
      <ol>
        <li>
          <Link to="/app/documents">Add documents</Link>
          <span>Upload files or paste text. They're chunked, embedded and replicated to two shards.</span>
        </li>
        <li>
          <Link to="/app/ask">Ask a question</Link>
          <span>Every live shard is searched in parallel; the answer cites the chunks it used.</span>
        </li>
        <li>
          <Link to="/app/demo">Run the guided demo</Link>
          <span>Loads sample documents, takes a shard down mid-query and shows the cluster repairing itself.</span>
        </li>
      </ol>
    </section>
  );
}

export function OverviewPage() {
  const { status, stats, events, docCount } = useAppData();

  const x = stats?.series.map((b) => b.t) ?? [];
  const t = stats?.totals;
  const minutes = stats ? Math.round(stats.window_seconds / 60) : 10;

  return (
    <div className="page">
      <PageHeader
        title="Overview"
        description="Live health and query traffic for this cluster."
        actions={
          <>
            <Link to="/app/documents" className="button">
              <Icon name="upload" size={14} /> Add documents
            </Link>
            <Link to="/app/ask" className="button primary">
              <Icon name="chat" size={14} /> Ask a question
            </Link>
          </>
        }
      />

      {docCount === 0 && <GettingStarted />}

      {!status ? (
        <EmptyState title="Waiting for the coordinator">
          <p>Connecting to the live cluster stream. Start the coordinator on port 8000 if this doesn't clear.</p>
        </EmptyState>
      ) : (
        <div className="stack">
          <ClusterFacts status={status} />

          <div className="dash-grid">
            <Section
              title="Query latency"
              description={
                t?.p50_ms != null ? (
                  <>
                    Median <strong>{formatMs(t.p50_ms)}</strong>, 95th percentile <strong>{formatMs(t.p95_ms ?? 0)}</strong> over the last{" "}
                    {minutes} minutes
                  </>
                ) : (
                  `No queries in the last ${minutes} minutes`
                )
              }
            >
              <TimeChart
                label="Query latency, median and 95th percentile, per 10 seconds"
                x={x}
                format={(v) => formatMs(v)}
                series={[
                  { label: "Median", values: stats?.series.map((b) => b.p50_ms) ?? [], color: "--chart-1", fill: true },
                  { label: "95th percentile", values: stats?.series.map((b) => b.p95_ms) ?? [], color: "--chart-2", dashed: true },
                ]}
              />
            </Section>

            <Section
              title="Traffic"
              description={
                t && t.queries > 0 ? (
                  <>
                    <strong>{formatCount(t.queries)}</strong> queries,{" "}
                    <strong>{t.cache_hit_rate != null ? `${Math.round(t.cache_hit_rate * 100)}%` : "–"}</strong> from cache
                    {t.degraded > 0 && (
                      <>
                        , <strong className="tone-warn-text">{t.degraded}</strong> degraded
                      </>
                    )}
                  </>
                ) : (
                  "Queries and cache hits per 10 seconds"
                )
              }
            >
              <TimeChart
                label="Queries and cache hits per 10 seconds"
                x={x}
                format={(v) => (Number.isInteger(v) ? String(v) : v.toFixed(1))}
                series={[
                  { label: "Queries", values: stats?.series.map((b) => b.queries) ?? [], color: "--chart-1", fill: true },
                  { label: "Cache hits", values: stats?.series.map((b) => b.cache_hits) ?? [], color: "--chart-3" },
                  { label: "Errors", values: stats?.series.map((b) => b.errors) ?? [], color: "--bad" },
                ]}
              />
            </Section>
          </div>

          <div className="dash-grid wide-left">
            <Section
              title="Shards"
              actions={
                <Link to="/app/cluster" className="text-link small">
                  Manage shards
                </Link>
              }
            >
              <div className="table-wrap">
                <table className="data-table">
                  <thead>
                    <tr>
                      <th scope="col">Shard</th>
                      <th scope="col">State</th>
                      <th scope="col" className="num">
                        Vectors
                      </th>
                      <th scope="col">Ring share</th>
                      <th scope="col" className="num">
                        Avg search
                      </th>
                    </tr>
                  </thead>
                  <tbody>
                    {status.nodes.map((n) => {
                      const state = n.draining ? "Draining" : !n.healthy ? "Down" : n.fault.mode === "slow" ? "Slow" : "Healthy";
                      const tone = n.draining || n.fault.mode === "slow" ? "warn" : !n.healthy ? "bad" : "ok";
                      const avg = t?.shard_avg_ms[n.shard_id];
                      return (
                        <tr key={n.shard_id}>
                          <td>
                            <ShardBadge shardId={n.shard_id} muted={!n.healthy} />
                          </td>
                          <td>
                            <span className="state-cell">
                              <StatusDot tone={tone} label={state} /> {state}
                            </span>
                          </td>
                          <td className="num">{formatCount(n.vector_count)}</td>
                          <td className="share-cell">
                            <span className="share-bar" aria-hidden>
                              <span style={{ width: `${n.healthy ? n.ring_share_pct : 0}%` }} />
                            </span>
                            <span className="num small">{n.healthy ? `${n.ring_share_pct.toFixed(1)}%` : "–"}</span>
                          </td>
                          <td className="num">{avg != null ? formatMs(avg) : "–"}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            </Section>

            <Section title="Ring">
              <div className="overview-ring">
                <HashRing
                  size={220}
                  perShard={status.virtual_nodes ?? 100}
                  shards={status.nodes.map((n) => ({ id: n.shard_id, healthy: n.healthy && !n.draining }))}
                  label="Hash ring"
                />
              </div>
            </Section>
          </div>

          <Section
            title="Recent activity"
            actions={
              <Link to="/app/activity" className="text-link small">
                Full activity log
              </Link>
            }
          >
            <EventFeed events={events} limit={6} />
          </Section>
        </div>
      )}
    </div>
  );
}
