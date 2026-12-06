import { AnimatePresence, motion } from "motion/react";
import { FormEvent, useState } from "react";
import { Link } from "react-router";
import { ApiError, ClusterStatus, FaultMode, NodeStatus, api } from "../lib/api";
import { formatCount, formatMs, timeAgo } from "../lib/format";
import { FeedEvent } from "../hooks/useClusterEvents";
import { EventFeed, repairScopeText, repairText } from "./EventFeed";
import { HashRing } from "./HashRing";
import { Icon } from "./Icon";
import { EmptyState, ErrorBanner, Section, ShardBadge, StatusDot } from "./ui";

export { describeEvent, EventFeed } from "./EventFeed";

/** Ring drawing plus the real key-space share of each shard. */
export function RingPanel({ status, size = 300 }: { status: ClusterStatus; size?: number }) {
  return (
    <div className="ring-panel">
      <HashRing
        size={size}
        perShard={status.virtual_nodes ?? 100}
        shards={status.nodes.map((n) => ({ id: n.shard_id, healthy: n.healthy && !n.draining }))}
        label={`Hash ring with ${status.virtual_nodes ?? 100} virtual nodes per shard`}
      >
        {({ cx, cy }) => (
          <>
            <text x={cx} y={cy - 4} className="ring-big">
              {status.healthy_nodes}/{status.total_nodes}
            </text>
            <text x={cx} y={cy + 16} className="ring-small">
              shards in the ring
            </text>
          </>
        )}
      </HashRing>
      <table className="ring-legend">
        <caption className="visually-hidden">Share of the key space each shard owns as primary</caption>
        <tbody>
          {status.nodes.map((n) => (
            <tr key={n.shard_id}>
              <th scope="row">
                <ShardBadge shardId={n.shard_id} muted={!n.healthy} />
              </th>
              <td className="share-cell">
                <span className="share-bar" aria-hidden>
                  <span style={{ width: `${n.healthy ? n.ring_share_pct : 0}%` }} />
                </span>
              </td>
              <td className="num">{n.healthy ? `${n.ring_share_pct.toFixed(1)}%` : "out"}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <p className="muted small">
        Each tick is one of the {status.virtual_nodes ?? 100} virtual nodes per shard, placed where md5 puts it. A document belongs to the
        first {status.replication_factor} shards found walking clockwise from its id.
      </p>
    </div>
  );
}

function ShardRow({ node, chaosEnabled, onError }: { node: NodeStatus; chaosEnabled: boolean; onError: (m: string) => void }) {
  const [busy, setBusy] = useState<FaultMode | null>(null);
  const [latency, setLatency] = useState(2000);
  const [confirmRemove, setConfirmRemove] = useState(false);
  const [removing, setRemoving] = useState(false);

  async function remove() {
    setRemoving(true);
    try {
      await api.removeNode(node.shard_id);
    } catch (e) {
      onError(e instanceof ApiError ? e.message : String(e));
    } finally {
      setRemoving(false);
      setConfirmRemove(false);
    }
  }

  async function inject(mode: FaultMode) {
    setBusy(mode);
    try {
      await api.setFault(node.shard_id, mode, mode === "slow" ? latency : 0);
    } catch (e) {
      onError(e instanceof ApiError ? e.message : String(e));
    } finally {
      setBusy(null);
    }
  }

  const draining = node.draining || removing;
  const tone = draining ? "warn" : !node.healthy ? "bad" : node.fault.mode === "slow" ? "warn" : "ok";
  const state = draining ? "Draining" : !node.healthy ? "Down" : node.fault.mode === "slow" ? "Slow" : "Healthy";
  const detail =
    !node.healthy && node.down_since
      ? `down ${timeAgo(node.down_since)}`
      : node.fault.mode === "slow"
        ? `+${formatMs(node.fault.latency_ms)} per call (injected)`
        : node.fault.mode === "down"
          ? "unresponsive (injected)"
          : null;

  return (
    <li className={`shard-row${node.healthy ? "" : " is-down"}`}>
      <div className="shard-id">
        <ShardBadge shardId={node.shard_id} />
        <span className="mono muted small" title="gRPC address">
          {node.address}
        </span>
      </div>
      <div className="shard-state">
        <StatusDot tone={tone} label={state} />
        <span>{state}</span>
        {detail && <span className="muted small">{detail}</span>}
      </div>
      <dl className="shard-figures">
        <div>
          <dt>Vectors</dt>
          <dd className="num">{formatCount(node.vector_count)}</dd>
        </div>
        <div>
          <dt>Ring share</dt>
          <dd className="num">{node.healthy ? `${node.ring_share_pct.toFixed(1)}%` : "–"}</dd>
        </div>
      </dl>
      <div className="shard-actions">
        {chaosEnabled &&
          (node.fault.mode === "none" ? (
            <>
              <button type="button" className="button small" disabled={!!busy} onClick={() => inject("down")} title="The shard fails every request; the heartbeat takes it out of the ring">
                <Icon name="pause" size={14} /> Take down
              </button>
              <span className="slow-group">
                <button type="button" className="button small" disabled={!!busy} onClick={() => inject("slow")} title="Adds latency to every request">
                  <Icon name="bolt" size={14} /> Slow
                </button>
                <label className="visually-hidden" htmlFor={`lat-${node.shard_id}`}>
                  Added latency for {node.shard_id} (ms)
                </label>
                <input id={`lat-${node.shard_id}`} type="number" min={0} max={30000} step={250} value={latency} onChange={(e) => setLatency(Number(e.target.value))} />
                <span className="muted small">ms</span>
              </span>
            </>
          ) : (
            <button type="button" className="button small primary" disabled={!!busy} onClick={() => inject("none")}>
              <Icon name="play" size={14} /> Recover
            </button>
          ))}
        {chaosEnabled && (
          <button type="button" className="button small" disabled={!!busy} onClick={() => inject("wipe")} title="Empty this shard's memory, like a crash-restart; repair refills it">
            <Icon name="wipe" size={14} /> Wipe
          </button>
        )}
        {!confirmRemove && (
          <button type="button" className="button small quiet" onClick={() => setConfirmRemove(true)} title="Leave the ring; repair moves this shard's documents to their new owners, then it's unregistered">
            <Icon name="trash" size={14} /> Remove
          </button>
        )}
      </div>
      <AnimatePresence initial={false}>
        {confirmRemove && (
          <motion.div
            className="shard-confirm"
            initial={{ opacity: 0, height: 0 }}
            animate={{ opacity: 1, height: "auto" }}
            exit={{ opacity: 0, height: 0 }}
            transition={{ duration: 0.18 }}
          >
            <span className="small">Move {node.shard_id}'s documents to the other shards and remove it?</span>
            <button type="button" className="button small danger" disabled={removing} onClick={remove}>
              {removing ? "Draining…" : "Drain and remove"}
            </button>
            <button type="button" className="button small quiet" disabled={removing} onClick={() => setConfirmRemove(false)}>
              Cancel
            </button>
          </motion.div>
        )}
      </AnimatePresence>
    </li>
  );
}

/** Registers a new shard at runtime; it joins the ring once reachable and repair moves its share of documents to it. */
function AddShardForm({ onError }: { onError: (m: string) => void }) {
  const [shardId, setShardId] = useState("");
  const [address, setAddress] = useState("localhost:50054");
  const [busy, setBusy] = useState(false);
  const [result, setResult] = useState<string | null>(null);

  async function submit(e: FormEvent) {
    e.preventDefault();
    setBusy(true);
    setResult(null);
    try {
      const r = await api.addNode(shardId.trim(), address.trim());
      setResult(r.healthy ? `${r.shard_id} joined the ring` : `${r.shard_id} registered; it joins the ring once ${r.address} answers`);
      setShardId("");
    } catch (err) {
      onError(err instanceof ApiError ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  }

  return (
    <form className="add-shard" onSubmit={submit} aria-label="Add a shard">
      <label className="field compact">
        <span>Shard id</span>
        <input value={shardId} onChange={(e) => setShardId(e.target.value)} placeholder="shard_3" required pattern="[A-Za-z0-9_.\-]+" />
      </label>
      <label className="field compact">
        <span>gRPC address</span>
        <input value={address} onChange={(e) => setAddress(e.target.value)} placeholder="host:port" required />
      </label>
      <button type="submit" className="button" disabled={busy || !shardId.trim()}>
        <Icon name="plus" size={14} /> {busy ? "Adding…" : "Add shard"}
      </button>
      {result && <span className="muted small" role="status">{result}</span>}
    </form>
  );
}

/** Inline facts about the cluster, shared by the Cluster and Overview pages. */
export function ClusterFacts({ status }: { status: ClusterStatus }) {
  const totalVectors = status.nodes.reduce((sum, n) => sum + n.vector_count, 0);
  const last = status.last_repair;
  const scope = repairScopeText(last);
  return (
    <dl className="facts-strip">
      <div>
        <dt>Shards in the ring</dt>
        <dd className={status.healthy_nodes < status.total_nodes ? "tone-warn-text" : undefined}>
          {status.healthy_nodes} of {status.total_nodes}
        </dd>
      </div>
      <div>
        <dt>Vectors stored</dt>
        <dd>
          {formatCount(totalVectors)} <span className="muted small">with replicas</span>
        </dd>
      </div>
      <div>
        <dt>Copies per document</dt>
        <dd>
          {status.replication_factor}
          {status.write_quorum !== undefined && <span className="muted small"> write needs {status.write_quorum}</span>}
        </dd>
      </div>
      <div>
        <dt>Last repair</dt>
        <dd>
          {last.finished_at ? repairText(last) : "not run yet"}
          {last.finished_at && (
            <span className="muted small">
              {" "}
              {timeAgo(last.finished_at)}
              {scope ? `, ${scope}` : ""}
            </span>
          )}
        </dd>
      </div>
      {status.coordinator_id && (
        <div>
          <dt>Coordinator</dt>
          <dd>
            <span className="mono coordinator-id" title={status.coordinator_id}>
              {status.coordinator_id}
            </span>
            <span className="muted small">
              {" "}
              {status.repair_leader ? "repair leader" : "follower"},{" "}
              {status.state_degraded ? <span className="tone-warn-text">Redis down, retrying</span> : `state in ${status.state_backend ?? "memory"}`}
            </span>
          </dd>
        </div>
      )}
    </dl>
  );
}

export function ClusterView({ status, events }: { status: ClusterStatus | null; events: FeedEvent[] }) {
  const [error, setError] = useState<string | null>(null);
  const [repairing, setRepairing] = useState(false);

  if (!status) {
    return (
      <EmptyState title="Waiting for the coordinator">
        <p>Connecting to the live cluster stream. Start the coordinator on port 8000 if this doesn't clear.</p>
      </EmptyState>
    );
  }

  const last = status.last_repair;

  async function repair() {
    setRepairing(true);
    try {
      await api.repair();
    } catch (e) {
      setError(e instanceof ApiError ? e.message : String(e));
    } finally {
      setRepairing(false);
    }
  }

  return (
    <div className="stack">
      {error && <ErrorBanner message={error} onDismiss={() => setError(null)} />}
      <ClusterFacts status={status} />

      <div className="cluster-grid">
        <Section title="Hash ring">
          <RingPanel status={status} />
        </Section>

        <Section
          title="Shards"
          actions={
            <button type="button" className="button small" onClick={repair} disabled={repairing}>
              <Icon name="repair" size={14} /> {repairing ? "Repairing…" : "Run repair"}
            </button>
          }
        >
          {!status.chaos_enabled && (
            <p className="note">
              Failure controls are off. Start the coordinator and shards with <code>CHAOS_ENABLED=true</code> to take shards down from here.
            </p>
          )}
          <ul className="shard-list">
            {status.nodes.map((n) => (
              <ShardRow key={n.shard_id} node={n} chaosEnabled={status.chaos_enabled} onError={setError} />
            ))}
          </ul>
          <AddShardForm onError={setError} />
          {last.errors && last.errors.length > 0 && (
            <details className="repair-errors">
              <summary>
                {last.errors.length} repair error{last.errors.length === 1 ? "" : "s"}
              </summary>
              <ul>
                {last.errors.map((e, i) => (
                  <li key={i} className="mono small">
                    {e}
                  </li>
                ))}
              </ul>
            </details>
          )}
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
        <EventFeed events={events} limit={8} />
      </Section>
    </div>
  );
}
