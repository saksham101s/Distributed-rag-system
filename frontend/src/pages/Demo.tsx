import { AnimatePresence, motion } from "motion/react";
import { ReactNode, useEffect, useMemo, useRef, useState } from "react";
import { Link } from "react-router";
import { EventFeed } from "../components/EventFeed";
import { HashRing } from "../components/HashRing";
import { Icon } from "../components/Icon";
import { ErrorBanner, ShardBadge, StatusDot } from "../components/ui";
import { useAppData } from "../context/AppData";
import { useChat } from "../context/ChatSession";
import { PageHeader } from "../layout/PageHeader";
import { ApiError, ClusterStatus, IngestResult, RepairSummary, api } from "../lib/api";
import { Turn } from "../lib/chatHistory";
import { formatMs } from "../lib/format";
import { repairText } from "../components/EventFeed";

const SAMPLE_DOCS: { id: string; text: string }[] = [
  {
    id: "demo-consistent-hashing",
    text: "Consistent hashing places each document id on a ring of 32-bit positions. Every shard owns 100 virtual nodes spread around the ring. A document is stored on the first two distinct shards found walking clockwise from its position, so adding or removing a shard only moves the documents next to its virtual nodes.",
  },
  {
    id: "demo-replication",
    text: "Every document is written to two shards. When a shard stops answering heartbeats it leaves the ring, but queries keep working because each of its documents still has a copy on another shard. Writes carry a version number, so an old copy can never overwrite a newer one.",
  },
  {
    id: "demo-scatter-gather",
    text: "A question can't be routed by key, so the coordinator sends it to every live shard in parallel over gRPC. Each shard returns its best vector matches and keyword matches. The coordinator drops stale versions, merges duplicate replicas and fuses the rankings with reciprocal rank fusion.",
  },
  {
    id: "demo-repair",
    text: "Repair compares per-range digests of what each shard holds. When a shard has been down, repair copies the documents it should own back to it from their replicas, and trims the temporary extra copies made while it was away. Only the coordinator holding the leader lease runs repair.",
  },
  {
    id: "demo-durability",
    text: "Each shard appends every acknowledged write to a write-ahead log before applying it, and snapshots its index to disk every 30 seconds. After a crash it loads the snapshot and replays the log, so no acknowledged write is lost.",
  },
];

const FIRST_QUESTION = "How does the cluster decide which shards store a document?";
const SECOND_QUESTION = "What happens to queries while a shard is down?";

type StepId = "check" | "load" | "ask" | "fail" | "ask-degraded" | "recover" | "cleanup";
type RunState = "idle" | "running" | "done" | "error";

interface StepDef {
  id: StepId;
  title: string;
  explain: string;
  action: string;
  needsChaos?: boolean;
}

const STEPS: StepDef[] = [
  {
    id: "check",
    title: "Check the cluster",
    explain: "The coordinator reports every shard's health over a live event stream. The demo needs at least two healthy shards, and failure controls turned on for the later steps.",
    action: "Check",
  },
  {
    id: "load",
    title: "Load sample documents",
    explain: "Five short documents about this system are ingested. Each id is hashed onto the ring and its chunks are written to two shards.",
    action: "Load documents",
  },
  {
    id: "ask",
    title: "Ask a question",
    explain: "The question is embedded once and searched on every live shard in parallel. Duplicate hits from replicas are merged before the answer is written.",
    action: "Ask",
  },
  {
    id: "fail",
    title: "Take a shard down",
    explain: "The shard holding the most sample documents is made unresponsive. Within one heartbeat (about 2 seconds) the coordinator notices and removes it from the ring.",
    action: "Take it down",
    needsChaos: true,
  },
  {
    id: "ask-degraded",
    title: "Ask while it's down",
    explain: "The same kind of question goes only to the shards still in the ring. Documents that lived on the failed shard are answered from their second copy.",
    action: "Ask again",
    needsChaos: true,
  },
  {
    id: "recover",
    title: "Bring it back and repair",
    explain: "The shard rejoins the ring at the next heartbeat. Repair then compares what each shard holds and fixes any copy that is missing or out of date.",
    action: "Recover and repair",
    needsChaos: true,
  },
  {
    id: "cleanup",
    title: "Clean up",
    explain: "Deletes the five sample documents. Anything you added yourself is left alone.",
    action: "Delete sample documents",
  },
];

interface StepRecord {
  state: RunState;
  error?: string;
  data?: any;
  ms?: number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const message = (e: unknown) => (e instanceof ApiError ? e.message : e instanceof Error ? e.message : String(e));

export function DemoPage() {
  const { status, events } = useAppData();
  const chat = useChat();
  const [records, setRecords] = useState<Partial<Record<StepId, StepRecord>>>({});
  const [active, setActive] = useState<StepId>("check");
  const [autoplay, setAutoplay] = useState(false);
  const [startedAt] = useState(() => Date.now() / 1000 - 1);
  const statusRef = useRef<ClusterStatus | null>(status);
  statusRef.current = status;
  const recordsRef = useRef(records);
  recordsRef.current = records;

  const chaos = status?.chaos_enabled ?? false;
  const victim: string | undefined = records.fail?.data?.victim;

  const set = (id: StepId, rec: StepRecord) => setRecords((prev) => ({ ...prev, [id]: rec }));

  async function waitForStatus(pred: (s: ClusterStatus) => boolean, timeoutMs = 15000) {
    const until = Date.now() + timeoutMs;
    while (Date.now() < until) {
      if (statusRef.current && pred(statusRef.current)) return;
      await sleep(200);
    }
    throw new Error("The cluster didn't reach the expected state in time. Check that the coordinator is running.");
  }

  function pickVictim(): string {
    const loaded: IngestResult[] = recordsRef.current.load?.data?.results ?? [];
    const counts = new Map<string, number>();
    for (const r of loaded) for (const s of r.target_shards) counts.set(s, (counts.get(s) ?? 0) + 1);
    const healthy = statusRef.current?.nodes.filter((n) => n.healthy).map((n) => n.shard_id) ?? [];
    return [...healthy].sort((a, b) => (counts.get(b) ?? 0) - (counts.get(a) ?? 0))[0];
  }

  const runners: Record<StepId, () => Promise<any>> = {
    check: async () => {
      await waitForStatus(() => true, 8000);
      const s = statusRef.current!;
      if (s.healthy_nodes < 2) throw new Error(`Only ${s.healthy_nodes} shard is healthy. Start at least two shards.`);
      return { healthy: s.healthy_nodes, total: s.total_nodes, chaos: s.chaos_enabled, rf: s.replication_factor };
    },
    load: async () => {
      const results: IngestResult[] = [];
      for (const d of SAMPLE_DOCS) results.push(await api.ingestText(d.id, d.text));
      return { results };
    },
    ask: async () => {
      const turn = await chat.ask(FIRST_QUESTION, 5, { mode: "hybrid" });
      if (!turn || turn.phase === "error") throw new Error(turn?.error ?? "The question didn't get an answer.");
      return { turn };
    },
    fail: async () => {
      const target = pickVictim();
      if (!target) throw new Error("No healthy shard to take down.");
      const t0 = performance.now();
      await api.setFault(target, "down");
      await waitForStatus((s) => s.nodes.some((n) => n.shard_id === target && !n.healthy));
      const held = (recordsRef.current.load?.data?.results ?? []).filter((r: IngestResult) => r.target_shards.includes(target)).length;
      return { victim: target, detectedMs: performance.now() - t0, held };
    },
    "ask-degraded": async () => {
      const turn = await chat.ask(SECOND_QUESTION, 5, { mode: "hybrid" });
      if (!turn || turn.phase === "error") throw new Error(turn?.error ?? "The question didn't get an answer.");
      const down = recordsRef.current.fail?.data?.victim as string | undefined;
      const loaded: IngestResult[] = recordsRef.current.load?.data?.results ?? [];
      // Documents whose owners include the failed shard: these answers came from their second copy
      const fromReplica = loaded.filter((r) => down && r.target_shards.includes(down)).map((r) => r.doc_id);
      return { turn, victim: down, fromReplica };
    },
    recover: async () => {
      const target = recordsRef.current.fail?.data?.victim ?? statusRef.current?.nodes.find((n) => n.fault.mode !== "none")?.shard_id;
      if (!target) throw new Error("No shard is down. Run the previous step first.");
      const t0 = performance.now();
      await api.setFault(target, "none");
      await waitForStatus((s) => s.nodes.some((n) => n.shard_id === target && n.healthy));
      const rejoinMs = performance.now() - t0;
      const repair = await api.repair();
      return { victim: target, rejoinMs, repair };
    },
    cleanup: async () => {
      let deleted = 0;
      for (const d of SAMPLE_DOCS) {
        try {
          await api.deleteDocument(d.id);
          deleted++;
        } catch {
          // Already gone
        }
      }
      return { deleted };
    },
  };

  async function run(id: StepId) {
    setActive(id);
    set(id, { state: "running" });
    const t0 = performance.now();
    try {
      const data = await runners[id]();
      set(id, { state: "done", data, ms: performance.now() - t0 });
      const next = STEPS[STEPS.findIndex((s) => s.id === id) + 1];
      if (next) setActive(next.id);
      return true;
    } catch (e) {
      set(id, { state: "error", error: message(e) });
      setAutoplay(false);
      return false;
    }
  }

  // Play through: run each remaining step with a pause so the changes are visible
  useEffect(() => {
    if (!autoplay) return;
    let cancelled = false;
    (async () => {
      for (const [i, step] of STEPS.entries()) {
        if (cancelled) return;
        if (step.id === "cleanup") break;
        if (recordsRef.current[step.id]?.state === "done") continue;
        if (step.needsChaos && !statusRef.current?.chaos_enabled) break;
        const ok = await run(step.id);
        if (!ok || cancelled) return;
        if (STEPS[i + 1]?.id !== "cleanup") await sleep(1600); // no pause when autoplay stops next anyway
      }
      if (!cancelled) setAutoplay(false);
    })();
    return () => {
      cancelled = true;
    };
  }, [autoplay]);

  function reset() {
    setRecords({});
    setActive("check");
  }

  const running = Object.values(records).some((r) => r?.state === "running");
  const doneCount = STEPS.filter((s) => records[s.id]?.state === "done").length;
  const demoEvents = useMemo(() => events.filter((e) => e.timestamp >= startedAt), [events, startedAt]);

  return (
    <div className="page">
      <PageHeader
        title="Guided demo"
        description="Seven steps against your live cluster: load documents, ask, take a shard down mid-flight, and watch the cluster answer and repair itself."
        actions={
          <>
            <button type="button" className="button" onClick={reset} disabled={running || !doneCount}>
              <Icon name="reset" size={14} /> Start over
            </button>
            {autoplay ? (
              <button type="button" className="button" onClick={() => setAutoplay(false)}>
                <Icon name="pause" size={14} /> Pause after this step
              </button>
            ) : (
              <button type="button" className="button primary" onClick={() => setAutoplay(true)} disabled={running || !status}>
                <Icon name="play" size={14} /> {doneCount ? "Continue automatically" : "Play all steps"}
              </button>
            )}
          </>
        }
      />

      <div className="demo-layout">
        <ol className="demo-steps" aria-label="Demo steps">
          {STEPS.map((step, i) => {
            const rec = records[step.id];
            const state = rec?.state ?? "idle";
            const blocked = step.needsChaos && status && !chaos;
            const isActive = active === step.id;
            return (
              <li key={step.id} className={`demo-step state-${state}${isActive ? " is-active" : ""}${blocked ? " is-blocked" : ""}`}>
                <button type="button" className="demo-step-head" onClick={() => setActive(step.id)} aria-expanded={isActive}>
                  <span className="step-marker" aria-hidden>
                    {state === "done" ? <Icon name="check" size={14} /> : state === "running" ? <span className="spinner" /> : state === "error" ? <Icon name="alert" size={14} /> : i + 1}
                  </span>
                  <span className="step-title">{step.title}</span>
                  {rec?.ms !== undefined && state === "done" && <span className="muted small">{formatMs(rec.ms)}</span>}
                </button>
                <AnimatePresence initial={false}>
                  {isActive && (
                    <motion.div
                      className="demo-step-body"
                      initial={{ height: 0, opacity: 0 }}
                      animate={{ height: "auto", opacity: 1 }}
                      exit={{ height: 0, opacity: 0 }}
                      transition={{ duration: 0.22, ease: [0.2, 0.8, 0.2, 1] }}
                    >
                      <div className="demo-step-inner">
                        <p>{step.explain}</p>
                        {blocked ? (
                          <p className="note">
                            This step needs failure controls. Restart the coordinator and shards with <code>CHAOS_ENABLED=true</code>, for
                            example <code>CHAOS_ENABLED=true docker compose up</code>.
                          </p>
                        ) : (
                          <div className="demo-step-actions">
                            <button type="button" className="button primary" onClick={() => void run(step.id)} disabled={running || !status}>
                              {state === "running" ? (
                                <>
                                  <span className="spinner" aria-hidden /> Working
                                </>
                              ) : (
                                <>
                                  <Icon name="play" size={14} /> {state === "done" ? "Run again" : step.action}
                                </>
                              )}
                            </button>
                          </div>
                        )}
                        {rec?.state === "error" && <ErrorBanner message={rec.error ?? "Step failed"} />}
                        {rec?.state === "done" && <StepResult id={step.id} data={rec.data} />}
                      </div>
                    </motion.div>
                  )}
                </AnimatePresence>
              </li>
            );
          })}
        </ol>

        <aside className="demo-live" aria-label="Live cluster">
          <div className="panel">
            <header className="panel-header">
              <div>
                <h2>Live cluster</h2>
                <p className="panel-description">Updates as each step runs</p>
              </div>
            </header>
            {status ? (
              <>
                <div className="demo-ring">
                  <HashRing
                    size={240}
                    perShard={status.virtual_nodes ?? 100}
                    shards={status.nodes.map((n) => ({ id: n.shard_id, healthy: n.healthy }))}
                    label="Hash ring, live"
                  >
                    {({ cx, cy }) => (
                      <>
                        <text x={cx} y={cy - 2} className="ring-big">
                          {status.healthy_nodes}/{status.total_nodes}
                        </text>
                        <text x={cx} y={cy + 16} className="ring-small">
                          in the ring
                        </text>
                      </>
                    )}
                  </HashRing>
                </div>
                <ul className="demo-shards">
                  {status.nodes.map((n) => (
                    <li key={n.shard_id} className={n.shard_id === victim ? "is-victim" : undefined}>
                      <ShardBadge shardId={n.shard_id} muted={!n.healthy} />
                      <StatusDot tone={n.healthy ? "ok" : "bad"} label={n.healthy ? "Healthy" : "Down"} />
                      <span className="small">{n.healthy ? "in the ring" : "out of the ring"}</span>
                      <span className="num small muted">{n.vector_count} vectors</span>
                    </li>
                  ))}
                </ul>
              </>
            ) : (
              <p className="progress-line">
                <span className="spinner" aria-hidden /> Connecting to the coordinator
              </p>
            )}
          </div>
          <div className="panel">
            <header className="panel-header">
              <div>
                <h2>What the cluster reported</h2>
              </div>
            </header>
            <EventFeed events={demoEvents} limit={8} compact empty="Events from this demo appear here as you run the steps." />
          </div>
        </aside>
      </div>
    </div>
  );
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <dt>{label}</dt>
      <dd>{children}</dd>
    </div>
  );
}

function TurnSummary({ turn, victim, fromReplica = [] }: { turn: Turn; victim?: string; fromReplica?: string[] }) {
  const t = turn.telemetry;
  const answer = turn.answer.length > 360 ? `${turn.answer.slice(0, 360).trimEnd()}…` : turn.answer;
  return (
    <div className="demo-result">
      <p className="demo-quote">
        <span className="muted small">Q</span> {turn.query}
      </p>
      <p className="demo-answer">{answer}</p>
      {t && (
        <dl className="facts-strip compact">
          <Fact label="Shards searched">
            {t.shards_successful} of {t.shards_registered ?? t.shards_queried}
          </Fact>
          <Fact label="Hits merged">
            {t.candidates_retrieved} to {t.unique_results}
          </Fact>
          <Fact label="Search time">{formatMs(t.total_scatter_latency_ms)}</Fact>
          {turn.totalMs !== undefined && <Fact label="Total">{formatMs(turn.totalMs)}</Fact>}
        </dl>
      )}
      {turn.sources.length > 0 && (
        <ul className="demo-sources">
          {turn.sources.slice(0, 4).map((s) => (
            <li key={s.chunk_id}>
              <span className="mono small">{s.doc_id}</span>
              <span className="small muted">served by</span>
              <ShardBadge shardId={s.shard_id} />
              {victim && fromReplica.includes(s.doc_id) && <span className="small tone-warn-text">second copy, {victim} is down</span>}
            </li>
          ))}
        </ul>
      )}
      <Link to="/app/ask" className="text-link small">
        See the full answer and sources in Ask
      </Link>
    </div>
  );
}

function StepResult({ id, data }: { id: StepId; data: any }) {
  switch (id) {
    case "check":
      return (
        <dl className="facts-strip compact">
          <Fact label="Healthy shards">
            {data.healthy} of {data.total}
          </Fact>
          <Fact label="Copies per document">{data.rf}</Fact>
          <Fact label="Failure controls">{data.chaos ? "On" : "Off"}</Fact>
        </dl>
      );
    case "load":
      return (
        <div className="table-wrap">
          <table className="data-table">
            <caption className="visually-hidden">Where each sample document was stored</caption>
            <thead>
              <tr>
                <th scope="col">Document</th>
                <th scope="col" className="num">Chunks</th>
                <th scope="col">Stored on</th>
              </tr>
            </thead>
            <tbody>
              {(data.results as IngestResult[]).map((r) => (
                <tr key={r.doc_id}>
                  <td className="mono small">{r.doc_id}</td>
                  <td className="num">{r.chunks_created}</td>
                  <td>
                    <span className="badge-row">
                      {r.target_shards.map((s) => (
                        <ShardBadge key={s} shardId={s} />
                      ))}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
    case "ask":
      return <TurnSummary turn={data.turn} />;
    case "fail":
      return (
        <p className="demo-result-line">
          <ShardBadge shardId={data.victim} /> left the ring {formatMs(data.detectedMs)} after it stopped answering. It held {data.held} of the 5
          sample documents; each of them has a second copy elsewhere.
        </p>
      );
    case "ask-degraded":
      return <TurnSummary turn={data.turn} victim={data.victim} fromReplica={data.fromReplica} />;
    case "recover": {
      const r = data.repair as RepairSummary;
      return (
        <p className="demo-result-line">
          <ShardBadge shardId={data.victim} /> rejoined after {formatMs(data.rejoinMs)}. Repair: {repairText(r)}, {r.documents_seen} documents
          checked in {formatMs(r.duration_ms)}.
        </p>
      );
    }
    case "cleanup":
      return <p className="demo-result-line">Deleted {data.deleted} sample documents.</p>;
  }
}
