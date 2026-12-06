import { useState } from "react";
import { Link } from "react-router";
import { ArchitectureDiagram } from "../components/ArchitectureDiagram";
import { Icon } from "../components/Icon";
import { FaultTable, QualityTable } from "../components/Results";
import { RingScene } from "../components/RingScene";
import { StatusDot } from "../components/ui";
import { useAppData } from "../context/AppData";
import { BrandMark } from "../layout/Brand";
import { plural } from "../lib/format";

const REPO = "https://github.com/saksham101s/Distributed-rag-system";

const QUERY_PATH: { title: string; text: string }[] = [
  { title: "Embed", text: "The question becomes a 384-number vector, once, on the coordinator." },
  { title: "Scatter", text: "It goes to every live shard over gRPC at the same time." },
  { title: "Search", text: "Each shard returns its best vector matches and keyword (BM25) matches." },
  { title: "Merge", text: "Stale versions are dropped, replicas de-duplicated, rankings fused." },
  { title: "Answer", text: "The model writes from the top chunks and cites each one by number." },
];

function CopyBlock({ code }: { code: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <div className="code-block">
      <pre>
        <code>{code}</code>
      </pre>
      <button
        type="button"
        className="button small quiet"
        onClick={() => {
          void navigator.clipboard?.writeText(code).then(() => {
            setCopied(true);
            setTimeout(() => setCopied(false), 1600);
          });
        }}
      >
        <Icon name={copied ? "check" : "copy"} size={14} /> {copied ? "Copied" : "Copy"}
      </button>
    </div>
  );
}

function LiveLine() {
  const { status, docCount, connected } = useAppData();
  if (!status || !connected)
    return (
      <p className="live-line">
        <StatusDot tone="neutral" label="Not connected" />
        No coordinator reachable from this page. The console and demo need one running on port 8000.
      </p>
    );
  const down = status.total_nodes - status.healthy_nodes;
  return (
    <p className="live-line">
      <StatusDot tone={down ? "warn" : "ok"} label={down ? "Degraded" : "Healthy"} />
      Your cluster: {status.healthy_nodes} of {plural(status.total_nodes, "shard")} up
      {docCount !== null && `, ${plural(docCount, "document")}`}.
    </p>
  );
}

export function WelcomePage() {
  return (
    <div className="welcome">
      <header className="welcome-nav">
        <Link to="/" className="brand" aria-label="Distributed RAG home">
          <BrandMark />
          <span>Distributed RAG</span>
        </Link>
        <nav aria-label="Sections">
          <a href="#how">How it works</a>
          <a href="#results">Results</a>
          <a href="#architecture">Architecture</a>
          <a href={REPO} target="_blank" rel="noreferrer">
            Source
          </a>
        </nav>
        <Link to="/app/overview" className="button">
          Open the console
        </Link>
      </header>

      <main>
        <section className="hero">
          <div className="hero-copy">
            <h1>A retrieval system that keeps answering when a shard dies.</h1>
            <p className="hero-lede">
              Documents are spread over gRPC shard nodes with a consistent hash ring and kept in two copies. Every question fans out to
              all live shards, the results are fused and cited, and a repair loop restores placement when a node comes back.
            </p>
            <div className="hero-actions">
              <Link to="/app/demo" className="button primary large">
                <Icon name="play" size={16} /> Run the guided demo
              </Link>
              <Link to="/app/overview" className="button large">
                Open the console
              </Link>
            </div>
            <LiveLine />
          </div>
          <div className="hero-visual">
            <RingScene />
          </div>
        </section>

        <section id="how" className="welcome-section">
          <div className="section-intro">
            <h2>What happens to a question</h2>
            <p>A meaning-based search can't be routed to one shard by key, so the coordinator asks all of them and merges the answers.</p>
          </div>
          <ol className="query-path">
            {QUERY_PATH.map((s) => (
              <li key={s.title}>
                <h3>{s.title}</h3>
                <p>{s.text}</p>
              </li>
            ))}
          </ol>
        </section>

        <section id="results" className="welcome-section">
          <div className="section-intro">
            <h2>Measured, not promised</h2>
            <p>
              Numbers from the evaluation harness and the chaos test, run against the real coordinator and three shards on one laptop CPU.
            </p>
          </div>
          <div className="results-grid">
            <QualityTable />
            <FaultTable />
          </div>
        </section>

        <section id="architecture" className="welcome-section">
          <div className="section-intro">
            <h2>The pieces</h2>
            <p>
              One or more FastAPI coordinators, three shard processes, Redis for shared state, and OpenTelemetry, Prometheus and Grafana
              around them.
            </p>
          </div>
          <div className="diagram-frame">
            <ArchitectureDiagram />
          </div>
        </section>

        <section className="welcome-section run-it">
          <div className="section-intro">
            <h2>Run it yourself</h2>
            <p>Starts the coordinator, three shards, Redis, Prometheus, Grafana and Jaeger, with failure controls on for the demo.</p>
          </div>
          <CopyBlock code={"git clone " + REPO + ".git\ncd Distributed-rag-system\nCHAOS_ENABLED=true docker compose up --build"} />
          <div className="hero-actions">
            <Link to="/app/demo" className="button primary">
              <Icon name="play" size={14} /> Run the guided demo
            </Link>
            <Link to="/app/architecture" className="button">
              Read the architecture
            </Link>
          </div>
        </section>
      </main>

      <footer className="welcome-footer">
        <span>Python, FastAPI, gRPC, FAISS, Redis, React. MIT licensed.</span>
        <a href={REPO} target="_blank" rel="noreferrer">
          <Icon name="repo" size={14} /> Source on GitHub
        </a>
      </footer>
    </div>
  );
}
