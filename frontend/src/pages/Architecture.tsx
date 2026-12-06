import { Link } from "react-router";
import { ArchitectureDiagram } from "../components/ArchitectureDiagram";
import { FaultTable, QualityTable } from "../components/Results";
import { Section } from "../components/ui";
import { PageHeader } from "../layout/PageHeader";

const FLOWS: { title: string; steps: string[] }[] = [
  {
    title: "Writing a document",
    steps: [
      "The coordinator splits the text into sentence-aware chunks and embeds them.",
      "The document id is hashed onto the ring. The next two shards clockwise own it.",
      "Both owners write the chunks to their write-ahead log, then to FAISS and BM25. A version from a shared counter means an older copy can never overwrite a newer one.",
      "The write succeeds once the write quorum has acknowledged. A missed replica is filled in later by repair.",
    ],
  },
  {
    title: "Answering a question",
    steps: [
      "The question is embedded once.",
      "It goes to every live shard in parallel, because a meaning-based search can't be routed by key.",
      "Each shard returns its best vector hits and, in hybrid mode, its best keyword hits.",
      "The coordinator drops stale versions, merges replicas, fuses the two rankings and optionally re-ranks.",
      "The language model writes the answer from the top chunks and cites them by number.",
    ],
  },
  {
    title: "Surviving a failure",
    steps: [
      "A heartbeat every 2 seconds notices a shard that stops answering and takes it out of the ring.",
      "Queries keep working: every document has a second copy on another shard.",
      "Repair copies under-replicated documents to their new owners.",
      "When the shard returns, it replays its log, rejoins the ring, and repair moves its share back and trims the temporary copies.",
    ],
  },
];

export function ArchitecturePage() {
  return (
    <div className="page">
      <PageHeader
        title="Architecture"
        description={
          <>
            How the pieces fit together. To see it happen on your cluster, run the <Link to="/app/demo">guided demo</Link>.
          </>
        }
      />
      <div className="stack">
        <Section title="Components">
          <ArchitectureDiagram />
        </Section>
        <div className="flow-grid">
          {FLOWS.map((f) => (
            <Section key={f.title} title={f.title}>
              <ol className="flow-steps">
                {f.steps.map((s) => (
                  <li key={s}>{s}</li>
                ))}
              </ol>
            </Section>
          ))}
        </div>
        <Section title="Measured results" description="One laptop CPU, no GPU. Raw numbers are in evaluation/results/ in the repository.">
          <div className="stack">
            <QualityTable />
            <FaultTable />
          </div>
        </Section>
      </div>
    </div>
  );
}
