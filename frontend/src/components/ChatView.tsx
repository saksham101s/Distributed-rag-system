import { AnimatePresence, motion } from "motion/react";
import { FormEvent, KeyboardEvent, useEffect, useRef, useState } from "react";
import { Link } from "react-router";
import { useChat } from "../context/ChatSession";
import { RetrievalMode } from "../lib/api";
import { loadPrefs, savePrefs } from "../lib/prefs";
import { AnswerText, SourceCard, TelemetryStrip, citedSources } from "./AnswerParts";
import { Icon } from "./Icon";
import { ErrorBanner } from "./ui";

const SUGGESTIONS = [
  "How does consistent hashing place documents on shards?",
  "What happens to queries when a shard goes down?",
  "How does scatter-gather merge results?",
];

export function ChatView({ hasDocuments }: { hasDocuments: boolean | null }) {
  const { turns, busy, ask: send, stop, clear } = useChat();
  const prefs = loadPrefs();
  const [draft, setDraft] = useState("");
  const [topK, setTopK] = useState(prefs.topK);
  const [mode, setMode] = useState<RetrievalMode>(prefs.mode);
  const [highlight, setHighlight] = useState<{ turn: number; source: number } | null>(null);
  const endRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLTextAreaElement>(null);

  useEffect(() => {
    endRef.current?.scrollIntoView({ block: "end", behavior: "smooth" });
  }, [turns.length, turns[turns.length - 1]?.phase]);

  function ask(query: string) {
    if (!query.trim() || busy) return;
    setDraft("");
    void send(query, topK, { mode });
  }

  function onSubmit(e: FormEvent) {
    e.preventDefault();
    ask(draft);
  }

  function onKeyDown(e: KeyboardEvent<HTMLTextAreaElement>) {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      ask(draft);
    }
  }

  function cite(turnId: number, n: number) {
    setHighlight({ turn: turnId, source: n });
    document.getElementById(`source-${turnId}-${n}`)?.scrollIntoView({ block: "nearest", behavior: "smooth" });
  }

  return (
    <div className="chat">
      <div className="chat-scroll">
        {turns.length === 0 ? (
          <div className="chat-empty">
            <h2>Ask the cluster</h2>
            <p>
              Your question is embedded once, searched on every live shard in parallel, and the merged top chunks go to the language
              model. The answer streams in with numbered citations you can click.
            </p>
            {hasDocuments === false ? (
              <p className="note">
                There are no documents to search yet. <Link to="/app/documents">Add documents</Link> or run{" "}
                <code>python scripts/seed_documents.py</code>.
              </p>
            ) : (
              <ul className="suggestions" aria-label="Example questions">
                {SUGGESTIONS.map((s) => (
                  <li key={s}>
                    <button type="button" className="suggestion" onClick={() => ask(s)}>
                      <Icon name="chevron" size={14} />
                      {s}
                    </button>
                  </li>
                ))}
              </ul>
            )}
          </div>
        ) : (
          <>
            <div className="chat-toolbar">
              <span className="muted small">
                {turns.length === 1 ? "1 question" : `${turns.length} questions`}, saved in this browser
              </span>
              <button
                type="button"
                className="button small quiet"
                onClick={() => {
                  clear();
                  setHighlight(null);
                }}
                disabled={busy}
              >
                Clear conversation
              </button>
            </div>
            <ol className="turns">
              <AnimatePresence initial={false}>
                {turns.map((t) => (
                  <motion.li
                    key={t.id}
                    className="turn"
                    initial={{ opacity: 0, y: 6 }}
                    animate={{ opacity: 1, y: 0 }}
                    exit={{ opacity: 0 }}
                    transition={{ duration: 0.2 }}
                  >
                    <p className="question">{t.query}</p>
                    <article className="answer" aria-busy={t.phase === "retrieving" || t.phase === "generating"}>
                      {t.phase === "retrieving" && (
                        <p className="progress-line">
                          <span className="spinner" aria-hidden /> Searching shards
                        </p>
                      )}
                      {t.resets > 0 && t.phase !== "error" && (
                        <p className="muted small">The model stopped part-way, so the answer restarted with the fallback generator.</p>
                      )}
                      {t.answer && (
                        <div aria-live={t.phase === "generating" ? "polite" : undefined}>
                          <AnswerText text={t.answer} onCite={(n) => cite(t.id, n)} />
                          {t.phase === "generating" && <span className="caret" aria-hidden />}
                        </div>
                      )}
                      {t.phase === "stopped" && <p className="muted small">Stopped.</p>}
                      {t.phase === "error" && <ErrorBanner message={t.error ?? "Query failed"} />}

                      {t.telemetry && <TelemetryStrip telemetry={t.telemetry} totalMs={t.totalMs} provider={t.provider} cached={t.cached} />}
                      {t.sources.length > 0 && (
                        <div className="sources">
                          <h3>Sources</h3>
                          <ol className="source-list">
                            {t.sources.map((s, i) => (
                              <SourceCard
                                key={s.chunk_id}
                                cited={citedSources(t.answer).has(i + 1)}
                                anchorId={`source-${t.id}-${i + 1}`}
                                source={s}
                                rank={i + 1}
                                highlighted={highlight?.turn === t.id && highlight.source === i + 1}
                              />
                            ))}
                          </ol>
                        </div>
                      )}
                      {t.phase !== "retrieving" && t.telemetry && t.sources.length === 0 && (
                        <p className="muted small">No chunks matched, so the answer above has no retrieved context.</p>
                      )}
                    </article>
                  </motion.li>
                ))}
              </AnimatePresence>
            </ol>
          </>
        )}
        <div ref={endRef} />
      </div>

      <form className="composer" onSubmit={onSubmit} onClick={(e) => e.target === e.currentTarget && inputRef.current?.focus()}>
        <label htmlFor="question" className="visually-hidden">
          Question
        </label>
        <textarea
          ref={inputRef}
          id="question"
          value={draft}
          onChange={(e) => setDraft(e.target.value)}
          onKeyDown={onKeyDown}
          placeholder="Ask a question about your documents"
          rows={2}
        />
        <div className="composer-actions">
          <div className="segmented" role="radiogroup" aria-label="Search mode">
            {(["hybrid", "vector"] as RetrievalMode[]).map((m) => (
              <button
                key={m}
                type="button"
                role="radio"
                aria-checked={mode === m}
                title={m === "hybrid" ? "Vector + BM25 keyword search, fused by rank" : "Embeddings only"}
                onClick={() => {
                  setMode(m);
                  savePrefs({ mode: m });
                }}
              >
                {m === "hybrid" ? "Hybrid" : "Vector"}
              </button>
            ))}
          </div>
          <label className="inline-field">
            <span>Top-k</span>
            <select
              value={topK}
              onChange={(e) => {
                setTopK(Number(e.target.value));
                savePrefs({ topK: Number(e.target.value) });
              }}
            >
              {[3, 5, 8, 10, 20].map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
          </label>
          <span className="composer-hint muted small">Enter to send, Shift+Enter for a new line</span>
          {busy ? (
            <button type="button" className="button" onClick={stop}>
              <Icon name="stop" /> Stop
            </button>
          ) : (
            <button type="submit" className="button primary" disabled={!draft.trim()}>
              <Icon name="send" /> Ask
            </button>
          )}
        </div>
      </form>
    </div>
  );
}
