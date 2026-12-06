// The Ask conversation lives above the routes, so an answer keeps streaming while you look at another page.
import { ReactNode, createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { QueryOptions, streamQuery } from "../lib/api";
import { Turn, loadTurns, saveTurns } from "../lib/chatHistory";

export interface ChatSession {
  turns: Turn[];
  busy: boolean;
  ask: (query: string, topK: number, options?: QueryOptions) => Promise<Turn | undefined>;
  stop: () => void;
  clear: () => void;
}

const ChatContext = createContext<ChatSession | null>(null);

export function useChat(): ChatSession {
  const ctx = useContext(ChatContext);
  if (!ctx) throw new Error("useChat outside ChatProvider");
  return ctx;
}

export function ChatProvider({ children }: { children: ReactNode }) {
  const [turns, setTurns] = useState<Turn[]>(loadTurns);
  const abortRef = useRef<AbortController | null>(null);
  const nextId = useRef(turns.reduce((m, t) => Math.max(m, t.id), 0) + 1);
  const latest = useRef(turns);
  latest.current = turns;
  const busy = turns.some((t) => t.phase === "retrieving" || t.phase === "generating");

  // Save when a turn starts or finishes, not on every streamed token
  useEffect(() => {
    saveTurns(turns);
  }, [turns.length, busy]);

  useEffect(() => () => abortRef.current?.abort(), []);

  const update = (id: number, patch: (t: Turn) => Partial<Turn>) =>
    setTurns((prev) => prev.map((t) => (t.id === id ? { ...t, ...patch(t) } : t)));

  const ask = useCallback(async (query: string, topK: number, options: QueryOptions = {}) => {
    const q = query.trim();
    if (!q || latest.current.some((t) => t.phase === "retrieving" || t.phase === "generating")) return;
    const id = nextId.current++;
    setTurns((prev) => [
      ...prev,
      { id, query: q, answer: "", sources: [], telemetry: null, cached: false, phase: "retrieving", resets: 0 },
    ]);
    const controller = new AbortController();
    abortRef.current = controller;
    let final: Turn | undefined;
    await streamQuery(
      q,
      topK,
      {
        onRetrieval: ({ sources, telemetry, cached }) => update(id, () => ({ sources, telemetry, cached, phase: "generating" })),
        onToken: (text) => update(id, (t) => ({ answer: t.answer + text })),
        onReset: () => update(id, (t) => ({ answer: "", resets: t.resets + 1 })),
        onDone: ({ provider_used, latency_ms, cached }) =>
          update(id, () => ({ provider: provider_used, totalMs: latency_ms, cached, phase: "done" })),
        onError: (message) => update(id, () => ({ phase: "error", error: message })),
      },
      controller.signal,
      options,
    );
    if (controller.signal.aborted) update(id, (t) => (t.phase === "done" ? {} : { phase: "stopped" }));
    // Let React flush the last update, then hand the finished turn back (the demo reads its telemetry)
    await new Promise((r) => setTimeout(r, 0));
    final = latest.current.find((t) => t.id === id);
    return final;
  }, []);

  const stop = useCallback(() => abortRef.current?.abort(), []);
  const clear = useCallback(() => setTurns([]), []);

  const value = useMemo(() => ({ turns, busy, ask, stop, clear }), [turns, busy, ask, stop, clear]);
  return <ChatContext.Provider value={value}>{children}</ChatContext.Provider>;
}
