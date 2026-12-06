// App-wide data: the API key / sign-in state, the one cluster event stream, and the document count.
import { ReactNode, createContext, useCallback, useContext, useEffect, useMemo, useState } from "react";
import { ClusterFeed, useClusterEvents } from "../hooks/useClusterEvents";
import { api } from "../lib/api";
import { AUTH_REQUIRED_EVENT, getApiKey, setApiKey } from "../lib/auth";
import { ShardsContext } from "../components/ui";

export interface AppData extends ClusterFeed {
  apiKey: string;
  needsAuth: boolean;
  docCount: number | null;
  setDocCount: (n: number) => void;
  signIn: (key: string) => void;
  signOut: () => void;
}

const AppDataContext = createContext<AppData | null>(null);

export function useAppData(): AppData {
  const ctx = useContext(AppDataContext);
  if (!ctx) throw new Error("useAppData outside AppDataProvider");
  return ctx;
}

/** One-line cluster health for headers and the sidebar. */
export function useHealth(): { tone: "ok" | "warn" | "neutral"; text: string } {
  const { status, connected } = useAppData();
  if (!connected) return { tone: "neutral", text: "Reconnecting" };
  if (!status) return { tone: "neutral", text: "Connecting" };
  const down = status.total_nodes - status.healthy_nodes;
  if (down) return { tone: "warn", text: `${down} of ${status.total_nodes} shards down` };
  return { tone: "ok", text: `${status.total_nodes} shards healthy` };
}

export function AppDataProvider({ children }: { children: ReactNode }) {
  const [apiKey, setKeyState] = useState(getApiKey);
  const [needsAuth, setNeedsAuth] = useState(false);
  const [docCount, setDocCount] = useState<number | null>(null);
  const feed = useClusterEvents(apiKey);

  useEffect(() => {
    const onAuth = () => setNeedsAuth(true);
    window.addEventListener(AUTH_REQUIRED_EVENT, onAuth);
    return () => window.removeEventListener(AUTH_REQUIRED_EVENT, onAuth);
  }, []);

  useEffect(() => {
    api.documents().then((r) => setDocCount(r.total), () => {});
  }, [feed.catalogVersion, apiKey]);

  const signIn = useCallback((key: string) => {
    setKeyState(key);
    setNeedsAuth(false);
  }, []);

  const signOut = useCallback(() => {
    setApiKey("");
    setKeyState("");
    setNeedsAuth(true);
  }, []);

  const shardIds = useMemo(() => feed.status?.nodes.map((n) => n.shard_id) ?? [], [feed.status]);
  const value = useMemo<AppData>(
    () => ({ ...feed, apiKey, needsAuth, docCount, setDocCount, signIn, signOut }),
    [feed, apiKey, needsAuth, docCount, signIn, signOut],
  );

  return (
    <AppDataContext.Provider value={value}>
      <ShardsContext.Provider value={shardIds}>{children}</ShardsContext.Provider>
    </AppDataContext.Provider>
  );
}
