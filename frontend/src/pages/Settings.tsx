import { useState } from "react";
import { useAppData } from "../context/AppData";
import { useChat } from "../context/ChatSession";
import { Icon, IconName } from "../components/Icon";
import { Section } from "../components/ui";
import { PageHeader } from "../layout/PageHeader";
import { RetrievalMode } from "../lib/api";
import { Theme, loadPrefs, savePrefs } from "../lib/prefs";

const THEMES: { id: Theme; label: string; icon: IconName }[] = [
  { id: "system", label: "Match system", icon: "system" },
  { id: "light", label: "Light", icon: "sun" },
  { id: "dark", label: "Dark", icon: "moon" },
];

export function SettingsPage() {
  const { apiKey, signOut, status } = useAppData();
  const { turns, clear, busy } = useChat();
  const [prefs, setPrefs] = useState(loadPrefs);
  const [cleared, setCleared] = useState(false);

  const update = (patch: Parameters<typeof savePrefs>[0]) => setPrefs(savePrefs(patch));

  return (
    <div className="page">
      <PageHeader title="Settings" description="Preferences are kept in this browser." />
      <div className="stack narrow">
        <Section title="Appearance">
          <div className="segmented" role="radiogroup" aria-label="Theme">
            {THEMES.map((t) => (
              <button key={t.id} type="button" role="radio" aria-checked={prefs.theme === t.id} onClick={() => update({ theme: t.id })}>
                <Icon name={t.icon} size={14} /> {t.label}
              </button>
            ))}
          </div>
        </Section>

        <Section title="Ask defaults" description="Used for new questions. You can still change them next to the question box.">
          <div className="settings-row">
            <span>Search mode</span>
            <div className="segmented" role="radiogroup" aria-label="Default search mode">
              {(["hybrid", "vector"] as RetrievalMode[]).map((m) => (
                <button key={m} type="button" role="radio" aria-checked={prefs.mode === m} onClick={() => update({ mode: m })}>
                  {m === "hybrid" ? "Hybrid (vector + keyword)" : "Vector only"}
                </button>
              ))}
            </div>
          </div>
          <div className="settings-row">
            <label htmlFor="default-topk">Chunks to retrieve</label>
            <select id="default-topk" value={prefs.topK} onChange={(e) => update({ topK: Number(e.target.value) })}>
              {[3, 5, 8, 10, 20].map((k) => (
                <option key={k} value={k}>
                  {k}
                </option>
              ))}
            </select>
          </div>
        </Section>

        <Section title="Conversation">
          <div className="settings-row">
            <span>
              {turns.length ? `${turns.length} saved question${turns.length === 1 ? "" : "s"}` : "No saved questions"}
              {cleared && <span className="muted small"> Cleared.</span>}
            </span>
            <button
              type="button"
              className="button"
              disabled={!turns.length || busy}
              onClick={() => {
                clear();
                setCleared(true);
              }}
            >
              Clear conversation
            </button>
          </div>
        </Section>

        <Section title="Access">
          <div className="settings-row">
            <span>{apiKey ? "Signed in with an API key saved in this browser." : "No API key saved. The coordinator isn't asking for one."}</span>
            {apiKey && (
              <button type="button" className="button" onClick={signOut}>
                <Icon name="logout" size={14} /> Sign out
              </button>
            )}
          </div>
        </Section>

        {status && (
          <Section title="Connection">
            <dl className="kv">
              <dt>Coordinator</dt>
              <dd className="mono">{status.coordinator_id ?? "single coordinator"}</dd>
              <dt>Shared state</dt>
              <dd>{status.state_backend === "redis" ? (status.state_degraded ? "Redis, currently unreachable" : "Redis") : "In memory (not shared)"}</dd>
              <dt>Failure controls</dt>
              <dd>{status.chaos_enabled ? "On (CHAOS_ENABLED=true)" : "Off"}</dd>
              <dt>Ring</dt>
              <dd>
                {status.virtual_nodes ?? 100} virtual nodes per shard, {status.replication_factor} copies per document
              </dd>
            </dl>
          </Section>
        )}
      </div>
    </div>
  );
}
