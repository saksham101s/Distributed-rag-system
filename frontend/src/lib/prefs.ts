// Browser-local preferences: theme and the Ask defaults. Kept in localStorage; a change notifies open views.
import type { RetrievalMode } from "./api";

export type Theme = "system" | "light" | "dark";

export interface Prefs {
  theme: Theme;
  mode: RetrievalMode;
  topK: number;
}

const KEY = "rag.prefs.v1";
export const PREFS_EVENT = "rag:prefs";
export const DEFAULT_PREFS: Prefs = { theme: "system", mode: "hybrid", topK: 5 };

export function loadPrefs(): Prefs {
  try {
    const raw = JSON.parse(localStorage.getItem(KEY) ?? "{}");
    return {
      theme: ["system", "light", "dark"].includes(raw.theme) ? raw.theme : DEFAULT_PREFS.theme,
      mode: raw.mode === "vector" ? "vector" : "hybrid",
      topK: [3, 5, 8, 10, 20].includes(raw.topK) ? raw.topK : DEFAULT_PREFS.topK,
    };
  } catch {
    return DEFAULT_PREFS;
  }
}

export function savePrefs(patch: Partial<Prefs>): Prefs {
  const next = { ...loadPrefs(), ...patch };
  try {
    localStorage.setItem(KEY, JSON.stringify(next));
  } catch {
    // Storage unavailable: the choice lasts for this page only
  }
  applyTheme(next.theme);
  window.dispatchEvent(new Event(PREFS_EVENT));
  return next;
}

/** Sets data-theme on <html>; "system" removes it so the prefers-color-scheme tokens apply. */
export function applyTheme(theme: Theme) {
  const root = document.documentElement;
  if (theme === "system") root.removeAttribute("data-theme");
  else root.setAttribute("data-theme", theme);
}
