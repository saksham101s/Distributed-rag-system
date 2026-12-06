import { AnimatePresence, motion } from "motion/react";
import { useEffect, useState } from "react";
import { useLocation, useOutlet } from "react-router";
import { useAppData, useHealth } from "../context/AppData";
import { Icon } from "../components/Icon";
import { SignIn } from "../components/SignIn";
import { StatusDot } from "../components/ui";
import { Brand } from "./Brand";
import { Sidebar } from "./Sidebar";

/** Keeps the outgoing page rendered while it animates out (useOutlet would already return the new page). */
function FrozenOutlet() {
  const outlet = useOutlet();
  const [frozen] = useState(outlet);
  return frozen;
}

export function AppShell() {
  const { needsAuth, signIn } = useAppData();
  const health = useHealth();
  const location = useLocation();
  const [drawer, setDrawer] = useState(false);

  useEffect(() => setDrawer(false), [location.pathname]);
  useEffect(() => {
    if (!drawer) return;
    const onKey = (e: KeyboardEvent) => e.key === "Escape" && setDrawer(false);
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [drawer]);

  if (needsAuth) return <SignIn onSignedIn={signIn} />;

  return (
    <div className="shell">
      <a href="#main" className="skip-link">
        Skip to content
      </a>
      <div className="shell-sidebar">
        <Sidebar />
      </div>

      <header className="mobile-bar">
        <button type="button" className="icon-button" onClick={() => setDrawer(true)} aria-label="Open navigation" aria-expanded={drawer}>
          <Icon name="menu" size={18} />
        </button>
        <Brand />
        <StatusDot tone={health.tone} label={health.text} />
      </header>

      <AnimatePresence>
        {drawer && (
          <>
            <motion.div
              className="drawer-scrim"
              onClick={() => setDrawer(false)}
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
            />
            <motion.div
              className="mobile-drawer"
              role="dialog"
              aria-modal="true"
              aria-label="Navigation"
              initial={{ x: "-100%" }}
              animate={{ x: 0 }}
              exit={{ x: "-100%" }}
              transition={{ type: "tween", duration: 0.22, ease: [0.2, 0.8, 0.2, 1] }}
            >
              <Sidebar onNavigate={() => setDrawer(false)} />
            </motion.div>
          </>
        )}
      </AnimatePresence>

      <main id="main" className="shell-main" tabIndex={-1}>
        <AnimatePresence mode="wait" initial={false}>
          <motion.div
            key={location.pathname}
            className="route"
            initial={{ opacity: 0, y: 4 }}
            animate={{ opacity: 1, y: 0, transition: { duration: 0.18, ease: [0.2, 0.8, 0.2, 1] } }}
            exit={{ opacity: 0, transition: { duration: 0.1 } }}
          >
            <FrozenOutlet />
          </motion.div>
        </AnimatePresence>
      </main>
    </div>
  );
}
