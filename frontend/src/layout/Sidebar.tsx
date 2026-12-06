import { motion } from "motion/react";
import { NavLink } from "react-router";
import { useAppData, useHealth } from "../context/AppData";
import { useChat } from "../context/ChatSession";
import { Icon, IconName } from "../components/Icon";
import { StatusDot } from "../components/ui";
import { formatCount } from "../lib/format";
import { Brand } from "./Brand";

interface NavItem {
  to: string;
  label: string;
  icon: IconName;
}

// Workflow order: look at the cluster, add documents, ask, then operate the shards
const GROUPS: { label: string; items: NavItem[] }[] = [
  {
    label: "Workspace",
    items: [
      { to: "overview", label: "Overview", icon: "overview" },
      { to: "documents", label: "Documents", icon: "docs" },
      { to: "ask", label: "Ask", icon: "chat" },
      { to: "cluster", label: "Cluster", icon: "cluster" },
    ],
  },
  {
    label: "Learn",
    items: [
      { to: "demo", label: "Guided demo", icon: "demo" },
      { to: "architecture", label: "Architecture", icon: "architecture" },
    ],
  },
  {
    label: "System",
    items: [
      { to: "activity", label: "Activity", icon: "activity" },
      { to: "settings", label: "Settings", icon: "settings" },
    ],
  },
];

export function Sidebar({ onNavigate }: { onNavigate?: () => void }) {
  const { docCount, status, apiKey, signOut } = useAppData();
  const { busy } = useChat();
  const health = useHealth();
  const down = status ? status.total_nodes - status.healthy_nodes : 0;

  function trailing(to: string) {
    if (to === "documents" && docCount !== null) return <span className="nav-count">{formatCount(docCount)}</span>;
    if (to === "ask" && busy) return <span className="nav-live" aria-label="Answer streaming" />;
    if (to === "cluster" && down > 0) return <span className="nav-count tone-warn">{down} down</span>;
    return null;
  }

  return (
    <nav className="sidebar" aria-label="Workspaces">
      <div className="sidebar-brand">
        <Brand />
      </div>
      <div className="sidebar-groups">
        {GROUPS.map((g) => (
          <div key={g.label} className="nav-group">
            <p className="nav-group-label">{g.label}</p>
            <ul>
              {g.items.map((item) => (
                <li key={item.to}>
                  <NavLink to={item.to} className="nav-item" onClick={onNavigate}>
                    {({ isActive }) => (
                      <>
                        {isActive && (
                          <motion.span
                            layoutId="nav-active"
                            className="nav-active"
                            transition={{ type: "spring", stiffness: 520, damping: 42 }}
                          />
                        )}
                        <Icon name={item.icon} />
                        <span className="nav-label">{item.label}</span>
                        {trailing(item.to)}
                      </>
                    )}
                  </NavLink>
                </li>
              ))}
            </ul>
          </div>
        ))}
      </div>
      <div className="sidebar-foot">
        <div className="sidebar-health" aria-live="polite">
          <StatusDot tone={health.tone} label={health.text} />
          <span>{health.text}</span>
        </div>
        {status?.coordinator_id && (
          <p className="sidebar-meta" title={status.coordinator_id}>
            Coordinator <span className="mono">{status.coordinator_id}</span>
          </p>
        )}
        <div className="sidebar-actions">
          <NavLink to="/" className="nav-item subtle" onClick={onNavigate}>
            <Icon name="back" />
            <span className="nav-label">Welcome page</span>
          </NavLink>
          {apiKey && (
            <button type="button" className="nav-item subtle" onClick={signOut}>
              <Icon name="logout" />
              <span className="nav-label">Sign out</span>
            </button>
          )}
        </div>
      </div>
    </nav>
  );
}
