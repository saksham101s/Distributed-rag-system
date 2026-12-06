import { MotionConfig } from "motion/react";
import { useEffect } from "react";
import { Navigate, Route, Routes, useLocation, useNavigate } from "react-router";
import { AppDataProvider } from "./context/AppData";
import { ChatProvider } from "./context/ChatSession";
import { AppShell } from "./layout/AppShell";
import { ActivityPage } from "./pages/Activity";
import { ArchitecturePage } from "./pages/Architecture";
import { AskPage } from "./pages/Ask";
import { ClusterPage } from "./pages/Cluster";
import { DemoPage } from "./pages/Demo";
import { DocumentsPage } from "./pages/Documents";
import { OverviewPage } from "./pages/Overview";
import { SettingsPage } from "./pages/Settings";
import { WelcomePage } from "./pages/Welcome";

const LEGACY_TABS: Record<string, string> = { "#/ask": "ask", "#/documents": "documents", "#/cluster": "cluster" };

/** Old #/ask style links (the previous UI) land on the matching page. */
function LegacyHashRedirect() {
  const location = useLocation();
  const navigate = useNavigate();
  useEffect(() => {
    const page = LEGACY_TABS[location.hash];
    if (page) navigate(`/app/${page}`, { replace: true });
  }, [location.hash, navigate]);
  return null;
}

export function AppRoutes() {
  return (
    <Routes>
      <Route path="/" element={<WelcomePage />} />
      <Route path="/app" element={<AppShell />}>
        <Route index element={<Navigate to="overview" replace />} />
        <Route path="overview" element={<OverviewPage />} />
        <Route path="documents" element={<DocumentsPage />} />
        <Route path="ask" element={<AskPage />} />
        <Route path="cluster" element={<ClusterPage />} />
        <Route path="demo" element={<DemoPage />} />
        <Route path="architecture" element={<ArchitecturePage />} />
        <Route path="activity" element={<ActivityPage />} />
        <Route path="settings" element={<SettingsPage />} />
        <Route path="*" element={<Navigate to="overview" replace />} />
      </Route>
      <Route path="*" element={<Navigate to="/" replace />} />
    </Routes>
  );
}

export function App() {
  return (
    <MotionConfig reducedMotion="user">
      <AppDataProvider>
        <ChatProvider>
          <LegacyHashRedirect />
          <AppRoutes />
        </ChatProvider>
      </AppDataProvider>
    </MotionConfig>
  );
}
