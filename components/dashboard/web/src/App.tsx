import { useState, type ReactNode } from "react";
import { NavLink, Navigate, Route, Routes } from "react-router-dom";
import { REFRESH_OPTIONS, useFreshness, useLive, useNow } from "./api";
import { Select } from "./Select";
import { duration } from "./format";
import {
  IconAlert, IconClusters, IconInstances, IconMetrics, IconMoon, IconOverview, IconPools, IconProviders, IconRefresh, IconSidebar, IconSun, Logo,
} from "./icons";
import { attention } from "./attention";
import { Clusters } from "./pages/Clusters";
import { Instances } from "./pages/Instances";
import { Metrics } from "./pages/Metrics";
import { Overview } from "./pages/Overview";
import { Pools } from "./pages/Pools";
import { Providers } from "./pages/Providers";
import { useTheme } from "./theme";

function Live() {
  const { error, config, refreshMs } = useLive();
  const updatedAt = useFreshness();
  const now = useNow(1000);
  const down = !!error || !updatedAt;
  const since = updatedAt ? duration((now - updatedAt) / 1000) : "";
  const label = !updatedAt ? (error ? "Not connected" : "Connecting…") : error ? "Reconnecting…" : refreshMs === 0 ? "Paused" : "Live";
  const when = !updatedAt ? "" : refreshMs === 0 ? `${since} old` : `updated ${since} ago`;
  const status = when ? `${label} · ${when}` : label;
  return (
    <span className="live" title={config ? `${status} · ${config.prometheus ? "Prometheus connected" : "no Prometheus: live state only"}` : status}>
      <span className={`live-dot ${down ? "down" : ""} ${refreshMs === 0 && !down ? "paused" : ""}`} aria-hidden />
      <span className="live-text"><span className="live-label">{label}</span>{when && <span className="live-when">{when}</span>}</span>
    </span>
  );
}

const refreshLabel = (ms: number) => (ms === 0 ? "Off" : ms < 60_000 ? `${ms / 1000}s` : `${ms / 60_000}m`);

function RefreshPicker() {
  const { refreshMs, setRefreshMs } = useLive();
  const next = REFRESH_OPTIONS[(REFRESH_OPTIONS.indexOf(refreshMs) + 1) % REFRESH_OPTIONS.length];
  return (
    <>
      <div className="refresh-full">
        <Select label="Auto-refresh" icon={<IconRefresh size={12} />} value={String(refreshMs)} onChange={(v) => setRefreshMs(Number(v))}
          options={REFRESH_OPTIONS.map((ms) => ({ value: String(ms), label: ms === 0 ? "Off" : refreshLabel(ms) }))} />
      </div>
      {/* The rail has no room for a menu, so one button steps through the same choices. */}
      <button className="icon-btn refresh-rail" onClick={() => setRefreshMs(next)}
        title={`Auto-refresh: ${refreshMs ? `every ${refreshLabel(refreshMs)}` : "off"}. Click for ${refreshLabel(next)}.`}>
        <IconRefresh size={14} /><span className="rail-tag">{refreshLabel(refreshMs)}</span>
      </button>
    </>
  );
}

function ThemeToggle() {
  const { mode, toggle } = useTheme();
  return (
    <button className="icon-btn theme-btn" onClick={toggle} aria-label={mode === "dark" ? "Switch to light mode" : "Switch to dark mode"}
      title={mode === "dark" ? "Light mode" : "Dark mode"}>
      {mode === "dark" ? <IconSun size={15} /> : <IconMoon size={15} />}
    </button>
  );
}

type NavItem = { to: string; label: string; icon: ReactNode; count?: number; alert?: boolean };

export function App() {
  const { state, error } = useLive();
  // The rail: icons only, for more room on the page. Remembered across reloads.
  const [rail, setRail] = useState(() => localStorage.getItem("nebula-sidebar") === "rail");
  const toggleRail = () =>
    setRail((r) => {
      localStorage.setItem("nebula-sidebar", r ? "full" : "rail");
      return !r;
    });
  const o = state?.overview;
  const issues = state ? attention(state, Date.now()) : [];
  const fleet: NavItem[] = [
    { to: "/", label: "Overview", icon: <IconOverview />, count: issues.length || undefined, alert: issues.length > 0 },
    { to: "/metrics", label: "Metrics", icon: <IconMetrics /> },
  ];
  const resources: NavItem[] = [
    // Waiting Pods are the first phase of an instance, so they count here and turn the badge amber.
    { to: "/instances", label: "Instances", icon: <IconInstances />, count: o && o.instances + o.waiting, alert: (o?.waiting ?? 0) > 0 },
    { to: "/pools", label: "Pools", icon: <IconPools />, count: o?.pools, alert: !!o && o.poolsReady < o.pools },
    { to: "/providers", label: "Providers", icon: <IconProviders />, count: o?.providers, alert: !!o && o.providersReady < o.providers },
    { to: "/clusters", label: "Clusters", icon: <IconClusters />, count: state?.clusters.length },
  ];
  const links = (items: NavItem[]) =>
    items.map((n) => (
      <NavLink key={n.to} to={n.to} end={n.to === "/"} title={rail ? `${n.label}${n.count !== undefined ? ` (${n.count})` : ""}` : undefined}>
        {n.icon}
        <span className="nav-label">{n.label}</span>
        {n.count !== undefined && <span className={`count ${n.alert ? "alert" : ""}`}>{n.count}</span>}
      </NavLink>
    ));

  return (
    <div className={`layout ${rail ? "rail" : ""}`}>
      <aside className="sidebar">
        <div className="brand">
          <Logo />
          <div className="brand-text">
            <div className="brand-name">Nebula</div>
          </div>
          <button className="rail-toggle" onClick={toggleRail} aria-label={rail ? "Expand sidebar" : "Collapse sidebar"}
            title={rail ? "Expand sidebar" : "Collapse sidebar"} aria-pressed={rail}>
            <IconSidebar size={16} />
          </button>
        </div>
        {/* One scroller for both groups: on a narrow screen they become a single swipeable row. */}
        <div className="nav-wrap">
          <div className="nav-section">Observability</div>
          <nav aria-label="Observability">{links(fleet)}</nav>
          <div className="nav-section">Resources</div>
          <nav aria-label="Resources">{links(resources)}</nav>
        </div>
        {/* Status on one line, the two page-wide controls under it. */}
        <div className="sidebar-foot">
          <Live />
          <div className="foot-row">
            <RefreshPicker />
            <ThemeToggle />
          </div>
        </div>
      </aside>
      <main>
        {error && (
          <div className="banner" role="alert">
            <IconAlert />
            <span><strong>Lost connection to the dashboard API.</strong> {error}{state && " Showing the last snapshot."}</span>
          </div>
        )}
        <Routes>
          <Route path="/" element={<Overview />} />
          <Route path="/metrics" element={<Metrics />} />
          <Route path="/instances" element={<Instances />} />
          <Route path="/pools" element={<Pools />} />
          <Route path="/providers" element={<Providers />} />
          <Route path="/clusters" element={<Clusters />} />
          <Route path="/waiting" element={<Navigate to="/instances?phase=Waiting" replace />} />
          <Route path="*" element={<Navigate to="/" replace />} />
        </Routes>
      </main>
    </div>
  );
}
