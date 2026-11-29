import { useSearchParams } from "react-router-dom";
import { useLive } from "../api";
import { ChartPanel } from "../ChartPanel";
import { Empty, PageHeader } from "../components";
import type { Chart } from "../types";

export function Metrics() {
  const { config } = useLive();
  // Kept in the URL so a link to a chart view opens on the same range.
  const [params, setParams] = useSearchParams();
  const asked = params.get("range") ?? "6h";
  const set = (k: string, v: string) => {
    const p = new URLSearchParams(params);
    if (v) p.set(k, v);
    else p.delete(k);
    setParams(p, { replace: true });
  };

  if (!config) return <Empty title="Loading…" />;
  const range = config.ranges.includes(asked) ? asked : "6h";
  if (!config.prometheus)
    return (
      <>
        <PageHeader title="Metrics" />
        <Empty title="No Prometheus configured">
          Start the dashboard with <code>--prometheus-url</code> pointing at the Prometheus that scrapes the manager's <code>/metrics</code>.
        </Empty>
      </>
    );

  const groups = new Map<string, Chart[]>();
  for (const c of config.charts) groups.set(c.group, [...(groups.get(c.group) ?? []), c]);

  return (
    <>
      <PageHeader title="Metrics">
        <div className="segmented" role="group" aria-label="Time range">
          {config.ranges.map((r) => (
            <button key={r} className={r === range ? "active" : ""} onClick={() => set("range", r)} aria-pressed={r === range}>{r}</button>
          ))}
        </div>
      </PageHeader>
      {[...groups].map(([group, charts], i) => (
        <div key={group}>
          <h4 className="section-title" style={i === 0 ? { marginTop: 0 } : undefined}>
            {group}
          </h4>
          <div className="grid-2">
            {/* An odd group's last chart takes the full row rather than leave half of it empty. */}
            {charts.map((c, j) => (
              <div key={c.id} className={charts.length % 2 && j === charts.length - 1 ? "span-all" : undefined}>
                <ChartPanel chart={c} range={range} provider="" />
              </div>
            ))}
          </div>
        </div>
      ))}
    </>
  );
}
