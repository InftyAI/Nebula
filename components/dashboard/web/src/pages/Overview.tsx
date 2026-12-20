import { useState, type ReactNode } from "react";
import { Link } from "react-router-dom";
import { useLive, useNow } from "../api";
import { ChartPanel } from "../ChartPanel";
import { attention, GROUPS } from "../attention";
import { Card, DataTable, Empty, PageHeader, StatusBadge, ProviderName, SegmentedBar, Status, ToneIcon } from "../components";
import { age, burn, price, usd } from "../format";
import { IconAlert, IconCheck, IconChevron } from "../icons";
import { useTheme } from "../theme";
import { ended } from "../types";

// The Overview: what runs, what is wrong, and the last day of cost and placements. Everything
// else over time is on Metrics.

function Kpi({ label, value, sub, to }: { label: string; value: ReactNode; sub?: ReactNode; to?: string }) {
  const body = (
    <>
      <div className="stat-label">{label}</div>
      <div className="stat-value">{value}</div>
      <div className="stat-sub">{sub}</div>
    </>
  );
  if (!to) return <div className="card stat">{body}</div>;
  return to.startsWith("#") ? <a href={to} className="card stat kpi-link">{body}</a> : <Link to={to} className="card stat kpi-link">{body}</Link>;
}

const TOP = 5;

// FleetList is one compact card of the fleet as it is now: a row per entity, a status on the right.
function FleetList({ title, to, rows }: { title: string; to: string; rows: { key: string; name: ReactNode; meta?: ReactNode; status: ReactNode }[] }) {
  return (
    <Card title={<>{title}<span className="head-count">{rows.length}</span></>} flush
      actions={<Link to={to} className="card-action">View all <IconChevron size={12} /></Link>}>
      {rows.length === 0 ? <div className="faint small" style={{ padding: "4px 18px 14px" }}>None</div> : (
        <ul className="fleet-list">
          {rows.map((r) => (
            <li key={r.key}>
              <span className="fleet-name">{r.name}</span>
              {r.meta && <span className="fleet-meta">{r.meta}</span>}
              <span className="fleet-status">{r.status}</span>
            </li>
          ))}
        </ul>
      )}
    </Card>
  );
}

const count = (n: number) => `${n} instance${n === 1 ? "" : "s"}`;

export function Overview() {
  const { state, config } = useLive();
  // Kept across visits, like the theme: the window someone watches is usually the same one.
  const [saved, setRangeState] = useState(() => localStorage.getItem("nebula-overview-range") ?? "24h");
  // A range saved before the choices changed (15m became 30m) falls back to the default.
  const range = !config || config.ranges.includes(saved) ? saved : "24h";
  const setRange = (r: string) => {
    localStorage.setItem("nebula-overview-range", r);
    setRangeState(r);
  };
  const { slot } = useTheme();
  const now = useNow(5000);
  if (!state) return <Empty title="Loading…" />;
  const o = state.overview;
  const issues = attention(state, now);
  // Nothing priced is billing: no "≈ $0.00/day" under a $0.00/h.
  const nothingPriced = o.burnUSDPerHour === 0 && o.unpriced === 0;
  const costChart = config?.charts.find((c) => c.id === "cost_by_provider");
  const instancesChart = config?.charts.find((c) => c.id === "instances_live");
  const total = o.instances + o.waiting;
  const providerNames = state.providers.map((p) => p.name);
  // Waiting takes a series hue, not a status colour: it is a step, not a problem (slow waits are Issues).
  const statusColor = { Waiting: slot(6), Provisioning: "var(--accent)", Allocated: "var(--good)", Terminating: "var(--text-3)" } as const;
  const worst = issues.find((i) => i.tone === "critical") ?? issues[0];
  // Ranked by what each has cost since it started, not by its rate: the question is where the
  // money went, and a cheap instance running for a day can outspend a pricey new one.
  const top = state.instances
    .filter((i) => !ended(i.status) && i.costTracked)
    .sort((a, b) => b.estimatedCostUSD - a.estimatedCostUSD)
    .slice(0, TOP);

  return (
    <div className="page-overview">
      <PageHeader title="Overview" />

      {/* One window, picked here for both: how many instances were alive, and what each interval cost. */}
      {config?.prometheus && (
        <>
          <div className="section-bar">
            <h4 className="section-title" style={{ marginTop: 0 }}>Over time</h4>
            <div className="segmented" role="group" aria-label="Time range">
              {config.ranges.map((r) => (
                <button key={r} className={r === range ? "active" : ""} onClick={() => setRange(r)} aria-pressed={r === range}>{r}</button>
              ))}
            </div>
          </div>
          <div className="grid-2">
            {instancesChart && <ChartPanel chart={instancesChart} range={range} provider="" height={190} fixedKeys={providerNames} />}
            {costChart && <ChartPanel chart={costChart} range={range} provider="" height={190} fixedKeys={providerNames} />}
          </div>
        </>
      )}

      <h4 className="section-title">Current</h4>
      <div className="kpis three strip">
        <Kpi label="Burn rate"
          value={<>{usd(o.burnUSDPerHour)}<span className="of">/h</span></>}
          sub={o.instances === 0 ? "0 instances" : nothingPriced ? undefined : (
            <>
              ≈ {usd(o.burnUSDPerHour * 24)}/day
              {o.unpriced > 0 && <a className="tone-warning" href="#issue-unpriced"> · <IconAlert size={12} /> {o.unpriced} unpriced</a>}
            </>
          )} />
        <Kpi label="Instances" to="/instances" value={total}
          sub={total === 0 ? "None running" : (
            <SegmentedBar compact parts={(["Waiting", "Provisioning", "Allocated", "Terminating"] as const).map((p) => ({
              key: p, value: p === "Waiting" ? o.waiting : o.byStatus[p] ?? 0, color: statusColor[p],
            }))} />
          )} />
        <Kpi label="Issues" to={issues.length ? "#issues" : undefined}
          value={issues.length ? <span className={`tone-${worst.tone}`}>{issues.length}</span> : 0}
          sub={issues.length ? worst.title : <span className="tag"><IconCheck size={13} /> All healthy</span>} />
      </div>


      {issues.length > 0 && (
        <section className="card" id="issues" style={{ marginTop: 16 }}>
          <header className="card-head"><h3>Issues</h3></header>
          <div className="card-body flush">
            {GROUPS.map((g) => {
              const items = issues.filter((i) => i.group === g.id);
              if (items.length === 0) return null;
              return (
                <div key={g.id} className="attention-group">
                  <div className="attention-head">{g.title}<span className="n">{items.length}</span></div>
                  <ul className="attention">
                    {items.map((i) => (
                      <li key={i.key} id={`issue-${i.key}`}>
                        <span className="a-icon"><ToneIcon tone={i.tone} /></span>
                        <div style={{ minWidth: 0 }}>
                          <div className="a-title">{i.title}</div>
                          {(i.fix || i.command) && (
                            <div className="a-fix">
                              {i.fix}
                              {i.command && <code>{i.command}</code>}
                            </div>
                          )}
                        </div>
                        <Link className="a-link" to={i.link}>View</Link>
                      </li>
                    ))}
                  </ul>
                </div>
              );
            })}
          </div>
        </section>
      )}

      {/* The fleet as it stands, always populated: what each provider, cluster and pool is doing now. */}
      <h4 className="section-title">Resources</h4>
      <div className="grid-3">
        <FleetList title="Providers" to="/providers" rows={state.providers.map((p) => ({
          key: p.name, name: <ProviderName name={p.name} />,
          meta: p.instances ? `${count(p.instances)} · ${burn(p.burnUSDPerHour, p.unpriced)}` : undefined,
          status: !p.registered ? <Status tone="critical">Not registered</Status>
            : p.auth === "failing" ? <Status tone="critical">Auth refused</Status>
            : !p.nodeReady ? <Status tone="warning">NotReady</Status>
            : <Status tone="good">Ready</Status>,
        }))} />
        <FleetList title="Clusters" to="/clusters" rows={state.clusters.map((c) => ({
          key: c.name, name: c.name, meta: <span className="faint">{c.region}</span>,
          status: <span className="num">{count(c.instances)}</span>,
        }))} />
        <FleetList title="Pools" to="/pools" rows={state.pools.map((p) => ({
          key: p.name, name: p.name, meta: p.instances ? count(p.instances) : undefined,
          status: p.ready === "True" ? <Status tone="good">Ready</Status>
            : p.ready === "False" ? <Status tone="critical">{p.readyReason || "Not ready"}</Status>
            : <Status tone="neutral">Unknown</Status>,
        }))} />
      </div>

      {o.instances > 0 && (
        <>
          {top.length > 0 && (
            <Card title="Most expensive instances" actions={<Link className="small" to="/instances">All instances</Link>} flush className="top-card">
              <DataTable rows={top} rowKey={(i) => i.name}
                columns={[
                  { key: "pod", label: "Pod", render: (i) => <span className="cell-2"><span>{i.pod}</span><span className="ns">{i.namespace}</span></span> },
                  { key: "status", label: "Status", render: (i) => <StatusBadge status={i.status} /> },
                  { key: "provider", label: "Provider", render: (i) => <ProviderName name={i.provider} /> },
                  { key: "accel", label: "Accelerator", hide: "sm", render: (i) => i.accelerator || <span className="faint">CPU</span> },
                  { key: "price", label: "Price / h", align: "right", hide: "sm", render: (i) => price(i.priceUSDPerHour) },
                  { key: "cost", label: "Accrued", align: "right",
                    render: (i) => <>{usd(i.estimatedCostUSD)}{i.costSource === "opencost" && <span className="src-tag">OpenCost</span>}</> },
                  { key: "age", label: "Age", align: "right", hide: "sm", render: (i) => age(i.created, now) },
                ]} />
            </Card>
          )}
        </>
      )}
    </div>
  );
}
