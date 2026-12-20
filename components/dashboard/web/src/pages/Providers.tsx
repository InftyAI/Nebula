import { useCallback, useState } from "react";
import { useLive } from "../api";
import { Figures, Sheet } from "../Sheet";
import { Card, DataTable, Empty, PageHeader, ProviderMark, SegmentedBar, Status } from "../components";
import { burn, price } from "../format";
import type { Provider } from "../types";

function AuthStatus({ p }: { p: Provider }) {
  if (p.auth === "ok") return <Status tone="good">OK</Status>;
  if (p.auth === "failing") return <Status tone="critical">Refused</Status>;
  return <Status tone="neutral" title="Credential state comes from nebula_provider_auth_failing, which needs --prometheus-url">Unknown</Status>;
}

function NodeStatus({ p }: { p: Provider }) {
  if (!p.registered) return <Status tone="critical" title="A pool names this provider, but the manager runs no virtual node for it">Not registered</Status>;
  return p.nodeReady ? <Status tone="good">Ready</Status> : <Status tone="warning">NotReady</Status>;
}

const STATUS_COLOR: Record<string, string> = { Allocated: "var(--good)", Provisioning: "var(--accent)", Terminating: "var(--text-3)" };

// An offering row: one instance shape, with its Spot and OnDemand price side by side, since the
// catalog lists them as two entries and a reader compares them.
interface Shape {
  key: string;
  name: string;
  gpus: string;
  spot?: { price: number; available: boolean };
  onDemand?: { price: number; available: boolean };
}

function shapes(p: Provider, aws: boolean): Shape[] {
  const by = new Map<string, Shape>();
  for (const o of p.offerings) {
    const name = aws ? o.acceleratorID || o.accelerator : o.accelerator;
    const key = `${name}/${o.gpuCount}`;
    const s = by.get(key) ?? { key, name, gpus: `${o.gpuCount || 1}× ${o.accelerator}` };
    const tier = { price: o.pricePerHour, available: o.available };
    if (o.capacityType === "Spot") s.spot = tier;
    else s.onDemand = tier;
    by.set(key, s);
  }
  const cheapest = (s: Shape) => Math.min(s.spot?.price ?? Infinity, s.onDemand?.price ?? Infinity);
  return [...by.values()].sort((a, b) => cheapest(a) - cheapest(b));
}

// A shape not sold in one tier (no Spot for it, say) shows a dash: the column has a gap, not a $0.
function TierPrice({ t }: { t?: { price: number; available: boolean } }) {
  if (!t) return <span className="faint">-</span>;
  return t.available
    ? <span className="num">{price(t.price)}<span className="faint">/h</span></span>
    : <span className="faint num" title="In the catalog, but not offered">{price(t.price)}/h · not offered</span>;
}

function ProviderSheet({ p, onClose }: { p: Provider; onClose: () => void }) {
  // kubernetes nodes are AWS instances, priced per instance from the AWS catalog.
  const aws = p.name === "kubernetes";
  const rows = shapes(p, aws);
  const hasSpot = rows.some((r) => r.spot);
  const offered = p.offerings.filter((o) => o.available).length;
  const head = (
    <div className="sheet-ident">
      <ProviderMark name={p.name} size={36} />
      <div style={{ minWidth: 0 }}>
        <div className="sheet-kind">Provider</div>
        <div className="sheet-title">{p.name}</div>
        <div className="sheet-sub mono">{p.registered ? p.nodeName : "no virtual node"}</div>
        <div className="sheet-tags"><NodeStatus p={p} /><AuthStatus p={p} /></div>
      </div>
    </div>
  );
  return (
    <Sheet label={`Provider ${p.name}`} onClose={onClose} head={head}>
      <div className="sheet-body">
        {!p.registered && (
          <div className="callout critical" style={{ margin: 0 }}>
            <span>Named by pool <strong>{p.pools.join(", ")}</strong>, but the manager registered no adapter for it, so nothing can be placed here.</span>
          </div>
        )}
        <Figures items={[
          { label: "Instances", value: p.instances },
          { label: "Burn rate", value: burn(p.burnUSDPerHour, p.unpriced) },
          { label: "Offerings", value: <>{offered}<span className="of">/{p.offerings.length}</span></> },
        ]} />
        <section className="ssec">
          <h4 className="ssec-title">Live instances by status</h4>
          <SegmentedBar parts={["Allocated", "Provisioning", "Terminating"].map((ph) => ({ key: ph, value: p.byStatus[ph] ?? 0, color: STATUS_COLOR[ph] }))} />
        </section>
        {rows.length > 0 && (
          <section className="ssec">
            <h4 className="ssec-title">Catalog</h4>
            {aws && <p className="ssec-note">AWS list prices. What an instance actually costs is OpenCost's estimate.</p>}
            <table className="sheet-table">
              <thead>
                <tr>
                  <th>{aws ? "Instance type" : "Accelerator"}</th>
                  <th>GPUs</th>
                  {hasSpot && <th className="right">Spot</th>}
                  <th className="right">OnDemand</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((r) => (
                  <tr key={r.key}>
                    <td className={aws ? "mono" : ""}>{r.name}</td>
                    <td className="muted">{r.gpus}</td>
                    {hasSpot && <td className="right"><TierPrice t={r.spot} /></td>}
                    <td className="right"><TierPrice t={r.onDemand} /></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </section>
        )}
      </div>
    </Sheet>
  );
}

export function Providers() {
  const { state } = useLive();
  const [openName, setOpenName] = useState<string | null>(null);
  const close = useCallback(() => setOpenName(null), []);
  if (!state) return <Empty title="Loading…" />;
  const open = state.providers.find((p) => p.name === openName);
  return (
    <>
      <PageHeader title="Providers" meta={[
        `${state.providers.length} provider${state.providers.length === 1 ? "" : "s"}`,
        `${state.providers.filter((p) => p.registered && p.nodeReady).length} ready`,
        `${state.providers.reduce((n, p) => n + p.instances, 0)} instances`,
      ]} />
      <Card flush>
        <DataTable
          rows={state.providers}
          rowKey={(p) => p.name}
          onOpen={(p) => setOpenName(p.name)}
          selected={openName}
          initialSort={{ key: "instances", desc: true }}
          empty="No providers: no virtual nodes are registered, and no pool names one."
          columns={[
            { key: "name", label: "Provider", sort: (p) => p.name,
              render: (p) => (
                <span className="tag">
                  <ProviderMark name={p.name} size={22} />
                  <span className="cell-2">
                    <strong className="strong">{p.name}</strong>
                    <span className="ns mono">{p.registered ? p.nodeName : "no virtual node"}</span>
                  </span>
                </span>
              ) },
            { key: "node", label: "Node", render: (p) => <NodeStatus p={p} />, sort: (p) => (p.registered ? (p.nodeReady ? 2 : 1) : 0) },
            { key: "auth", label: "Auth", render: (p) => <AuthStatus p={p} />, sort: (p) => p.auth },
            { key: "instances", label: "Instances", render: (p) => p.instances, sort: (p) => p.instances, align: "right" },
            { key: "burn", label: "Burn rate", hide: "sm", render: (p) => burn(p.burnUSDPerHour, p.unpriced), sort: (p) => p.burnUSDPerHour, align: "right" },
            { key: "offerings", label: "Offerings", hide: "md", align: "right", sort: (p) => p.offerings.length,
              render: (p) => `${p.offerings.filter((o) => o.available).length}/${p.offerings.length}` },
          ]}
        />
      </Card>
      {open && <ProviderSheet key={open.name} p={open} onClose={close} />}
    </>
  );
}
