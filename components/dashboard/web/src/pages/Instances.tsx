import { useSearchParams } from "react-router-dom";
import { useCallback, useState } from "react";
import { useLive, useNow } from "../api";
import { useTheme } from "../theme";
import { Card, Copyable, DataTable, Empty, PageHeader, StatusBadge, ProviderMark, ProviderName, SheetSection, Status, Tabs } from "../components";
import { Figures, Sheet } from "../Sheet";
import { age, duration, price, usd } from "../format";
import { IconSearch } from "../icons";
import { YamlView } from "../YamlDrawer";
import { Select } from "../Select";
import { ended, type Instance, type WaitingPod } from "../types";

// Waiting comes first because it is the first step of an instance's life: a Pod still gated, with
// no provider chosen and so no NodeClaim yet.
const STATUSES = ["Waiting", "Provisioning", "Allocated", "Terminating", "Reclaimed", "Failed"];

type Row =
  | { key: string; status: "Waiting"; namespace: string; pod: string; pool: string; accelerator: string; since: string; waiting: WaitingPod }
  | { key: string; status: string; namespace: string; pod: string; pool: string; accelerator: string; since: string; claim: Instance };

function fromWaiting(w: WaitingPod): Row {
  return { key: `waiting/${w.namespace}/${w.name}`, status: "Waiting", namespace: w.namespace, pod: w.name, pool: w.pool,
    accelerator: w.accelerator, since: w.created, waiting: w };
}

function fromClaim(i: Instance): Row {
  // Age runs from the claim's creation, as kubectl's AGE does, so a claim stuck Provisioning shows
  // how long it has been stuck. Time since provisioning is in the detail panel.
  return { key: i.name, status: i.status, namespace: i.namespace, pod: i.pod, pool: i.pool, accelerator: i.accelerator,
    since: i.created, claim: i };
}

// The sheet for one row: what it is up top, its headline figures, then the facts in groups. A
// waiting Pod has no claim yet, so no cost, identity beyond its name, or YAML.
function InstanceSheet({ r, onClose }: { r: Row; onClose: () => void }) {
  const gate = useLive().config?.selectionGate ?? "the provider-selection gate";
  const now = useNow(5000);
  const [tab, setTab] = useState<"overview" | "yaml">("overview");
  const when = (t?: string) => (t ? <>{new Date(t).toLocaleString()} <span className="faint">· {age(t, now)} ago</span></> : null);
  const claim = "claim" in r ? r.claim : null;
  const head = (
    <>
      <div className="sheet-kind">{claim ? "Instance" : "Waiting Pod"}</div>
      <div className="sheet-title">{r.pod}</div>
      <div className="sheet-sub mono">{r.namespace}</div>
      <div className="sheet-tags">
        {claim ? <StatusBadge status={r.status} /> : <Status tone="neutral">Waiting</Status>}
        {claim && <span className="tag"><ProviderMark name={claim.provider} />{claim.provider}</span>}
      </div>
    </>
  );
  return (
    <Sheet label={`${r.namespace}/${r.pod}`} onClose={onClose} head={head}>
      {claim && (
        <Tabs value={tab} onChange={setTab} options={[{ value: "overview", label: "Overview" }, { value: "yaml", label: "YAML" }]} />
      )}
      <div className="sheet-body">
        {tab === "yaml" && claim ? <YamlView target={{ kind: "nodeclaims", name: claim.name }} /> : claim ? (
          <>
            <Figures items={[
              { label: "Price", value: claim.costTracked ? <>{price(claim.priceUSDPerHour)}<span className="of">/h</span></> : "$0.00" },
              { label: "Accrued", value: claim.costTracked ? usd(claim.estimatedCostUSD) : "$0.00" },
              { label: "Age", value: age(claim.created, now) },
            ]} />
            {claim.costSource === "opencost" && <p className="sheet-note">Price and accrued are OpenCost's estimate for the real Pod.</p>}
            <SheetSection title="Placement" items={[
              ["Provider", claim.provider],
              ["Region", claim.region],
              ["Capacity", claim.capacityType || "default"],
              ["Accelerator", claim.accelerator || "CPU"],
              ["Pool", claim.pool],
            ]} />
            <SheetSection title="Identity" items={[
              ["Pod", <Copyable value={`${claim.namespace}/${claim.pod}`} />],
              ["NodeClaim", <Copyable value={claim.name} />],
              ["Instance ID", claim.instanceID && <Copyable value={claim.instanceID} />],
            ]} />
            <SheetSection title="Timeline" items={[
              ["Created", when(claim.created)],
              ["Allocated", when(claim.allocatedAt)],
            ]} />
          </>
        ) : (
          <>
            <Figures items={[
              { label: "Waiting for", value: age(r.since, now) },
              { label: "Accelerator", value: r.accelerator || "CPU" },
              { label: "Pool", value: r.pool || <span className="tone-warning">none</span> },
            ]} />
            <SheetSection title="Request" items={[
              ["Pod", <Copyable value={`${r.namespace}/${r.pod}`} />],
              ["Created", when(r.since)],
            ]} />
            <SheetSection title="Why it waits" items={[
              ["Held by", <span className="mono">{gate}</span>],
              ["Next", "No provider chosen yet. The Pod's events and the Placement deferrals chart say why."],
            ]} />
          </>
        )}
      </div>
    </Sheet>
  );
}

// Nothing is billed yet (a waiting Pod) or Nebula does not price it: zero, faint so it reads as
// "no charge" rather than a figure. Text a row lacks (a waiting Pod's provider) is left blank.
const zero = <span className="faint">$0.00</span>;
const blank = null;
// OpenCost's estimate, not Nebula's list price: marked, so the two are never read as one.
// middle shortens a long generated name around its middle: a Deployment's Pods share their start,
// so the suffix is what tells two rows apart.
const middle = (s: string, max = 34) => (s.length <= max ? s : `${s.slice(0, max - 13)}…${s.slice(-12)}`);

const fromOpenCost = (v: string) => (
  <span title="OpenCost's estimate for the real Pod, not a Nebula list price">{v}<span className="src-tag">OpenCost</span></span>
);

export function Instances() {
  const { state } = useLive();
  const now = useNow(1000);
  const { slot } = useTheme();
  // The status is in the URL so the Overview can link straight to the waiting Pods.
  const [params, setParams] = useSearchParams();
  // "live" was a tab once; a link that still names it opens All.
  const asked = params.get("status") ?? "all";
  const status = asked === "live" ? "all" : asked;
  const setStatus = (v: string) => {
    const p = new URLSearchParams(params);
    if (v === "all") p.delete("status");
    else p.set("status", v);
    setParams(p, { replace: true });
  };
  const [provider, setProvider] = useState("");
  const [q, setQ] = useState("");
  // The open row by key, looked up in every poll's fresh rows, so the sheet follows the instance's
  // live state and closes on its own once it is gone.
  const [openKey, setOpenKey] = useState<string | null>(null);
  const closeSheet = useCallback(() => setOpenKey(null), []);
  if (!state) return <Empty title="Loading…" />;

  const secondsSince = (t?: string) => (t ? (now - Date.parse(t)) / 1000 : -1);
  // A waiting Pod has no provider yet, so a provider filter hides it.
  const all: Row[] = [...(provider ? [] : state.waiting.map(fromWaiting)), ...state.instances.filter((i) => !provider || i.provider === provider).map(fromClaim)];
  const inStatus = (r: Row, p: string) => (p === "all" ? true : p === "live" ? !ended(r.status) : p === "ended" ? ended(r.status) : r.status === p);
  const count = (p: string) => all.filter((r) => inStatus(r, p)).length;
  const needle = q.trim().toLowerCase();
  const open = all.find((r) => r.key === openKey);
  // The statuses' colours across the app: Waiting a series hue (it is a step, not a problem), the rest
  // their status.
  const statusDot: Record<string, string> = {
    Waiting: slot(6), Provisioning: "var(--accent)", Allocated: "var(--good)", Terminating: "var(--text-3)", Reclaimed: "var(--border-strong)", Failed: "var(--critical)",
  };
  const rows = all.filter((r) => inStatus(r, status) &&
    (!needle || `${r.namespace}/${r.pod} ${"claim" in r ? `${r.claim.name} ${r.claim.instanceID}` : ""}`.toLowerCase().includes(needle)));
  const providers = [...new Set(state.instances.map((i) => i.provider))].sort();

  return (
    <>
      <PageHeader title="Instances" meta={[
        `${count("live")} live`,
        count("Waiting") > 0 && `${count("Waiting")} waiting`,
        `${count("ended")} ended`,
      ]}>
        <label className="search">
          <IconSearch size={14} />
          <input type="search" placeholder="Search pod, claim or instance ID" value={q} onChange={(e) => setQ(e.target.value)} aria-label="Search" />
        </label>
        <Select label="Provider" value={provider} onChange={setProvider} options={[
          { value: "", label: "All providers", count: state.instances.length },
          ...providers.map((p) => ({ value: p, label: p, mark: <ProviderMark name={p} />, count: state.instances.filter((i) => i.provider === p).length })),
        ]} />
      </PageHeader>
      <Card flush>
        <Tabs value={status} onChange={setStatus} options={[
          { value: "all", label: "All", n: count("all") },
          ...STATUSES.map((p) => ({ value: p, label: p, n: count(p), dot: statusDot[p] })),
        ]} />
        <DataTable
          rows={rows}
          rowKey={(r) => r.key}
          onOpen={(r) => setOpenKey(r.key)}
          selected={openKey}
          initialSort={{ key: "status", desc: false }}
          pageSize={50}
          resetKey={`${status}|${provider}|${needle}`}
          empty={status === "Waiting" ? "No Pods are waiting for placement." : "No instances match these filters."}
          columns={[
            { key: "pod", label: "Pod", sort: (r) => `${r.namespace}/${r.pod}`,
              render: (r) => (
                <span className="cell-2 clip" title={`${r.namespace}/${r.pod}`}>
                  <span className="strong">{middle(r.pod)}</span><span className="ns">{r.namespace}</span>
                </span>
              ) },
            { key: "status", label: "Status", sort: (r) => STATUSES.indexOf(r.status) * 1e9 - secondsSince(r.since),
              render: (r) => ("waiting" in r ? <Status tone="neutral">Waiting</Status> : <StatusBadge status={r.status} />) },
            // Where and what, two facts a cell: the provider over its region, the accelerator over its
            // capacity type. Four columns would not fit beside the costs on a laptop.
            { key: "provider", label: "Provider", sort: (r) => ("claim" in r ? `${r.claim.provider}/${r.claim.region}` : ""),
              render: (r) => ("claim" in r
                ? <span className="cell-2"><ProviderName name={r.claim.provider} /><span className="ns mono">{r.claim.region}</span></span>
                : blank) },
            { key: "accel", label: "Accelerator", hide: "sm", sort: (r) => r.accelerator,
              render: (r) => (
                <span className="cell-2">
                  <span>{r.accelerator || <span className="faint">CPU</span>}</span>
                  {"claim" in r && <span className="ns">{r.claim.capacityType || "default"}</span>}
                </span>
              ) },
            { key: "pool", label: "Pool", hide: "lg", render: (r) => r.pool || ("waiting" in r ? <span className="tone-warning">no pool label</span> : blank), sort: (r) => r.pool },
            { key: "price", label: "Price / h", align: "right", sort: (r) => ("claim" in r ? r.claim.priceUSDPerHour ?? -1 : -2),
              render: (r) => (!("claim" in r) || !r.claim.costTracked ? zero
                : r.claim.priceUSDPerHour === null ? <span className="tone-warning">unpriced</span>
                : r.claim.costSource === "opencost" ? fromOpenCost(price(r.claim.priceUSDPerHour)) : price(r.claim.priceUSDPerHour)) },
            { key: "cost", label: "Accrued", align: "right", hide: "sm", sort: (r) => ("claim" in r ? r.claim.estimatedCostUSD : -1),
              render: (r) => (!("claim" in r) || !r.claim.costTracked ? zero
                : usd(r.claim.estimatedCostUSD)) },
            { key: "age", label: "Age", align: "right", sort: (r) => secondsSince(r.since),
              render: (r) => <span title={`Created ${new Date(r.since).toLocaleString()}`}>{duration(secondsSince(r.since))}</span> },
          ]}
        />
      </Card>
      {open && <InstanceSheet key={open.key} r={open} onClose={closeSheet} />}
    </>
  );
}
