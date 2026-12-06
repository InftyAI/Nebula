import { useCallback, useState } from "react";
import { useLive } from "../api";
import { YamlDrawer, type YamlTarget } from "../YamlDrawer";
import { Card, DataTable, Empty, PageHeader, ProviderMark, Status } from "../components";
import { IconCode } from "../icons";
import type { Pool } from "../types";

function ReadyStatus({ p }: { p: Pool }) {
  if (p.ready === "True") return <Status tone="good">Ready</Status>;
  if (p.ready === "False") return <Status tone="critical" title={p.readyMessage}>{p.readyReason || "Not ready"}</Status>;
  return <Status tone="neutral">Unknown</Status>;
}

// Providers lists the pool's providers in its order; regions, weights and the rest are in the YAML.
function Providers({ p }: { p: Pool }) {
  return (
    <span className="route">
      {p.providers.map((pp) => (
        <span key={pp.name} className="tag"><ProviderMark name={pp.name} />{pp.name}</span>
      ))}
    </span>
  );
}

export function Pools() {
  const { state } = useLive();
  const [yaml, setYaml] = useState<YamlTarget | null>(null);
  const closeYaml = useCallback(() => setYaml(null), []);
  if (!state) return <Empty title="Loading…" />;

  return (
    <>
      <PageHeader title="Pools" meta={[
        `${state.pools.length} pool${state.pools.length === 1 ? "" : "s"}`,
        `${state.pools.filter((p) => p.ready === "True").length} ready`,
        `${state.pools.reduce((n, p) => n + p.instances, 0)} instances`,
      ]} />
      <Card flush>
        <DataTable
          rows={state.pools}
          rowKey={(p) => p.name}
          initialSort={{ key: "instances", desc: true }}
          empty={<>No NodePools. A Pod needs a pool to be placed; see <code>config/samples/nodepool.yaml</code>.</>}
          columns={[
            { key: "name", label: "Pool", render: (p) => <strong className="strong">{p.name}</strong>, sort: (p) => p.name },
            { key: "ready", label: "Status", render: (p) => <ReadyStatus p={p} />, sort: (p) => (p.ready === "True" ? 1 : 0) },
            { key: "providers", label: "Providers", render: (p) => <Providers p={p} /> },
            { key: "tiers", label: "Capacity", hide: "md", sort: (p) => p.capacityTypes.join(),
              render: (p) => (p.capacityTypes.length ? p.capacityTypes.join(", ") : <span className="faint">default</span>) },
            { key: "instances", label: "Instances", render: (p) => p.instances, sort: (p) => p.instances, align: "right" },
            // How much of the pool is ready: instances that are up, out of every Pod the pool has
            // (provisioning and waiting included). Short of full is Pods not yet ready.
            { key: "placed", label: "Ready", sort: (p) => (p.instances + p.waiting ? p.allocated / (p.instances + p.waiting) : -1),
              render: (p) => {
                const all = p.instances + p.waiting;
                const provisioning = p.instances - p.allocated;
                return (
                  <span className="progress" title={`${p.allocated} ready, ${provisioning} provisioning, ${p.waiting} waiting`}>
                    <span className="progress-track"><span className="progress-fill" style={{ width: `${all ? (p.allocated / all) * 100 : 0}%` }} /></span>
                    <span className="num">{p.allocated} / {all}</span>
                  </span>
                );
              } },
            { key: "yaml", label: "", render: (p) => (
              <button className="icon-btn" onClick={(e) => { e.stopPropagation(); setYaml({ kind: "nodepools", name: p.name }); }} title="View the full NodePool">
                <IconCode size={13} /> YAML
              </button>
            ), align: "right" },
          ]}
        />
      </Card>
      <YamlDrawer target={yaml} onClose={closeYaml} />
    </>
  );
}
