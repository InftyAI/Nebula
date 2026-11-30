import { useLive } from "../api";
import { Card, DataTable, Empty, PageHeader } from "../components";

export function Clusters() {
  const { state } = useLive();
  if (!state) return <Empty title="Loading…" />;
  return (
    <>
      <PageHeader title="Clusters" meta={[
        `${state.clusters.length} cluster${state.clusters.length === 1 ? "" : "s"}`,
        `${new Set(state.clusters.map((c) => c.geography)).size} geographies`,
        `${state.clusters.reduce((n, c) => n + c.instances, 0)} instances`,
      ]} />
      <Card flush>
        <DataTable
          rows={state.clusters}
          rowKey={(c) => c.name}
          initialSort={{ key: "inst", desc: true }}
          empty={
            <>
              No clusters configured. Point <code>--kubernetes-clusters</code> at the same cluster table the manager reads, or ignore this
              page if you don't use the kubernetes provider.
            </>
          }
          columns={[
            { key: "name", label: "Cluster", render: (c) => <span className="strong">{c.name}</span>, sort: (c) => c.name },
            { key: "provider", label: "Type", hide: "sm", render: (c) => <span className="badge">{c.provider}</span>, sort: (c) => c.provider },
            { key: "region", label: "Region", render: (c) => <span className="mono muted">{c.region}</span>, sort: (c) => c.region },
            { key: "geo", label: "Geography", hide: "md", render: (c) => <span className="badge">{c.geography}</span>, sort: (c) => c.geography },
            { key: "as", label: "Autoscaler", hide: "md", render: (c) => <span className="muted">{c.nodeAutoscaler || "karpenter"}</span>, sort: (c) => c.nodeAutoscaler ?? "" },
            { key: "inst", label: "Instances", render: (c) => c.instances, sort: (c) => c.instances, align: "right" },
          ]}
        />
      </Card>
    </>
  );
}
