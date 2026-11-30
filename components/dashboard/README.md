# dashboard

A read-only web dashboard for Nebula: what runs where, what it costs, and how placement and
provisioning behave over time. One Go binary serves the React frontend and a small JSON API; it
runs next to the manager in `nebula-system`. [What each page shows](../../docs/dashboard.md).

## Where the data comes from

| Source | What it gives | Needed for |
| --- | --- | --- |
| The API server | NodeClaims (the instances), NodePools, the providers' virtual nodes, waiting Pods | every page; always on |
| The price catalog, built in | each provider's offerings and list prices | Providers, list-price cost |
| Prometheus scraping the manager (`--prometheus-url`) | the `nebula_*` series ([metrics.md](../../docs/metrics.md)) | Metrics, the Overview's charts, provider auth state |
| OpenCost, one per kubernetes-provider cluster (`--opencost`) | per-Pod cost of the instances Nebula's catalog does not price | kubernetes cost |

Without Prometheus the live pages still work; without OpenCost kubernetes instances read $0.

## Flags

| Flag | Default | What |
| --- | --- | --- |
| `--listen` | `127.0.0.1:8080` | The pages and API. Loopback, see [Access](#access). |
| `--health-listen` | `:8081` | `/healthz` alone, for the kubelet's probes. Empty disables it. |
| `--prometheus-url` | none | The Prometheus that scrapes the manager. |
| `--kubernetes-clusters` | none | The kubernetes provider's cluster table, the file the manager reads; names the clusters and their regions. |
| `--opencost` | none | `cluster=url` pairs, cluster names as in that table. |

## Run it

Against your current kubectl context:

```sh
make web                                  # once, and after frontend changes
make run PROMETHEUS_URL=http://localhost:9090
```

`make web-dev` serves the frontend with hot reload on `:5173`, proxying `/api` to `make run`.

In the cluster:

```sh
make docker-push deploy                   # tag is dev-<commit>[-<tree hash>]; `make image` prints it
make port-forward                         # http://localhost:8080
```

Uncomment `--prometheus-url` and `--opencost` in `config/deployment.yaml` to turn on charts and
kubernetes cost.

## Access

The process authenticates nobody. What keeps it private is where it listens: the dashboard serves
on the Pod's loopback, and `kubectl port-forward` is the only way in, since it connects from inside
the Pod's network namespace. Another Pod, on the Pod IP or the Service's ClusterIP, is refused,
whatever the cluster's network plugin enforces. So access is whoever holds `pods/portforward` in
`nebula-system`.

Do not widen `--listen` or put the dashboard behind an Ingress: it shows every tenant's Pod names,
cost labels and spend. It never serves a Pod's YAML, whose env can hold secrets; only NodeClaims
and NodePools.

Its own RBAC is read-only: NodeClaims and NodePools, and Pods and Nodes cluster-wide, narrowed in
the process to Nebula's (`config/rbac.yaml`).

## Load

- Prometheus: each chart is one range query, shared between every viewer for 30s, and a page
  refreshes a long range less often (a 288th of the range, so 5 min for 24h).
- OpenCost: history is backfilled in the background at start and refreshed every 5 minutes, all in
  memory, filtered to Nebula's Pods. No chart load waits on it. For the first minute or two after a
  restart, cost charts are marked partial and refetched until the backfill finishes.

## Layout

| Path | What |
| --- | --- |
| `cmd/` | Flags, the label-narrowed cache, the two listeners. |
| `internal/view` | Objects in, page data out. Pure, so every number is unit-tested. |
| `internal/prom` | The named chart queries and a minimal Prometheus client. The browser names a chart, never PromQL. |
| `internal/server` | The JSON API: `/api/state`, `/api/config`, `/api/charts/{id}`, `/api/yaml/{nodeclaims,nodepools}/{name}`. |
| `internal/opencost` | OpenCost's per-Pod rates and cost history, held in memory. |
| `internal/names` | Nebula's API group and well-known keys, in one place. |
| `internal/web` | Embeds `dist/`, which holds only a placeholder in git, so `make test` needs Go alone. |
| `web/` | The React + Vite frontend, built into `internal/web/dist`. |
