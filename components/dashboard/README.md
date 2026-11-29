# dashboard

A read-only web dashboard for Nebula. Two kinds of data, from two places:

- **Live state**, from the API server: every NodeClaim (the instances, with phase, price and
  estimated cost), NodePool (Ready, placements), provider (virtual node, pools, offerings from the
  price catalog), cluster of the kubernetes provider, and the Pods still waiting on placement.
- **Metrics over time**, from Prometheus: fleet (instances, GPUs), cost, placement and
  provisioning charts over the manager's `nebula_*` series ([what they mean](../../docs/metrics.md)).
  Optional: without `--prometheus-url` the live views still work, and provider auth reads `unknown`.
- **kubernetes cost**, from OpenCost's allocation API (`--opencost cluster=url,...`, one per
  kubernetes-provider cluster): the instances Nebula's catalog does not price. History is loaded at
  start and then refreshed, so charts never wait on OpenCost.

Burn rate is the present only: the price of every `Bound` and `Terminating` claim right now. The
charts show cost instead, the dollars spent in each interval.

## Run it

Against your current kubectl context, with the API on `:8080`:

```sh
make web                                  # once, and after frontend changes
make run PROMETHEUS_URL=http://localhost:9090
```

For frontend work, `make web-dev` serves the app with hot reload on `:5173` and proxies `/api` to
`make run`.

In the cluster, next to the manager:

```sh
make docker-push deploy                   # tag is dev-<commit>[-<tree hash>]; `make image` prints it
make port-forward                         # http://localhost:8080
```

Charts need `--prometheus-url` uncommented in `config/deployment.yaml`, pointed at the Prometheus
that scrapes the manager; kubernetes cost needs `--opencost`.

## No auth, on purpose

The process authenticates nobody. What keeps it private is where it listens: the dashboard serves
on the Pod's loopback (`--listen=127.0.0.1:8080`), and `kubectl port-forward` is the only way in,
since it connects from inside the Pod's network namespace. Another Pod, on the Pod IP or the
Service's ClusterIP, is refused, whatever the cluster's network plugin enforces. So access is
whoever holds `pods/portforward` in `nebula-system`.

The kubelet's probes do arrive on the Pod IP, so `/healthz` alone has a listener there
(`--health-listen=:8081`), serving nothing else.

Do not widen `--listen` or put the dashboard behind an Ingress: it shows every tenant's Pod names,
cost labels and spend.

## Layout

| Path | What |
| --- | --- |
| `cmd/` | Flags, the label-narrowed cache, the HTTP server. |
| `internal/view` | Objects in, page data out. Pure, so every number is unit-tested. |
| `internal/prom` | The named chart queries and a minimal Prometheus client. The browser names a chart, never PromQL. |
| `internal/server` | The JSON API: `/api/state`, `/api/config`, `/api/charts/{id}`, `/api/yaml/{nodeclaims,nodepools}/{name}`. Chart responses are shared between viewers for 30s. |
| `internal/opencost` | OpenCost's per-Pod rates and cost history, held in memory. |
| `internal/names` | Nebula's API group and well-known keys, in one place. |
| `internal/web` | Embeds `dist/`, which holds only a placeholder in git, so `make test` needs Go alone. |
| `web/` | The React + Vite frontend, built into `internal/web/dist`. |
