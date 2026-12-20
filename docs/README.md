# Nebula docs

- [architecture.md](architecture.md) — the design: scheduling gates, virtual nodes, NodePool and NodeClaim.
- [design/provisioning-workflow.md](design/provisioning-workflow.md) — design in progress: provision first, bind last, so a capacity refusal can fail over.
- [deploy.md](deploy.md) — installing the manager, provider credentials, manager flags.
- [multi-cluster.md](multi-cluster.md) — placing workloads in your other Kubernetes clusters with the kubernetes provider.
- [status.md](status.md) — how an instance's lifecycle becomes Pod and NodeClaim status.
- [kubelet-api.md](kubelet-api.md) — `kubectl logs` and `kubectl exec` against a Pod with no kubelet.
- [metrics.md](metrics.md) — what is instrumented, and how to query it.
- [dashboard.md](dashboard.md) — the web dashboard: what each page shows, and where its numbers come from.
- [add-a-provider.md](add-a-provider.md) — adding a provider backend.
- [private-image.md](private-image.md) — using private container images with Nebula.
