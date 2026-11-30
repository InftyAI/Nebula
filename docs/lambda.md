# Lambda Cloud

Nebula runs one container per On-Demand GPU VM using the Lambda Stack 24.04
image. The embedded catalog starts with one A10 (`gpu_1x_a10`). The service
must bind to the configured TCP port on all interfaces and return a successful
HTTP response from `/healthz`. Lambda returns the instance ID when it accepts
the launch. Nebula publishes the VM endpoint in the Pod annotation after the
health check succeeds.

Prepare a Lambda workspace with a registered SSH public key, a service identity
with permission to list instance types and manage instances, and a firewall
ruleset for each region you plan to use. Allow the Manager's egress IPs to
reach the TCP service port on the VM. Use a stable `LAMBDA_CLUSTER_ID` such as
`team-ml-prod`. Nebula uses it to identify its VMs among deployments that
share a Lambda workspace. Keep it across manager restarts and give each
deployment in the workspace a distinct ID.

Put `LAMBDA_API_KEY` in `.env` before running `make deploy-all`, or supply
it through the `nebula-lambda-credentials` Secret in the manager namespace.
Create a file named `lambda-regions.yaml` listing the launch regions, their
Nebula geographies, and the firewall ruleset for each region. Use the region
codes returned by [Lambda's `GET /api/v1/regions`](https://docs.lambda.com/api/cloud).

```yaml
- region: us-west-1
  geography: us
  firewallRulesetID: <west-ruleset-id>
- region: us-east-1
  geography: us
  firewallRulesetID: <east-ruleset-id>
```

Create the non-secret ConfigMap in that same namespace:

```bash
kubectl -n nebula-system create configmap nebula-lambda-config \
  --from-literal='LAMBDA_WORKSPACE_ID=<workspace-id>' \
  --from-file=LAMBDA_REGIONS=lambda-regions.yaml \
  --from-literal='LAMBDA_SSH_KEY_NAME=<registered-public-key-name>' \
  --from-literal='LAMBDA_CLUSTER_ID=team-ml-prod' \
  --from-literal=LAMBDA_SERVICE_PORT=8080
```

For a single-region deployment, the existing `LAMBDA_REGION` and
`LAMBDA_FIREWALL_RULESET_ID` pair works when `LAMBDA_REGIONS` is unset. An
unlisted legacy region can be selected using its exact region code.

Restart an existing Manager after updating its configuration. If you use
`--providers`, include `lambda`. Apply
[`lambda-nodepool.yaml`](../config/samples/lambda-nodepool.yaml) and
[`lambda-deployment.yaml`](../config/samples/lambda-deployment.yaml) to try
one GPU workload. Set the NodePool's `regions` to the region codes or
geographies you want to allow. An empty list uses all configured regions.
Match the workload's port to the manager configuration.

The sample listens on TCP port 8080 on the VM's public IP. Access depends on
the regional firewall ruleset. Allow the manager's egress IPs for health
checks and any client source IPs that need to call the service.

The deployment disables automatic service-account-token mounts and uses a public
image. The provider accepts plain environment variables and OnDemand GPU
workloads with Open egress. Volumes, private image credentials, Secret-backed
environment, custom probes, `kubectl logs` and `kubectl exec` are outside this
backend's supported workload shape.

Delete the sample Deployment when finished and verify that its Lambda instance
has terminated. Keep the adapter, credentials, workspace and cluster ID
available until all Lambda workloads have drained. An unresolved launch keeps
the Pod Pending while the manager looks for the instance. Use the NodeClaim
name, UID and any API request ID to locate it in the configured workspace. An
empty list immediately after a failed launch can reflect delayed visibility. For a launch that remains
unresolved, use the Lambda audit trail or contact Lambda support to confirm
the outcome before clearing the `nebula.inftyai.com/lambda-launch` annotation
and replacing the affected Pod.
