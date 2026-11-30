# Deploying Nebula

This guide covers building and deploying the Nebula manager to a Kubernetes
cluster, including wiring provider credentials.

- [From source](#from-source)
- [How credentials are handled](#how-credentials-are-handled)
- [Webhook TLS (no cert-manager)](#webhook-tls-no-cert-manager)
- [What `deploy-all` does](#what-deploy-all-does)
- [Configuration](#configuration)
- [Modal Environments](#modal-environments)
- [Manual deployment](#manual-deployment)
- [Verifying the deployment](#verifying-the-deployment)
- [Smoke test](#smoke-test)

---

## From source

To install a release instead of building, see the quick start in the
[README](../README.md#quick-start).

```bash
# 1. Put provider credentials in .env (secrets only — gitignored).
cp .env.example .env
$EDITOR .env            # set MODAL_TOKEN_ID / MODAL_TOKEN_SECRET (from `modal token new`)

# 2. Build, apply credential Secrets, and deploy in one step.
make deploy-all IMG=<your-registry>/nebula:<tag>
```

For a local [Kind](https://kind.sigs.k8s.io/) cluster, load the image instead of
pushing it to a registry:

```bash
make deploy-all IMG=nebula:dev DEPLOY_KIND_CLUSTER=<kind-cluster-name>
```

That's it. The manager comes up in the `nebula-system` namespace and registers
every provider whose credentials are present.

---

## How credentials are handled

Nebula keeps provider credentials in **one Kubernetes Secret per provider**, each
referenced by the manager Deployment through an **optional** `envFrom.secretRef`
(see `config/manager/manager.yaml`). So:

- The manager boots even when a Secret is missing.
- A provider whose credentials are absent is logged and skipped at registration,
  not fatal. A `NodePool` referencing it surfaces `Ready=False / UnknownProvider`,
  which self-heals once the creds are applied.

`.env` holds **only secrets**. Non-secret configuration (image, namespace, Kind
cluster) is passed as `make` variables.

> **A typo in a Secret name looks exactly like an absent one** — the provider is
> silently skipped. `UnknownProvider` on the `NodePool` is your signal.

---

## Lambda Cloud

Nebula runs one container per On-Demand GPU VM using the Lambda Stack 24.04
image. The embedded catalog starts with one A10 (`gpu_1x_a10`). The service
must bind to the configured TCP port on all interfaces and return a successful
HTTP response from `/healthz`. The provider reports the VM endpoint in the Pod
annotation after this check succeeds.

Prepare a Lambda workspace with a registered SSH public key, a service identity
with permission to list instance types and manage instances, and a firewall
ruleset in your selected region. Allow the Manager's egress IPs to reach the
TCP service port on the VM. Use the same stable `LAMBDA_CLUSTER_ID` across
Manager restarts and a distinct ID for each Nebula deployment sharing the
workspace.

Put `LAMBDA_API_KEY` in `.env` before running `make deploy-all`, or supply
it through the `nebula-lambda-credentials` Secret in the manager namespace.
Create the non-secret ConfigMap in that same namespace:

```bash
kubectl -n nebula-system create configmap nebula-lambda-config \
  --from-literal='LAMBDA_WORKSPACE_ID=<workspace-id>' \
  --from-literal=LAMBDA_REGION=us-west-1 \
  --from-literal='LAMBDA_SSH_KEY_NAME=<registered-public-key-name>' \
  --from-literal='LAMBDA_FIREWALL_RULESET_ID=<regional-ruleset-id>' \
  --from-literal='LAMBDA_CLUSTER_ID=<unique-cluster-id>' \
  --from-literal=LAMBDA_SERVICE_PORT=8080
```

Restart an existing Manager after updating its configuration. If you use
`--providers`, include `lambda`. Apply
[`lambda-nodepool.yaml`](../config/samples/lambda-nodepool.yaml) and
[`lambda-deployment.yaml`](../config/samples/lambda-deployment.yaml) to try
one GPU workload. Change the sample's region and port to match your setup.
The deployment disables automatic service-account-token mounts and uses a public
image. The provider accepts plain environment variables and OnDemand GPU
workloads with Open egress. Volumes, private image credentials, Secret-backed
environment, custom probes, `kubectl logs` and `kubectl exec` are outside this
backend's supported workload shape.

Delete the sample Deployment when finished and verify that its Lambda instance
has terminated. Keep the adapter, credentials, workspace and cluster ID
available until all Lambda workloads have drained. An unresolved launch keeps the Pod Pending while the Manager looks for the
instance. Use the NodeClaim name, UID and any API request ID to locate it in
the configured workspace. An empty list immediately after a
failed launch can reflect delayed visibility. For a launch that remains
unresolved, use the Lambda audit trail or contact Lambda support to confirm
the outcome before clearing the `nebula.inftyai.com/lambda-launch` annotation
and replacing the affected Pod.

---

## Webhook TLS (no cert-manager)

Nebula runs a mutating webhook (it injects the scheduling gate into gated Pods),
and the API server requires TLS to call it. **cert-manager is intentionally not
used**, and neither is any out-of-band setup step: the manager provisions its own
serving certificate in-process at startup (`pkg/cert`, built on
[cert-controller](https://github.com/open-policy-agent/cert-controller)). There is
nothing to install and nothing to run before `make deploy`.

At startup it mints a serving cert into the `nebula-webhook-server-cert` Secret,
patches the matching CA into the `MutatingWebhookConfiguration` `caBundle`, and
rotates the cert before it expires.

Two things this implies for the deployment:

- The volume at `/tmp/k8s-webhook-server/serving-certs` **must be that Secret**, not
  an `emptyDir` — the rotator writes only the Secret, and the kubelet projects it.
  With an `emptyDir` the files never appear and nothing starts, while the pod still
  looks healthy.
- The first seconds of a fresh install log
  `waiting for the webhook certificate to be ready` and reconcile nothing. That is
  expected: controllers wait for the cert so no Pod is admitted before the webhook is
  trusted.

To use cert-manager instead, re-add `- ../certmanager` and re-enable the `CERTMANAGER`
replacements blocks in `config/default/kustomization.yaml`, install cert-manager, and
drop the `CertsManager` call from `cmd/main.go`.

---

## What `deploy-all` does

`make deploy-all` runs `hack/deploy.sh`, which is idempotent (safe to re-run):

1. **Builds** the manager image (`make docker-build IMG=…`).
2. **Publishes** it — `docker push`, or `kind load docker-image` when
   `DEPLOY_KIND_CLUSTER` is set.
3. **Creates the namespace and credential Secrets** from `.env`, one per provider,
   before deploying — so the manager boots already-configured. A Secret is created
   only when *all* its required keys are set; a provider with blank keys is skipped.
4. **Deploys** CRDs + the manager (`make deploy IMG=…`).

There is no webhook-cert step and no CA-bundle injection step — the manager does both
itself at startup (see [Webhook TLS](#webhook-tls-no-cert-manager)).

---

## Configuration

`.env` (secrets only, gitignored — see `.env.example`):

| Key | Provider | Required | Notes |
|---|---|---|---|
| `MODAL_TOKEN_ID` | Modal | yes | From `modal token new` |
| `MODAL_TOKEN_SECRET` | Modal | yes | From `modal token new` |
| `MODAL_ENVIRONMENT` | Modal | no | Modal Environment to create sandboxes in. Blank omits the key and the SDK uses the token profile's default. See [Modal Environments](#modal-environments). |
| `AWS_ACCESS_KEY_ID` | AWS | dev only | Prefer IRSA / instance role in production and leave blank — the SDK's default credential chain finds the role. Set only for local/dev. |
| `AWS_SECRET_ACCESS_KEY` | AWS | dev only | Pairs with `AWS_ACCESS_KEY_ID`; both required together or both blank. |
| `RUNPOD_API_KEY` | RunPod | yes | From [console.runpod.io/user/settings](https://console.runpod.io/user/settings). Needs **read+write on Pods**: a read-only key registers fine and then fails every provision with an auth error, which blocklists the whole provider. Unlike AWS there is no ambient identity, so blank skips RunPod entirely. |

Non-secret config, passed as `make` variables:

| Variable | Default | Meaning |
|---|---|---|
| `IMG` | `controller:latest` | Manager image to build and deploy |
| `NAMESPACE` | `nebula-system` | Namespace the manager runs in |
| `DEPLOY_KIND_CLUSTER` | *(empty)* | If set, load the image into this Kind cluster instead of pushing. Separate from the e2e `KIND_CLUSTER`, so a plain `make deploy-all` pushes. |
| `KUBECTL` | `kubectl` | kubectl binary to use |

Manager flags worth knowing (edit `config/manager/manager.yaml` `args`):

| Flag | Default | Meaning |
|---|---|---|
| `--kubelet-bind-address` | `:10250` | Where the kubelet log endpoint listens — the address the API server proxies `kubectl logs` to. Set it empty to disable the endpoint, which disables logs and nothing else. |
| `--kubelet-serving-tls-bootstrap` | `false`, but `manager.yaml` ships `true` | Request a certificate for the advertised Pod IP from the `kubernetes.io/kubelet-serving` signer, and approve it. **Required on EKS and any control plane that sets `--kubelet-certificate-authority`**, where the self-signed fallback makes `kubectl exec` fail with `x509: certificate signed by unknown authority`. The flag's own default is off because the feature needs the `impersonate` grant on `users`/`groups` in `config/rbac/role.yaml`; the shipped manifest turns it on. |
| `--regions` | *(empty)*, but `manager.yaml` ships `/etc/nebula/regions/regions.yaml` | Region tables replacing a provider's built-in one, from the optional `regions` ConfigMap. No file keeps the built-in tables. See [AWS opt-in regions](#aws-opt-in-regions). |
| `--kubelet-client-ca` | *(empty)* | PEM bundle of CAs whose client certificates are accepted on that port. **Empty means client certificates are not verified**, so anything able to reach port 10250 can read the logs of any Pod on Nebula's virtual nodes. Set it to your API server's kubelet client CA to require mTLS, or keep the port closed with a NetworkPolicy. The default is open because which CA signs that client cert is not portable — kubeadm uses the cluster CA, EKS/GKE their own — so requiring it by default would break logs on managed control planes. |

The endpoint needs `POD_IP` (projected via `fieldRef` in `config/manager/manager.yaml`)
because virtual nodes advertise the leader's Pod IP, not a Service. Running the manager
off-cluster leaves it unset, and logs degrade to unsupported. See
[kubelet-api.md](kubelet-api.md).

With `--kubelet-serving-tls-bootstrap` enabled the manager submits and approves the request
itself, once at startup and again at each renewal, so there is no manual step. To check it
landed:

```bash
# Approved,Issued is the healthy state. "Approved" alone means the signer refused the
# request, which is what happens when the identity it was submitted under is not a node.
kubectl get csr -l app.kubernetes.io/component=kubelet-serving-certificate

kubectl -n nebula-system logs deploy/nebula-controller-manager \
  | grep 'installed trusted kubelet serving certificate'
```

Two identities are involved, and the split is not cosmetic. The CSR is **created** while
impersonating `system:node:nebula-<provider>`, because EKS silently declines to sign a request from
the manager's own ServiceAccount — upstream Kubernetes does not check the requester at all, so this
is EKS-specific and measured rather than inferred (see
[kubelet-api.md](kubelet-api.md#the-serving-certificate)); everything else — the stale delete, the polling,
the approval — goes out as the manager's ServiceAccount, because a node identity may create and
get its own CSRs and nothing more. A single-identity version fails on the delete and never
creates a CSR at all.

The request is named `nebula-kubelet-serving` — one for the whole cluster, because every virtual
node advertises this Pod's IP and the API server verifies the address it dialed. A fixed name is
what lets `config/rbac/role.yaml` scope delete, get and approval to it by `resourceNames`. Only
`create` is cluster-wide. An external approver, if you run one, should match on that node
identity, the `system:nodes` organization, and the current manager Pod IP as the sole IP SAN.

---

## Modal Environments

Optional, and off unless you set it. A Modal **Environment** is a named partition of
object *names* — apps, secrets, volumes — inside one workspace.

```bash
# once, on the Modal side — Nebula never creates an environment
modal environment create dev

# then, in .env
MODAL_ENVIRONMENT=dev
```

## AWS opt-in regions

Off unless you set it. Nebula's built-in AWS table holds only the regions every account has
enabled, so `af`, `me` and `mx` resolve to nothing and opt-in regions such as `ap-east-1` or
`eu-south-1` are never picked for a geography. Once your account has enabled some, list them
in `config/regions/regions.yaml` and uncomment `- ../regions` in
`config/default/kustomization.yaml`:

```yaml
aws:
  us: [us-east-1, us-east-2, us-west-1, us-west-2]
  eu: [eu-central-1, eu-north-1, eu-south-1, eu-west-1, eu-west-3]
  af: [af-south-1]
  # ...every other geography you want served
```

The file is keyed by provider, so other providers' tables can sit beside `aws` once they read
one; only `aws` does today, and any other key is refused rather than ignored.

The file **replaces** the built-in table, so list every geography AWS should serve; one left
out serves nothing. Each list is the order placement tries, and a region may sit under one
geography only. A bad file stops the manager at startup, with the reason in its log. It
is read at startup: restart the manager after a change. List only regions your account has
enabled: a disabled one fails to build its client and is retried on every poll.

---

## Manual deployment

If you don't want the script (e.g. you manage Secrets via sealed-secrets or a
GitOps pipeline), do the same steps by hand. Order matters — create the Secrets
before deploying so the manager boots configured:

```bash
# 1. Namespace.
kubectl create namespace nebula-system --dry-run=client -o yaml | kubectl apply -f -

# 2. Modal credential Secret (before deploy — read as env at pod startup).
# The MODAL_ENVIRONMENT literal is optional — drop that line for the token
# profile's default environment (see Modal Environments above).
kubectl create secret generic nebula-modal-credentials -n nebula-system \
  --from-literal=MODAL_TOKEN_ID=ak-... \
  --from-literal=MODAL_TOKEN_SECRET=as-... \
  --from-literal=MODAL_ENVIRONMENT=dev

# 3. Deploy CRDs + manager. The pod reads creds on first boot, and provisions its
#    own webhook cert + caBundle at startup — no cert step of your own.
make deploy IMG=<your-registry>/nebula:<tag>
```

No restart is needed — everything the manager consumes exists before it boots.
If you instead created a Secret *after* the manager was already running, restart
it to pick up the change:
`kubectl rollout restart deployment/nebula-controller-manager -n nebula-system`.

A declarative Secret manifest for GitOps workflows lives at
`config/manager/modal-credentials.example.yaml` (not applied by kustomize — copy
and fill it in, or template it with your secret manager).

To tear everything down:

```bash
make undeploy      # remove the manager
make uninstall     # remove CRDs
```

---

## Verifying the deployment

```bash
# Manager is running.
kubectl -n nebula-system get pods

# Providers registered (look for "registered provider" / "skipping … registration").
kubectl -n nebula-system logs deploy/nebula-controller-manager | grep -i provider

# Virtual nodes exist, one per registered provider.
kubectl get nodes -l nebula.inftyai.com/provider

# Kubelet serving CSR reached Approved,Issued — only with --kubelet-serving-tls-bootstrap.
kubectl get csr \
  -l app.kubernetes.io/name=nebula,app.kubernetes.io/component=kubelet-serving-certificate

# Webhook TLS is wired: the caBundle matches the serving cert Secret.
diff <(kubectl get secret nebula-webhook-server-cert -n nebula-system -o jsonpath='{.data.tls\.crt}') \
     <(kubectl get mutatingwebhookconfiguration nebula-mutating-webhook-configuration \
         -o jsonpath='{.webhooks[0].clientConfig.caBundle}') \
  && echo "webhook caBundle matches serving cert"
```

A pool referencing an unregistered provider shows it plainly:

```bash
kubectl get nodepools
# NAME       STATUS   STRATEGY   PROVIDERS   AGE
# gpu-pool   False    Ordered    modal,aws   2m

# Inspect the condition reason and message when STATUS is False.
kubectl get nodepool <name> -o jsonpath='{.status.conditions[?(@.type=="Ready")]}'
# Ready=False / UnknownProvider means that provider's creds are missing or wrong.
```

---

## Smoke test

The checks above only prove the manager is healthy. To confirm a provider can
actually launch — **this starts a real GPU instance and costs money**:

```bash
kubectl apply -f config/samples/nodepool.yaml
kubectl apply -f config/samples/sandbox.yaml

kubectl get sandbox sample -w      # Pending → Initializing → Ready
kubectl describe sandbox sample    # events name the provider, region and instance type

kubectl delete -f config/samples/sandbox.yaml   # terminates the instance
```

Both samples are commented with what the fields mean and which accelerator shapes
actually resolve. If the box never reaches Ready, check your provider GPU quota
(on a new AWS account it is often 0, and On-Demand and Spot are separate limits).
