# Provisioning workflow: provision first, bind last

Status: **in progress**. Landed: the NodeClaim is created with its finalizer (#183), `Bound` renamed
to `Allocated` (#184). Everything else is not implemented yet.

How Nebula creates an instance for a Pod, and when the Pod is bound to it. It is the foundation
for queueing support — priority, fairness and preemption all need a workload that survives a
capacity refusal, and today it cannot — and it makes provisioning asynchronous for every provider.

Terms:

- **Instance** — the provider's machine: an EC2 instance, a RunPod pod, a Modal sandbox, a real
  Pod in a remote cluster. Not the Kubernetes Pod, which exists once for the whole workload.
- **Attempt** — one try at provisioning a Pod on one candidate. One NodeClaim, one instance.
- **Scope** — `{provider, accelerator type:count, tier, region}`, the key the blocklist uses.

## 1. Why the workflow has to change

Today placement removes the gate as soon as it has chosen a provider. The scheduler binds the Pod
to that provider's virtual node, and only then does virtual-kubelet's `CreatePod` call `Provision`
(`pkg/vnode/handler.go`). If the provider refuses, the Pod is already bound — and **a binding cannot
be undone** — so it is marked Failed. Consequences:

- A Job counts the failure against its `backoffLimit`: a shortage can fail a Job whose code never ran.
- A bare Pod with no owner is simply gone.
- A retry, when there is one, is a **new** Pod: new name, new UID, no place in any queue.

> **Provision first, bind last.** The instance is created while the Pod is still gated. The gate
> is removed only once the provider has committed a GPU.

The provider interface barely changes: the same `Provision`, called earlier and by a different
caller, with a non-blocking contract (§9).

## 2. Two phases: provision and bind

| | Provision phase | Bind phase |
|---|---|---|
| Purpose | Get a GPU committed somewhere | Attach the Pod to where the GPU is |
| Pod | Gated, Pending | Gate removed → bound → Running |
| NodeClaim | `Provisioning → Allocating → Allocated` | `Allocated`; the binding itself is on the Pod (`spec.nodeName`) |
| Reversible | **Yes**: tear down, try another candidate | **No** |
| On failure | Capacity → next candidate or wait; request error → fail | Should not fail (§5) |

**The point of no return is removing the gate**: Kubernetes never lets a gate be added back, and
does not allow `nodeName` while gates remain. So the bind phase starts only when nothing that can
fail remains — the GPU committed, the instance id and credential recorded.

```
 Pod created (gated) ──────────────────── stays Pending throughout ──────────────────────┐
   attempt 1: NodeClaim #1 (Provisioning) → RunPod refuses → Refused → torn down         │
   attempt 2: NodeClaim #2 (Provisioning) → Modal accepts  → Allocating                  │
                                          → GPU assigned   → Allocated                   │
                                                             │ bind phase                │
                                                             ▼                           │
                                     remove gate + pin node + bind  ◄────────────────────┘
                                     virtual-kubelet GetPod adopts instance → Running
```

One Kubernetes Pod; any number of attempts behind it; one live NodeClaim at a time.

## 3. NodeClaim phases, and who writes them

The NodeClaim stays the durable teardown ledger and also becomes the attempt record. Today's
`Bound` means "an external instance EXISTS" and is where billing opens; it splits in two:

| Today | New | Meaning | Teardown guard | Billing |
|---|---|---|---|---|
| `Provisioning` | `Provisioning` | unchanged: create sent, no instance confirmed | grace window (as today) | no |
| `Bound` | `Allocating` | instance exists, **no GPU yet** | **yes** — it exists | no — except Modal today (§7) |
| `Bound` | `Allocated` | instance exists, GPU committed | yes | **opens here** |
| — | `Refused` | the provider said no capacity | yes, until torn down | closes |
| `Terminating` | `Terminating` | unchanged | | |
| `Terminated` | `Terminated` | unchanged | | |

```
                ┌──────────────► Refused ──► claim deleted → teardown → next attempt
                │                  ▲
 Provisioning ──┼──► Allocating ───┘ (maxProviderQueue spent)
                │        │
                │        ▼
                └──► Allocated ──► bind phase ──► Pod runs ──► Terminated

 any phase ──► Terminating (Pod deleted) ──► claim deleted after teardown
```

The names follow the existing `Terminating` / `Terminated` pattern, and avoid "queued" (the future
queue), "pending" (a Pod phase, and an `InstanceState` meaning *after* capacity) and "placed"
(placement, which chooses the provider).

- Synchronous providers (AWS, RunPod) go from `Provisioning` straight to `Allocated` or `Refused`.
- `Refused` is brief: the claim is deleted at once so its finalizer tears down whatever the create
  made, and the next attempt's claim can take the same name.
- There is no `Failed` phase. A request error fails the Pod; the claim ends through `Terminating` /
  `Terminated` like any other.
- Readiness is not a phase. It is the claim's recorded instance state (`Running` / `NotReady`).

### Who writes what

Today the NodeClaim learns everything second-hand: the poll loop writes the provider's answer into
the **Pod's** status, and the NodeClaim controller *infers* the claim's phase from the Pod
(`desiredPhase`) and copies the instance id from a Pod annotation (`recordInstanceID`). That cannot
work once the instance exists before the Pod is bound — a gated Pod has no status for
virtual-kubelet to write. So each fact is written first where it first exists:

```
before bind:  Pod (gated) ──► NodeClaim ──► instance      the claim is the record; the Pod has no status yet
              instance ──(poll)──► NodeClaim              Provisioning → Allocating → Allocated → ungate
after bind:   instance ──(poll)──► Pod                    status and readiness, as today
              Pod ──────────────► NodeClaim               only how the claim's life ends
```

Each fact has one source for the claim's whole life:

| Fact | Source | Written to the claim by |
|---|---|---|
| `instanceID` | `Provision`'s answer | Provisioner, never from a Pod annotation |
| `Provisioning` → `Allocating` → `Allocated`, `allocatedAt` | the provider, before bind | Provisioner and poll loop |
| `Refused` | the provider, before bind | Provisioner and poll loop |
| `Terminating` | the Pod's deletion — a request | NodeClaim controller |
| `Terminated` | the Pod going terminal, after bind | NodeClaim controller |
| readiness | the provider, after bind | nobody: the Pod only |

- `recordInstanceID` goes; the `instance-id` annotation stays on the Pod for logship and users.
- `desiredPhase` becomes `phaseFromPod`: seen → `Provisioning`, deleting → `Terminating`, finished → `Terminated`.
- Phases only move forward. Three writers can touch a claim, so a phase write carries a
  `resourceVersion` precondition and is recomputed on conflict.
- After bind nothing changes: the poll → Pod path, its re-emit drift correction, and readiness
  never touching the claim. The claim stays a teardown ledger, not a status mirror.

One Modal Pod, start to finish:

| Time | What happens | NodeClaim | Pod |
|---|---|---|---|
| 0s | user creates the Pod | `Provisioning` | Pending, gated |
| 1s | the Provisioner creates the sandbox | `Allocating` | Pending: "waiting for a GPU at Modal" |
| 40s | poll sees a GPU assigned | `Allocated` — billing starts | gate removed, bound |
| 55s | poll sees the sandbox running | unchanged | Running |
| 2h | user deletes the Pod — a request | `Terminating` | Terminating |
| 2h+5s | teardown confirms the sandbox gone | deleted | gone |

## 4. The Provisioner

A controller in the manager, beside placement. It owns everything between "a candidate was chosen"
and "a GPU is committed".

```
on NodeClaim Provisioning (and finalizer present):
    pod  := the claim's Pod; stop if it is gone or deleting
    env, auth := resolve the Pod's env and imagePullSecrets
    res, err := provider.Provision(ctx, pod, req{ClaimName, Region, Tier, Egress, env, auth})
    switch:
      err is capacity (ErrNoCapacity / quota / timeout)  → Refused, record the block
      err is anything else                               → Pod Failed (as today)
      res.Reserved                                       → Allocated,   id recorded
      !res.Reserved                                      → Allocating,  id recorded

on NodeClaim Allocated, Pod has ports, no credential persisted yet:
    res := provider.Provision(ctx, pod, req{..., MintCredential: true})
    persist the credential where persistCredential writes it today
```

- **Placement** keeps choosing the candidate and creating the NodeClaim (`ensureClaim`); it just
  **stops removing the gate**.
- **On `Refused`**, the NodeClaim controller deletes the claim and its finalizer tears down anything
  the create made. Placement watches the claims it creates (mapped back through `spec.podRef`), so
  the deletion re-queues the Pod at once. Its rule stays level-triggered — a gated Pod with no live
  claim gets a new attempt — and the new block steers it to the next candidate, or it waits gated
  as it does today when every candidate is blocked.
- **One live NodeClaim per Pod.** A new attempt starts only after the previous claim is fully
  deleted — the serialization `ensureClaim` already applies between incarnations. It keeps claim-name
  identity safe (RunPod names its instance by the claim) at the cost of one teardown per failover.

### Env and credentials, before bind

Both used to be resolved after bind; the Provisioner now resolves them.

- **The pull credential** moves as-is: `resolveRegistryAuth` already reads `imagePullSecrets`.
- **Env** needs kubelet semantics. virtual-kubelet's resolver is
  `internal/podutils.PopulateEnvironmentVariables`, which Go will not let another module import, so
  it is **copied** (`pkg/podenv`, #187) until virtual-kubelet releases
  `nodeutil.PopulateEnvironmentVariables` (proposed upstream). The Provisioner calls it through the
  claim's virtual node, which already holds the Secret, ConfigMap and (empty) Service listers.
- **One resolution only.** The PodController sets `SkipDownwardAPIResolution`: after bind it only
  adopts, so a second pass could only fail a Pod whose instance is already running. This also frees
  the copy from tracking virtual-kubelet's version.
- Must keep working (#162): Secret and ConfigMap references, `metadata.*` fieldRefs, the Indexed Job
  completion index, service-link variables. None depends on the binding.
- Depends on the binding: `spec.nodeName` is empty before bind, so the Provisioner sets it on its
  copy to the claim's virtual node first. `status.hostIP` / `status.podIP` have no value before
  bind and stay refused, even once virtual-kubelet supports them (9d76cc93).

Env is resolved per attempt, so a Secret rotated between attempts reaches the next one.

## 5. The bind phase

```
on NodeClaim Allocated:
    pod := the claim's Pod
    if pod is gone or deleting:              delete the claim → teardown; stop
    if pod.UID != claim.spec.podRef.uid:     stop (a newer incarnation; the stale claim is reaped)
    if the provider's virtual node is not Ready:              wait — the Pod can still be redirected
    if the Pod has ports and no credential is persisted yet:  wait — the Provisioner is minting it
    remove the gate, pin nodeSelector to the virtual node, POST pods/binding
```

- **Bind on `Allocated`, not on Ready.** Waiting for Ready would stretch the billed, gated window and
  hide image and start-up failures behind the gate; those belong on the bound Pod, as today.
- **Nebula posts the binding itself.** The node is pinned, so a kube-scheduler that binds first can
  only choose the same node.
- **A stalled bind** past a short deadline fails the Pod and tears the instance down.

## 6. virtual-kubelet's `GetPod` adopts

virtual-kubelet asks `GetPod` before it calls `CreatePod`, and calls `UpdatePod` instead when `GetPod`
returns a Pod. With the instance created before bind, `GetPod` is where adoption happens, on first
bind and after a restart alike:

```
GetPod(pod), tracking map cold:
    nc := claimFor(pod)
    if nc is missing, not Allocated, or nc.Spec.PodRef.UID != pod.UID:   return nil (nothing to adopt)
    inst, err := provider.Get(nc.Status.InstanceID, nc.Spec.Region)
    if err:                                    return a stub Pod with the error
    if inst == nil || inst.ClaimName != claim: return nil
    track it, return it

CreatePod(pod):   reached only when GetPod returned nil
    Failed ("instance lost before start") — bound, so it cannot go back
```

- **Never nil on an error.** virtual-kubelet ignores `GetPod`'s error and calls `CreatePod` on a nil
  Pod, which would now fail a healthy Pod. The stub keeps today's behaviour.
- **Adopt by the claim's ID, not by name.** `instanceByClaim` (List, matched on claim name) goes:
  claim names collide across namespaces (`util.ClaimName`), the recorded ID does not.

- Moves out to the Provisioner: the pool and egress lookup, env and credential resolution, the
  `Provision` call, blocklist recording, provision metrics, `persistCredential`.
- `UpdatePod` and `GetPodStatus` are unchanged: after bind the poll loop writes the Pod (§3).
- Unchanged: logs, exec, and `DeletePod`, which still calls `Terminate` ahead of the backstop.

## 7. Billing

Billing follows **when the provider starts charging us** — the GPU being held — not the bind, which
would miss the Allocated-to-bind window and, if a bind failed, the whole instance.

- Accrual opens at `Allocated`, today's `Bound` renamed; `stampAccrualStart` is unchanged.
- Billing opens **in the same write that records `Allocated`**. Today the controller opens it on its
  next reconcile, so a Pod deleted or finished before that reconcile is never billed: a rare race,
  accepted until the provision-first refactor lands.
- `status.provisionedAt` is renamed **`status.allocatedAt`**: stamped once on entering `Allocated`.
  It starts the dashboard's OpenCost estimate; no Prometheus metric reads it.
- `billingRate`'s "bill a `Terminating` claim only if billing was open" check moves to
  `lastAccruedAt`, which is stamped in the same patch that opens billing.
- **Modal** is the exception: we bill its queue time today because its Go SDK does not say when a
  GPU was assigned, so its accrual opens before `allocatedAt` until `started_at` is readable. The
  gap between the two is that known overcharge.

## 8. Leak safety

The invariant: **the NodeClaim, with its finalizer, exists before an instance can exist, and is
removed only after that instance is confirmed gone.** The Pod may go first.

| Risk | Defence |
|---|---|
| Pod deleted while gated | The claim self-deletes once its Pod is gone; the finalizer terminates by id or `FindByClaim` (`reconcileDelete`). Needs no virtual-kubelet. |
| Pod deleted before the finalizer lands | **New.** `ensureClaim` creates the claim bare and the finalizer is added later — a leak once provisioning precedes bind. Create the claim **with** `TerminateInstanceFinalizer`; the Provisioner refuses a claim without it. |
| A refused create that made an instance | `Refused` is torn down before the next attempt; one live claim per Pod enforces the order. |
| An instance that appears after teardown looked | The finalizer is not released while a `Provision` for the claim is still in flight, so teardown looks only once the create has answered. No orphan sweeper: the claim brackets the instance. |
| `Allocating` instance whose Pod vanishes | `Allocating` earns the teardown guard, so it is reclaimed at once, not after the grace window. |

## 9. Asynchronous provisioning

No separate interface: the **contract of `Provision` changes for every provider**.

> `Provision` returns as soon as the provider has **accepted or refused** the create. It never
> waits for a GPU. `Reserved` says whether capacity was already committed; the poll loop observes
> the rest.

### Observing results

No new provider calls. Each provider's poll loop already calls `List` once per tick, indexed by
claim name; it now also feeds the claims whose Pods are not bound yet:

| What `List` shows for an `Allocating` claim | Claim becomes |
|---|---|
| `InstanceProvisioning` (exists, no capacity yet) | stays `Allocating`; `Refused` once `maxProviderQueue` has passed since `creationTimestamp` |
| `Pending` / `Running` / `NotReady` | `Allocated`, stamping `allocatedAt` |
| `Failed` with a reason | classified like a `Provision` error: capacity → `Refused` and a block; otherwise failed |
| absent, claim younger than a short grace | unchanged — a fresh create may not be listed yet (as `storeSeq` guards today) |
| absent after the grace | `Refused`; teardown still runs `FindByClaim` |

- The bind phase and the mint react to the phase change through the NodeClaim watch, not the next tick.
- **A callback, so a queued attempt does not wait a tick.** A provider that can block until an
  unreserved instance gets its capacity implements an optional `AllocationWaiter`
  (`WaitAllocated(ctx, id, region) error`). For an unreserved result the Provisioner runs one waiter
  per attempt, capped per provider, and writes `Allocated` or `Refused` the moment it returns; the
  poll writes the same fact if the waiter is lost to a restart or over the cap. Modal's waiter is
  today's mint wait (`CreateConnectToken`) moved off `Provision`; the `kubernetes` provider could
  watch its remote Pod. `Provision` itself stays one method.
- The callback replaces `CreatePod`'s `recordClaim`, the fast path #185 added: `recordClaims` in the
  poll stays the only other writer of a claim's pre-bind facts. The end state should drop
  `recordClaims` and `claimsSnapshot` too, once the Provisioner and waiter own those facts: matching List by claim name is
  ambiguous when a name outlives its instance (RunPod EXITED, a draining `kubernetes` Pod).
- One snapshot per provider per tick serves every claim; a second poller or a `Get` per claim
  would multiply the calls providers rate-limit.
- The loop may tick faster (say 5s) only while some claim of that provider is `Allocating`.

### Where each adapter stands

| Provider | `Provision` today | Under the contract |
|---|---|---|
| `kubernetes` | Creates the remote Pod and returns; `Reserved` = already scheduled | compliant |
| RunPod | Synchronous create, fails fast on no capacity | compliant |
| AWS | Instant CreateFleet; sweeps the region's zones on capacity errors, bounded at 2 min | compliant — quick yes/no answers, not a queue wait |
| Modal | Creates the sandbox, then blocks on `mintCredential` until a GPU is assigned | **changes** |

### Modal

1. **Create the sandbox and return `Reserved=false`, without minting.** The poll loop moves the
   claim to `Allocated` once `List` shows the GPU assigned. **Prerequisite:** today `List` reports a
   queued sandbox as `Pending` (or `Running` without a probe), which the contract reads as committed
   capacity. Modal's `List` must first report it as `InstanceProvisioning`, like the `kubernetes`
   adapter does for an unscheduled Pod; until then the poll would bill the queue and bind too early.
2. **Mint after allocation**, when minting no longer waits. Today a repeat `Provision` returns no
   credential, because a second mint strands whoever holds the first token. Here there is no first
   mint, so the Provisioner calls `Provision` once more with `ProvisionRequest.MintCredential` for an
   `Allocated` claim whose Pod has ports and whose credential was never persisted. Only the
   Provisioner knows that, so the request carries it.
3. A portless Pod never asks, which removes today's "minted, then dropped" token.
4. A restart while queued adopts the sandbox; nothing was minted, so nothing is stranded.

`MintCredential` is the only change to the interface's types.

### What this removes

- Modal's blocking wait, and with it any need for per-provider worker pools: every call is
  short. Bounding attempts in flight per scope belongs to queueing support; the Provisioner
  counts them for it.
- `ProvisionTimeout` as a capacity wait. It becomes a short bound on one call; **`maxProviderQueue`**
  bounds the time in `Allocating`, from the claim's `creationTimestamp`. No new timestamp field.

## 10. Observability

- `nebula_provision_phase_duration_seconds{provider,phase}` and `nebula_bind_duration_seconds`
- `nebula_allocated_unbound` (gauge) — instances billing while their Pod is gated; ~0
- The Pod's gated reason says which attempt it is on and what it is waiting for.

## 11. Rollout

One release, for every provider at once: nothing is deployed until the whole change has landed,
so there is no per-provider switch and no legacy path to keep alive. Placement stops ungating; the
Provisioner calls the non-blocking `Provision`; the poll loop writes unbound claims; the bind phase
ungates on `Allocated`; `GetPod` adopts. The only adapter work is Modal's.

- **User-visible rename.** `Bound` disappears from `kubectl get nodeclaims` and from the `phase` label
  of the NodeClaim metrics (#173, #175); the dashboard's queries change in the same PR.
- **Upgrade.** A startup migration rewrites existing claims: `Bound` → `Allocated`, `provisionedAt`
  → `allocatedAt`. For one release `provisionedAt` stays in the schema, deprecated, as a read
  fallback; the next release removes it.
- **Check first** that no adapter's `Provision` needs something only virtual-kubelet sets up — in
  particular the `kubernetes` provider's `Reflector`, which mirrors Secrets into its remote cluster.

## 12. Decisions this overturns

- **"Provision failures stay terminal."** Capacity refusals retry; request errors still fail.
- **"VK owns provisioning."** The Provisioner owns attempts; virtual-kubelet adopts, runs, observes,
  serves logs/exec and tears down.
- **"A repeat `Provision` returns no credential"** — except when asked with `MintCredential`.

## 13. Open questions

1. `maxProviderQueue` defaults per provider.
2. Which Modal signal says a GPU is assigned, for `List` to report `InstanceProvisioning` until
   then (§9, step 1); and confirm that minting for a placed sandbox returns at once.
3. Should a Pod wait indefinitely when every candidate stays closed, or should a pool set
   `maxPendingDuration` after which it fails?
