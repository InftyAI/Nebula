# Provisioning workflow: provision first, bind last

Status: **in progress**.

How Nebula creates an instance for a Pod, and when the Pod is bound to it. It is the foundation for
queueing support: priority, fairness and preemption all need a workload that survives a capacity
refusal.

- **Instance**: the provider's machine (an EC2 instance, a RunPod pod, a Modal sandbox, a Pod in a
  remote cluster). Not the Kubernetes Pod, which exists once for the whole workload.
- **Attempt**: one try at provisioning a Pod on one candidate. One NodeClaim, one instance.

## 1. Why

Today placement removes the gate as soon as it has chosen a provider, the scheduler binds the Pod to
that provider's virtual node, and only then does virtual-kubelet's `CreatePod` call `Provision`. If
the provider refuses, the Pod is already bound, and a binding cannot be undone, so it is marked
Failed. A Job counts that against its `backoffLimit`, a bare Pod is simply gone, and a retry is a
new Pod with no place in any queue.

> **Provision first, bind last.** The instance is created while the Pod is still gated. The gate is
> removed only once the provider has committed a GPU.

Removing the gate is the point of no return: Kubernetes never lets a gate be added back. So the bind
starts only when nothing that can fail remains.

```
 Pod created (gated) ─────────────── stays Pending ───────────────────────────────┐
   attempt 1: NodeClaim #1 → RunPod refuses → Refused → torn down                 │
   attempt 2: NodeClaim #2 → Modal accepts  → Allocating → GPU assigned → Allocated
                                                                     │            │
                                                                     ▼            │
                                              remove gate + bind  ◄───────────────┘
                                              virtual-kubelet adopts → Running
```

One Pod, any number of attempts behind it, one live NodeClaim at a time.

## 2. NodeClaim phases

The NodeClaim is the teardown ledger and the attempt record.

| Phase | Meaning | Billing |
|---|---|---|
| `Provisioning` | create sent, no instance confirmed | no |
| `Allocating` | instance exists, no GPU yet | no (Modal excepted, §6) |
| `Allocated` | instance exists, GPU committed | opens here |
| `Refused` | the provider said no capacity | closes |
| `Terminating` / `Terminated` | as today | |

- Synchronous providers (AWS, RunPod) go from `Provisioning` straight to `Allocated` or `Refused`.
- `Refused` is brief: the claim is deleted at once, its finalizer tears down whatever the create
  made, and placement starts the next attempt.
- A request error, as opposed to a capacity refusal, fails the Pod as today. There is no `Failed`
  phase.

Each fact is written where it first exists:

| Fact | Written by |
|---|---|
| `instanceID` | the Provisioner, from `Provision`'s answer; never from the Pod |
| `Allocating`, `Allocated`, `Refused` | the Provisioner and the poll loop, before bind |
| `Terminating`, `Terminated` | the NodeClaim controller, from the Pod |
| readiness | nobody: it lives on the Pod only |

After bind nothing changes: the poll loop writes the Pod's status, as today.

## 3. The Provisioner

A controller in the manager, beside placement. Placement keeps choosing the candidate and creating
the NodeClaim; it just stops removing the gate.

```
on NodeClaim Provisioning:
    pod := the claim's Pod; stop if it is gone or deleting
    resolve the Pod's env and pull credential
    res, err := provider.Provision(ctx, pod, req)
      capacity error  → Refused, record the block
      other error     → Pod Failed
      res.Reserved    → Allocated, id recorded
      otherwise       → Allocating, id recorded
```

- **On `Refused`** the claim is deleted, and its deletion re-queues the Pod in placement. The new
  block steers it to the next candidate, or it waits gated when every candidate is blocked.
- **One live claim per Pod.** A new attempt starts only after the previous claim is fully deleted,
  so a claim name never names two instances.

### Env, before bind

virtual-kubelet used to resolve the Pod's env just before `CreatePod`. The Provisioner now does it,
before `Provision`:

- With virtual-kubelet's resolver, called through the claim's virtual node, which already holds the
  Secret, ConfigMap and (empty) Service listers. Until virtual-kubelet exports it
  (`nodeutil.PopulateEnvironmentVariables`, proposed upstream), it is copied in `pkg/podenv`.
- Once only: the PodController sets `SkipDownwardAPIResolution`. After bind it only adopts, so a
  second pass could only fail a Pod whose instance is already running.
- `spec.nodeName` is empty before bind, so the Provisioner sets it to the claim's virtual node on
  its copy first. `status.hostIP` and `status.podIP` have no value before bind and stay refused.

Env is resolved per attempt, so a Secret rotated between attempts reaches the next one.

## 4. Bind

```
on NodeClaim Allocated:
    if the Pod is gone or deleting, or its UID is not the claim's:   delete the claim; stop
    if the virtual node is not Ready, or a credential is still minting:   wait
    remove the gate, pin the node, POST pods/binding
```

- **Bind on `Allocated`, not on Ready.** Waiting for Ready would stretch the billed, gated window
  and hide start-up failures behind the gate; those belong on the bound Pod.
- **Nebula posts the binding itself**, to a pinned node, so a kube-scheduler that binds first can
  only choose the same node.

## 5. virtual-kubelet adopts

virtual-kubelet calls `GetPod` first, then `UpdatePod` if it returned a Pod and `CreatePod` if not.
So adoption lives in `GetPod`, on first bind and after a restart alike:

```
GetPod, tracking map cold:
    claim missing, not Allocated, or another Pod's UID   → nil
    provider.Get(claim's instanceID) fails                → a stub Pod and the error
    instance missing, or not this claim's                 → nil
    otherwise                                             → track it, return it

CreatePod (GetPod returned nil):   Pod Failed, "instance lost before start"
```

- **Never nil on an error**: virtual-kubelet ignores `GetPod`'s error, and a nil Pod would make it
  call `CreatePod`, failing a healthy Pod.
- **By the claim's ID, not by name**: claim names can collide across namespaces, recorded IDs
  cannot.

Status, logs, exec and `DeletePod` are unchanged.

## 6. Billing

Billing follows when the provider starts charging us, the GPU being held, not the bind.

- It opens in the same write that records `Allocated`, which also stamps `allocatedAt`.
- **Modal** is the exception: its SDK does not say when a GPU was assigned, so its queue time is
  billed until that is readable.

## 7. Leak safety

**The NodeClaim, with its finalizer, exists before its instance can, and goes only after the
instance is confirmed gone.** The Pod may go first.

| Risk | Defence |
|---|---|
| Pod deleted while gated | The claim is deleted with it; the finalizer terminates the instance. No virtual-kubelet needed. |
| A refused create left an instance | `Refused` is torn down before the next attempt starts. |
| An instance appears after teardown looked | The finalizer is not released while a `Provision` is in flight. |

## 8. Asynchronous provisioning

The contract of `Provision` changes for every provider:

> `Provision` returns as soon as the provider has accepted or refused the create. It never waits for
> a GPU. `Reserved` says whether capacity is already committed; the poll loop observes the rest.

The poll loop's existing `List` now also feeds claims whose Pod is not bound yet:

| `List` shows, for an `Allocating` claim | Claim becomes |
|---|---|
| `Provisioning` | stays `Allocating`; `Refused` once `maxProviderQueue` has passed |
| `Pending`, `Running` or `NotReady` | `Allocated` |
| `Failed` | classified like a `Provision` error |
| absent, past a short grace | `Refused` |

A provider that can block until capacity arrives may implement `AllocationWaiter`
(`WaitAllocated(ctx, id, region) error`), so a queued attempt does not wait a tick. The poll writes
the same answer if the waiter is lost.

AWS, RunPod and the `kubernetes` provider already comply. Modal does not: it blocks on minting a
credential until a GPU is assigned. Under the contract it creates the sandbox and returns, its
`List` reports a queued sandbox as `Provisioning`, and the credential is minted after `Allocated`,
with `ProvisionRequest.MintCredential`, for Pods that have ports.

## 9. Rollout

One release for every provider: nothing is deployed until the whole change has landed, so there is
no per-provider switch and no legacy path. Check first that no adapter's `Provision` needs something
only virtual-kubelet sets up, in particular the `kubernetes` provider's Secret reflection.

## 10. Open questions

1. `maxProviderQueue` defaults per provider.
2. Which Modal signal says a GPU is assigned, and whether minting for a placed sandbox returns at
   once.
3. Should a Pod wait indefinitely when every candidate stays closed, or fail after a pool's
   `maxPendingDuration`?
