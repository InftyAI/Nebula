# Status

How an external instance's lifecycle becomes Kubernetes status. There are three
layers, and each one deliberately knows less than the one below it:

```
provider API (EC2 states, Modal exit codes, ...)
        |  each adapter's toState
        v
InstanceState                 Provisioning | Pending | Running | NotReady | Failed | Terminated
        |  Provision (instanceID, Allocated), then the poll loop (applyObservation)
        v
NodeClaim.status              Ready condition, endpoint, phase
        |  pkg/vnode/status.go applyClaim
        v
Pod.status                    phase + reason + Ready condition, endpoint annotation
```

The narrowing is the point. `InstanceState` is a closed set so the control plane never
branches on a provider name. The NodeClaim records it as conditions, and the Pod is derived
from the claim, never the other way round: the poll loop writes the claim first, and a
failed write leaves the Pod as it was until the next tick. The claim takes from the Pod only
what the Pod is the source of: that it was seen, and that it is being deleted.

- [Pod and NodeClaim status](#pod-and-nodeclaim-status)
- [Provider mappings](#provider-mappings)
  - [AWS](#aws)
  - [Modal](#modal)
  - [RunPod](#runpod)
  - [fake](#fake)
- [Logs and exec](#logs-and-exec)
- [What is not observable](#what-is-not-observable)
- [The readiness deadline](#the-readiness-deadline)

---

## Pod and NodeClaim status

The NodeClaim is the instance's record: its state, address and how it ended, written by the
virtual node's poll loop. The Pod is the runtime surface users watch, derived from it.

| instance | claim `Ready` | claim phase | Pod phase / reason |
|---|---|---|---|
| gated (the Provisioner's message on `PodScheduled`) | — | `Provisioning` | `Pending` / `SchedulingGated` |
| `Provisioning` (no capacity yet) | `False` / `Provisioning` | `Provisioning` | `Pending` / `Provisioning` |
| `Pending` (booting) | `False` / `Initializing` | `Allocated` | `Pending` / `Initializing` |
| `Running` | `True` / `Running` | `Allocated` | `Running` / `Running`, Ready |
| `NotReady` | `False` / `NotReady` | `Allocated` | `Running` / `Running`, not Ready |
| listed `Failed` with a cause | `False` / `ProvisionFailed` | `Terminated` | `Failed` / `ProvisionFailed` |
| listed `Failed` | `False` / `Failed` | `Terminated` | `Failed` / `Failed` |
| never ready within the deadline | `False` / `ReadinessTimeout` | `Terminated` | `Failed` / `ReadinessTimeout` |
| missing from `List` | `False` / `Terminated` | `Terminated` | `Failed` / `Terminated` |

Phase `Terminated` says the instance ended, and `Ready`'s reason and message say how. The
condition's `lastTransitionTime` records when the instance became ready, and when it stopped.

Two endings have no instance report behind them, so the virtual node writes the Pod and the
NodeClaim controller records `Terminated` from it, with `Ready=False` and reason `Terminated`
(the Pod keeps the specific one):
`CreatePod` failing a bound Pod with nothing to adopt (`ProvisionFailed`), and `DeletePod`
(`Succeeded` / `Terminated`).

An ending is written once and freezes the record: a later report cannot revive an instance
its Pod already ended on.

`Running` also sets `Ready=True`. `Allocated` is written from the provider's answer,
never read off the Pod: by `Provision` before the gate comes off, and by the poll loop.
While the Pod is gated its status carries no phase of ours; the `PodScheduled`
condition's message says what the Provisioner is waiting on. A Pod carrying a
`DeletionTimestamp` maps to `Terminating` from any non-terminal phase. When the served
Pod is ABSENT: once the claim has any phase, it deletes itself and the terminate
finalizer runs; before that, it waits `placementGracePeriod` first.

The instance's address lives on its NodeClaim (`status.endpoint`); the Pod's endpoint
annotation is a copy, so a reader that must trust it reads the claim, which only Nebula
writes. It is recorded on whichever path first knows the address, which differs by
provider and is independent of phase. A provider that mints a connect URL at create time
(Modal) has it from `Provision`, which records it with the instance id, after the Secret
holding the matching bearer token was written; the virtual node copies it onto the Pod
when it adopts the instance, so the endpoint is on the Pod before it is `Running`, and a
restart before the bind loses nothing. A provider whose address only exists once the
instance boots (AWS's public DNS name) reports it through `List()`: the poll loop writes it
to the claim, and onto the Pod only once that write succeeds. An address that moves
replaces the old one; an empty report never clears it.

`Provision` returns `(id, reserved, error)`. `reserved` means the provider committed
capacity, not merely accepted the request: AWS always does (`CreateFleet` with
`FleetTypeInstant` is synchronous), RunPod always does for the same reason (`POST
/pods` allocates a host before it answers, and a shortage comes back as an error), a
Modal sandbox does once its GPU is placed. Only a reserved instance makes the claim
`Allocated` and lets the Pod bind. An unreserved one records its id, and the poll loop
settles the claim from `List`: a state past `Provisioning` makes it `Allocated`, a refusal or
a missing instance ends it, and the Provisioner then deletes it so placement tries again.

Important details:

- `Allocated` means an instance EXISTS at the provider, not that the workload is
  ready. It is the teardown guard: a later Pod disappearance is trusted as real
  teardown, not cache lag, and is reclaimed with no grace period.
- A booting instance is `Allocated` too — just as real and just as billable as a
  serving one. There is no `Initializing` claim phase; readiness is the `Ready`
  condition's. The Pod reasons are declared once as `PodReason*` in `api/v1alpha1`, since
  the claim's `Ready` reason carries the same values.
- Only `Provisioning` fails to earn the guard. If the Pod is absent then, the
  controller waits `placementGracePeriod` (15 seconds) before deleting an orphaned
  claim. An unreserved instance reads `Provisioning` even though it exists, so it
  gets the grace window rather than immediate reclaim — safe either way, because
  teardown resolves the instance from `List()`, not from the reason.
- `NodeClaimStatus.InstanceID` is recorded on a best-effort basis. The finalizer
  prefers it when present, but can still recover by matching provider instances
  by claim name through `List()`.
- NodeClaim does not mirror logs, restarts or container state: one state per instance,
  as the provider reports it, is all it records.

---

## Provider mappings

Every adapter narrows its own vocabulary to `InstanceState` in a `toState`
function. Two rules hold across all of them:

- **`Running` means reachable, not merely started.** A provider reports
  `InstanceRunning` only once the instance has passed whatever readiness bar it
  can observe, because `InstanceRunning` becomes Pod `Running` + `Ready=True`,
  which is what Kubernetes counts toward a Deployment's ready replicas. Advancing
  early would report a Deployment as serving while none of its boxes can be
  reached.
- **Unknown states map to `Pending`, never to a terminal state.** A status string
  the adapter does not recognize means the poll loop keeps watching. Guessing
  `Terminated` would strand a live, billing instance.

### AWS

Two independent axes: the EC2 instance-state name from `DescribeInstances`, and
the 2/2 reachability checks, which need a separate `DescribeInstanceStatus` call
folded in by `List` (`StatusChecksPassed`).

| `ec2State` | checks | `InstanceState` | Pod |
|---|---|---|---|
| `pending` | — | `Pending` | `Pending` / `Initializing` |
| `running` | not ok | `Pending` | `Pending` / `Initializing` |
| `running` | 2/2 ok | `Running` | `Running` / `Ready=True` |
| `shutting-down`, `terminated` | — | `Terminated` | `Failed` / `Terminated` |
| `stopping`, `stopped` | — | `Terminated` | `Failed` / `Terminated` |
| anything else | — | `Pending` | `Pending` / `Initializing` |

- EC2 flips an instance to `running` a minute or two before its checks clear, so
  `running` alone is not reachable — hence the second call. If
  `DescribeInstanceStatus` fails (commonly a missing `ec2:DescribeInstanceStatus`
  IAM grant, which is a *separate* permission from `DescribeInstances`), `List`
  still returns the instances with `StatusChecksPassed` false, so they hold at
  `Pending`. That failure is logged precisely because it is otherwise invisible:
  every healthy instance stays stuck at `Pending` forever.
- `stopped` is treated as gone, not as a distinct state: a stopped instance is not
  serving the workload, and the ledger's recovery model is delete-and-recreate.
- **There is no queueing.** Provisioning uses a `CreateFleet` *instant* request,
  which is synchronous — the response carries either an instance id or the
  reason it could not launch. A capacity shortfall is an error
  (`ErrNoCapacity`/`ErrSpotCapacity`) that drives AZ/region/tier failover, not a
  pending instance. So an AWS instance that exists is always allocated; `pending`
  vs `running`-without-checks are both "booting", and both are `Allocated`. This is why
  `Provision` always returns `reserved` — the Pod can go straight to `Initializing`.
- **No `Failed` case.** Impaired status checks and `StateReason` are not consumed,
  so an instance that failed to boot currently reads as `Terminated` (looks like a
  clean teardown) or holds at `Pending`. See
  [What is not observable](#what-is-not-observable).

### Modal

One sandbox per NodeClaim. Modal exposes far less than EC2, so the adapter has
only two signals and has to record a third fact itself.

| signal | `InstanceState` | Pod |
|---|---|---|
| `Poll` → nil (live), readiness confirmed | `Running` | `Running` / `Ready=True` |
| `Poll` → nil (live), readiness not confirmed | `Pending` | `Pending` / `Initializing` |
| `Poll` → exit `0`, `137`, `124` | `Terminated` | `Failed` / `Terminated` |
| `Poll` → any other exit code | `Failed` | `Failed` / `Failed` |
| absent from `List` | `Terminated` | `Failed` / `Terminated` |

- `Poll` answers exactly one question: **has the process exited?** It returns
  `nil` for a sandbox that is queued, pulling its image, attaching GPUs, booting,
  or up-but-not-ready — all of it. Readiness cannot come from `Poll`.
- Readiness comes from `WaitUntilReady`, which **blocks** and returns early only
  to say "ready" — never to say "not ready". Its timeout is a budget, not a hint,
  and the cost is dominated by per-call setup (task-id lookup plus a fresh TLS
  gRPC dial to the task's own router), measured at ~16s cold versus ~100ms warm.
  It therefore cannot be called on the read path: `observe` runs once per sandbox
  per poll tick, so a truthful budget would serialize ~16s per sandbox, and a
  short budget returns a deadline regardless of the truth. Instead one background
  waiter per sandbox does the blocking call and latches the result; `observe`
  reads the latch without blocking. The latch is set only on a CONFIRMED answer
  (`err == nil`, or `FailedPrecondition` meaning "no readiness probe configured"),
  so an ambiguous error can never promote a sandbox that is still coming up.
- The latch does **not demote**: a probe that passes and later starts failing
  leaves the sandbox `Running`. `Poll` still catches process exit, so death is
  observed; sickness is not.
- Readiness only exists if the sandbox was created with a probe, and Modal's
  control plane does not expose that fact back through the Go SDK — so the adapter
  records it at create time in the `ProbeTagKey` tag. The tag tracks whether Modal
  actually RECEIVED a probe, not whether the Pod declared one: a Pod probe with a
  named port or an unsupported handler cannot be expressed as a Modal probe and is
  dropped, and tagging those would claim a readiness signal that does not exist. A
  sandbox with no probe is reported ready as soon as it is live, which is the
  honest answer — Modal has no readiness concept without one.
- Pod probes map onto Modal's exec and TCP probes only. `httpGet` degrades to a
  TCP probe on its port; `periodSeconds` becomes the probe interval.
- **Logs are readable through `kubectl logs`.** Modal implements the optional
  `provider.LogStreamer` (`SandboxLogs` merges the sandbox's stdout and stderr into
  one stream), so the sandbox console reaches kubectl over the kubelet log route.
  Two Modal-specific limits: the stream always replays from the sandbox's FIRST byte
  (there is no seek, which is why `--tail` is served by buffering — see
  [kubelet-api.md](kubelet-api.md#what-logs-honour-and-the-one-heuristic)), and v2
  sandboxes report stdio as unsupported, which surfaces as an
  error rather than an empty stream.
- **Exit codes are lossy.** The control plane's result carries eight statuses
  (`SUCCESS`, `FAILURE`, `INIT_FAILURE`, `INTERNAL_FAILURE`, `TERMINATED`,
  `TIMEOUT`, `IDLE_TIMEOUT`, unspecified) and the SDK collapses all of them into
  one int before the adapter sees it. The split above is therefore inference, and
  deliberately conservative: only a clean exit plus the two codes Modal
  substitutes for a non-exit outcome (`137` terminated, `124` timeout) count as
  gone; any other nonzero exit is a failure. A workload that genuinely exits `137`
  is indistinguishable from a Modal termination, so this can understate a failure
  but never invent one — and it cannot affect teardown, which reclaims by asking
  the provider what exists.
- **Modal DOES queue**, unlike AWS: `Sandboxes.Create` returns an id immediately
  and the sandbox then waits for capacity, potentially for minutes on a large GPU
  shape. It is `Allocated` and billing throughout. So `Provision` returns
  `reserved=false` for a fresh sandbox and the Pod holds at `Provisioning` until the
  first poll tick. An *adopted* sandbox has been observed, so a `running` one is
  known to be reserved. See below for why queued is not reported distinctly.

### RunPod

One RunPod Pod per NodeClaim, read through REST v2's `status`, which (unlike v1's
`desiredStatus`) is the state the Pod has *reached*.

| `status` | `InstanceState` | Pod |
|---|---|---|
| `RUNNING` | `Running` | `Running` / `Ready=True` |
| `PROVISIONING`, `STARTING` | `Pending` | `Pending` / `Initializing` |
| `EXITED`, `TERMINATED` | `Terminated` | `Failed` / `Terminated` |
| `ERROR` | `Failed` | `Failed` |
| anything else | `Pending` | `Pending` / `Initializing` |
| absent from `List` | `Terminated` | `Failed` / `Terminated` |

- **There is no readiness concept beyond `RUNNING`.** RunPod has no probe, so "started"
  is the strongest signal available; a container that is up but not yet serving reads
  `Running`. Contrast Modal, which has a real probe and latches it.
- **There is no queueing**, as with AWS: `POST /v2/pods` allocates a host before it
  answers, and a shortfall is a synchronous error (`ErrNoCapacity`) that drives region
  failover. So `Provision` always returns `reserved`.
- **`EXITED` hides crashes.** It covers a clean exit and a crash alike, with no exit
  code, so a workload that died reads as `Terminated`, indistinguishable from teardown.
- **OnDemand only.** v2 has no interruptible tier, so nothing is reclaimed and the
  default poll cadence applies.
- **Identity rides the Pod name**, not tags: RunPod Pods have none, so a Pod is named
  after its claim (`<namespace>-<pod>`) and `List` reads the name back as the claim.
  There is no ownership marker, so **the account must be dedicated to Nebula**: a Pod
  someone else names like a claim is adopted and later terminated. A Pod whose name
  would exceed RunPod's 191-character cap is refused at `Provision` rather than
  truncated — two truncated claims would collide onto one Pod.
- The endpoint is **derived, not read back**: `https://<podID>-<port>.proxy.runpod.net`
  is known at create time, so it is published at adoption like Modal's, but with
  no token — that proxy is unauthenticated. Every TCP port is exposed as `/http`, so a
  raw-TCP service is not reachable through it; UDP and SCTP ports are not exposed.
- **Neither `kubectl logs` nor `kubectl exec` works yet.** v2 streams logs over SSE
  (`/v2/pods/{id}/logs`), which a `LogStreamer` could wrap; the only way into a
  container is SSH, so exec answers NotFound.

### fake

The in-memory e2e provider reports `InstanceRunning` as soon as an instance is
created, and so always reserves. It exists to exercise the placement and teardown
paths without a real backend, so it has no boot or readiness phase to model.

---

## Logs and exec

Both are read paths onto a live instance rather than status, and they share one
transport, so they live in [docs/kubelet-api.md](kubelet-api.md): how the manager serves
the kubelet routes, the trust model on that port, and which `kubectl logs` and `kubectl
exec` options are honoured.

## What is not observable

Documented so the coarseness is not mistaken for a bug.

**Modal: queued vs. booting.** A sandbox waiting for capacity and one actively
starting up are both reported `Pending` / `Initializing`: the Pod reads
`Provisioning` until the first poll tick (≤15s), then `Initializing` for the rest of
both, so that one reason covers queueing and booting alike. Every public signal was
measured and none carries the boundary:

| signal | distinguishes queued from booting? |
|---|---|
| `Poll` | No — both are the unspecified status → `nil` |
| `WaitUntilReady` | No — one bit, and only ever the positive one |
| `SandboxGetTaskId` | No — a task id is assigned ~400ms after create, long before boot |

Modal's control plane does know (`SandboxInfo` carries the task state and a
`ReadyAt` stamp) but the Go SDK builds its sandbox objects from ids alone and
keeps the control-plane client private. If a future SDK exposes `SandboxInfo`,
both this gap and `ProbeTagKey` and the readiness latch all become unnecessary.

The mislabel is cosmetic today: the only consumer of the reason is the claim's
teardown guard, and both `Provisioning` and `Initializing` reclaim correctly —
`Provisioning` after the grace window, `Initializing` immediately — because
teardown resolves the instance from `List()`, not from the reason.

**AWS: failed vs. gone.** `toState` has no `InstanceFailed` case, so an instance
that failed to boot is reported as `Terminated` or holds at `Pending`. Unlike the
Modal exit-code inference, the signal here is available and authoritative:
`DescribeInstanceStatus` reports `impaired` for both status checks, and the
instance carries a `StateReason` that separates "we stopped it" from "it died".

**Neither provider reports preemption.** `InstanceState` has no `Preempted`
value, and an instance's disappearance says only that it is gone, not why — so
`Terminated` is the neutral, accurate answer rather than a claim about a provider
reclaim. This is also why `NodeClaimPhase` has no `Preempted`.

**Readiness has no intermediate rung.** `applyState` welds phase, the `Ready`
condition, and container readiness into one atomic write, so in Nebula
`PodRunning` implies `Ready=True` implies all containers ready. The readiness bar
lives entirely in each adapter's `toState`; a Pod is never `Running` but
not-ready.

---

## The readiness deadline

A readiness signal that never arrives is the one failure nothing else bounds: the instance
exists, the provider reports nothing wrong, and the Pod sits at `Initializing` billing a GPU
forever. So ten minutes (`defaultReadyDeadline`) after an instance is first observed
`InstancePending`, one still reporting it goes `Failed` / `ReadinessTimeout`.

The clock starts at `Initializing`, not at `Provision` — that call has its own deadline and
can legitimately run for minutes. Any other state resets it, so a demoted instance gets a
fresh budget.

The poll loop records `ReadinessTimeout` on the claim, with `Terminated`, and the Pod fails from
it. That is the whole action; teardown and replacement are the ordinary terminal-Pod path (reap
→ `DeletePod` → `Terminate`, then the owner places a replacement).

- **The reason is not `Failed`.** The provider never reported a failure, so it points at the
  workload's probe rather than the instance.
- **A bare, un-owned Pod is not reaped**, so nothing terminates its instance — the one
  terminal reason where the Pod is dead and the instance alive. It leaked before too, by
  never going terminal at all.
- **Replacement is unbounded**, one provision per ten minutes: a replacement Pod carries no
  lineage from the one it replaced, so there is nowhere to keep the count.
- **A manager restart grants a fresh budget**, the clock being in memory. Persisting it would
  fail a healthy Pod on every restart.

There is no flag, and ten minutes is deliberately far longer than any legitimate boot,
because the deadline cannot tell "never ready" from "still queued for a GPU" (both are
`InstancePending` — see [queued vs. booting](#what-is-not-observable)): a Pod killed while
queued only sends its replacement to the back of the same queue.
