// Package provider defines the abstraction every compute provider (Modal, AWS, ...)
// implements — the one narrow seam between Nebula's provider-agnostic control plane and
// the heterogeneous cloud APIs underneath.
//
// Region IS modeled, as one axis of the placement candidate and of BlockScope, but it
// stays OPTIONAL: an empty region means "let the provider place freely", a normal mode
// (the cheapest one on Modal). Zone is not modeled — AWS's CreateFleet already spreads
// across a region's AZs and no NeoCloud exposes zones. Region vocabularies differ per
// provider, and the pool speaks group tokens ("us") on top, so translation lives behind
// ResolveRegions rather than in the control plane.
//
// Design rules:
//   - The Pod is the source of truth for the workload shape. Provision reads
//     image/command/env/ports/resources off it; the control plane never re-encodes that.
//   - Provider quirks are declared via Capabilities and handled here, never leaked into
//     the control plane.
//   - Detection is poll-based everywhere (no provider pushes preemption reliably), so
//     List must return every instance in as few calls as possible.
package provider

import (
	"context"
	"fmt"
	"io"
	"maps"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	coreinformers "k8s.io/client-go/informers/core/v1"
	"k8s.io/client-go/kubernetes"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

// Provider is one compute-provider backend. Implementations are registered by name
// (matching NodePool.spec.providers[].name and the ProviderLabel on the virtual
// node). All methods must be safe for concurrent use.
type Provider interface {
	// Name is the stable identifier, e.g. "runpod".
	Name() string

	// Capabilities declares provider quirks so the control plane can behave
	// generically instead of branching on provider name.
	Capabilities() Capabilities

	// --- Lifecycle -------------------------------------------------------

	// Provision creates exactly one external instance for the Pod, which is the source of
	// truth for the whole workload shape: the implementation reads
	// image/command/env/ports/cpu/memory off pod.Spec, and the accelerator type+count via
	// util.AcceleratorRequest (then MapAccelerator). The request carries only what the Pod
	// cannot express: the chosen capacity tier and the claim identity.
	//
	// It returns the instance id, whether capacity is RESERVED, and any minted connect
	// credential. Reserved means the provider committed real capacity, not merely accepted
	// the request — two different guarantees an id alone cannot express:
	//
	//   - AWS reserves in its API: an *instant* CreateFleet is synchronous, so an id means EC2
	//     found capacity and the instance is booting; a shortfall is an error.
	//   - Modal's create does not — it accepts a sandbox whose GPU may stay queued for minutes
	//     — so its adapter WAITS on a later call that Modal holds until a worker is assigned.
	//
	// Callers use it for honest status: an unreserved instance is not yet initializing, so
	// its Pod stays at the provisioning reason. It says nothing about readiness, which is
	// observed later through List/Get. reserved=false still carries the full teardown
	// obligation; a provider that cannot tell the two apart returns true.
	//
	// Idempotency: if an instance already exists for req.ClaimName (encoded in the
	// provider's naming scheme, since most lack tags), return that id rather than creating
	// a second. Such a call returns NO credential — the original cannot be re-read.
	Provision(ctx context.Context, pod *corev1.Pod, req ProvisionRequest) (ProvisionResult, error)

	// Terminate destroys the instance by id. Must be idempotent — terminating an
	// already-gone instance returns nil, so the finalizer that guarantees no paid instance
	// leaks can retry safely.
	//
	// region is needed for providers that cannot infer it from the instance id (AWS) only.
	Terminate(ctx context.Context, instanceID, region string) error

	// Get returns the current state of one instance, or (nil, nil) if it no
	// longer exists (treat absence as terminated).
	//
	// region is as in Terminate, and matters more here: absence is read as terminated, so a
	// provider that had to search and searched the wrong place reports a live instance dead.
	Get(ctx context.Context, instanceID, region string) (*Instance, error)

	// List returns every instance Nebula owns on this provider, in as few API calls as
	// possible (ideally one). This is the engine of the poll loop: since no provider pushes
	// events, preemption and termination are detected by an instance disappearing or
	// changing state here. A claim whose ownership or state could not be established
	// can be returned with ErrObservationUnavailable so other claims can still advance.
	List(ctx context.Context) ([]Instance, error)

	// FindByClaim returns the instance for claimName that still holds resources (a stopped
	// one included), or (nil, nil) if none. It is teardown's lookup for an instance whose id
	// was never recorded, so it should cost one filtered call where the provider has one.
	//
	// region is the claim's (NodeClaim.Spec.Region), the one Provision launched into.
	FindByClaim(ctx context.Context, claimName, region string) (*Instance, error)

	// --- Catalog ---------------------------------------------------------

	// Offerings returns the price/availability rows this provider can serve, feeding the
	// optimizer's {provider,accelerator,capacityType} -> {price,avail} table. The caller
	// caches and refreshes it; an implementation may combine a static catalog with a live
	// availability probe.
	Offerings(ctx context.Context) ([]Offering, error)

	// --- Translation -----------------------------------------------------

	// MapAccelerator translates a canonical accelerator request (type + count) into the
	// provider ids that can serve it: the PRIMARY first, then interchangeable alternates.
	//
	// Count is part of the key because on some providers the GPU count is baked into the
	// offering: on AWS (L4, 1) and (L4, 8) are different instance types (g6.xlarge vs
	// g6.48xlarge) and so distinct capacity pools. A provider that attaches an arbitrary
	// count to one offering (Modal) ignores count. ok=false means no id for that pair.
	//
	// Most of the system uses ids[0], the PRIMARY, because failover keys a capacity block
	// on it: requests sharing a capacity pool must return the same primary, and ones that
	// do not must differ. The alternates broaden a SINGLE launch (AWS's fleet spans
	// instance types so EC2 lands on whichever has capacity) but never widen the
	// blocklist — an alternate running dry does not disable the primary.
	MapAccelerator(canonical string, count int32) (providerAcceleratorIDs []string, ok bool)

	// ResolveRegions resolves a pool's declared region constraint (ProviderSpec.Regions)
	// into the concrete regions placement may walk, in this provider's own vocabulary —
	// only the provider knows its geography:
	//
	//   - nil/empty  => unconstrained: every region this provider serves.
	//   - a GEOGRAPHY ("us", "eu", "ap" — see Geographies) => its regions here.
	//   - anything else => a literal region name, passed through UNVALIDATED.
	//
	// Narrowing with narrowTo restricts the result to regions within the specified geographies.
	//
	// An empty result means no candidate: placement skips this provider. A provider that
	// can place without a region returns [""] for it — one candidate, unpinned.
	ResolveRegions(declared, narrowTo []string) []string

	// ClassifyProvisionError maps a Provision error to the granularity at which
	// the failing placement should be blocklisted. This keeps failover precise:
	// a "no H100 capacity" error blocks only {provider, H100, capacityType, region},
	// while an auth/quota error blocks the whole provider. See BlockScope.
	//
	// accelerator and region are the two request facts the error does not carry, both ""
	// when absent (a CPU-only Pod, a region-simple provider). The provider returns the
	// COMPLETE scope; no caller assembles one piecemeal afterwards.
	ClassifyProvisionError(err error, accelerator, region string) BlockScope
}

// LogStreamer is the OPTIONAL half of a provider: one instance's console output, which is
// what makes `kubectl logs` work. A backend with no console history simply does not
// implement it, and the virtual node answers NotFound.
//
// The returned stream must:
//
//   - start at the instance's FIRST byte, not at "now";
//   - FOLLOW until the instance exits, ctx is cancelled, or Close;
//   - MERGE stdout and stderr (the kubelet API has one stream);
//   - release everything on Close, which the caller always calls.
//
// A missing instance must return an error, never an empty stream — silence reads as
// "the workload logged nothing".
//
// No options here: --follow/--tail/--limit-bytes are applied by pkg/vnode/logs.go so
// every provider behaves the same and no adapter can quietly ignore one.
type LogStreamer interface {
	Logs(ctx context.Context, instanceID string) (io.ReadCloser, error)
}

// ClaimObserver is an optional scoped observation for adopting a Pod after a restart.
// A nil result confirms absence only when the error is also nil.
type ClaimObserver interface {
	GetByClaim(ctx context.Context, claimName string) (*Instance, error)
}

// RegionAccelerators is OPTIONAL, for a provider whose regions do not all offer the same
// accelerators. MapAccelerator answers for the provider as a whole; placement asks this per
// region and skips one that cannot serve the request, rather than learning so from a failed
// placement. A provider without it serves in every region what MapAccelerator says.
type RegionAccelerators interface {
	ServesAcceleratorIn(canonical, region string) bool
}

// Executor is the other OPTIONAL half: run one command inside a live instance, which is
// what makes `kubectl exec` work. A backend with no way in (no agent, no SSH key) does
// not implement it, and the virtual node answers NotFound.
//
// Exec only STARTS the command; the caller pumps the streams and waits. That keeps the
// copy loop in pkg/vnode/exec.go, so stdin EOF, output draining and exit-code reporting
// are identical for every provider and no adapter can quietly get one wrong.
//
// ctx covers the START ONLY, and the caller bounds it — an interactive shell outlives it
// by hours. So the returned Process must not tie its streams or Wait to ctx, or a long
// exec would die the moment the start budget ran out.
type Executor interface {
	Exec(ctx context.Context, instanceID string, cmd []string, opts ExecOptions) (Process, error)
}

// Reflector is OPTIONAL. A provider implements it to copy the home cluster's Secrets and
// ConfigMaps to where its instances run, so they can reference them by name. The virtual node
// calls Reflect once, before its informers start; Reflect returns immediately and keeps
// reflecting until ctx is done.
type Reflector interface {
	Reflect(ctx context.Context, home ReflectSources) error
}

// ReflectSources is what a Reflector reads the home cluster through: the virtual node's own
// informers, so nothing is cached twice, and a client for recording Events.
type ReflectSources struct {
	Client     kubernetes.Interface
	Secrets    coreinformers.SecretInformer
	ConfigMaps coreinformers.ConfigMapInformer
	Namespaces coreinformers.NamespaceInformer
}

// ExecOptions is what the client asked for that the provider must know at start time.
// Everything else about the command is in cmd.
type ExecOptions struct {
	// TTY asks for a pseudo-terminal, so the command believes it is interactive and line
	// editing works (`kubectl exec -it`). A provider that cannot allocate one still runs
	// the command: a shell without a TTY beats no shell.
	TTY bool
}

// Process is one command running inside an instance. The caller always calls Close.
type Process interface {
	// Stdin is the command's input; closing it is how the command sees EOF. Nil when the
	// provider cannot write stdin, which makes the exec output-only.
	Stdin() io.WriteCloser
	// Stdout is the command's output — under a TTY, everything it writes.
	Stdout() io.Reader
	// Stderr is separate error output, or nil when there is none to separate. Nil is the
	// normal case under a TTY, where one terminal carries both.
	Stderr() io.Reader
	// Wait blocks until the command exits and returns its exit code. A non-zero code is
	// the command's own answer, NOT a failure — err is for "we could not find out".
	Wait(ctx context.Context) (int, error)
	// Close releases the streams and whatever connection carried them. It must unblock a
	// parked Read/Write, so a disconnected client cannot leave the transport running.
	Close() error
}

// ProvisionRequest carries what a provider cannot read off the Pod: the placement decisions
// (tier, region), the claim identity, and the one part of the workload whose value is not in
// the Pod — env behind a reference. Everything else — image, command, ports, cpu/memory,
// accelerator type and count — comes from the Pod, the single source of truth.
type ProvisionRequest struct {
	// ClaimName is the NodeClaim name; providers without native tags encode it
	// into the instance name so List/Terminate can find the instance later.
	ClaimName string
	// CapacityType is the tier the optimizer chose (Spot/OnDemand) — a decision that has
	// nowhere to live on the Pod.
	CapacityType nebulav1alpha1.CapacityType
	// Region is the ONE candidate placement chose, exactly as this provider's own
	// ResolveRegions minted it, opaque to the control plane: only that adapter parses it.
	// Usually one concrete region (AWS "us-east-1"), which is what lets a capacity failure
	// blocklist just that region; Modal encodes several for its own scheduler, and RunPod
	// keeps a geography token that it expands to data centers at create time.
	//
	// Empty means "no region constraint".
	Region string
	// Egress is the pool's outbound policy, or nil for Open. Placement has already checked
	// that this provider can enforce it (Capabilities.SupportsEgressPolicy), so an adapter
	// receiving a restrictive policy must apply it or fail the Provision — never silently
	// drop it, which would leave the workload on the open internet under a policy that says
	// otherwise. Resolved from the NodePool at provision time, never from the Pod, which
	// the workload's own owner can patch (see vnode.Handler.egressFor).
	Egress *nebulav1alpha1.EgressPolicy
	// Env is the container's environment, fully RESOLVED (see Env). A provider forwards it and
	// never re-reads the Pod's env, which holds references it cannot follow.
	//
	// Resolved by the caller (pkg/vnode): reading a Secret needs cluster access an adapter
	// deliberately lacks, and kubelet precedence should be implemented once.
	Env Env
	// RegistryAuth authenticates the pull of the container image, from the Pod's
	// imagePullSecrets; nil is an anonymous pull. Resolved by the caller (pkg/vnode) for the
	// same reason as Env — it names a Secret an adapter cannot read.
	RegistryAuth *RegistryAuth
}

// String redacts Env so a ProvisionRequest can be logged safely — nothing stops a future
// log.Info("...", "req", req). Key names print, since they are in the Pod spec already and
// are what makes a "wrong env" report actionable; only values are withheld.
func (r ProvisionRequest) String() string {
	return fmt.Sprintf("ProvisionRequest{ClaimName:%s CapacityType:%s Region:%s Egress:%s Env:%s "+
		"RegistryAuth:%s}",
		r.ClaimName, r.CapacityType, r.Region, r.Egress.ModeOrOpen(), r.Env, r.RegistryAuth)
}

// Env is a container's resolved environment: literals plus everything envFrom/valueFrom
// referenced, merged in kubelet precedence (envFrom in listed order, then env overriding it).
// It is split by how a value must be handled, and each variable is in exactly one part,
// decided by the source whose value won.
//
// SECRET-BEARING, and the reason it redacts itself: never log Secrets, never put them on a
// Pod or in an error string, the same rule as ProvisionResult.ConnectToken. Config is
// redacted too, since a literal can hold a secret as well. The zero value is no env.
type Env struct {
	// Config is literals, ConfigMap values and fieldRefs.
	Config map[string]string
	// Secrets is the values that came from a Secret.
	Secrets map[string]string
}

// All is every variable, for a provider that ships the environment one way. The parts never
// share a key, so nothing is lost. SECRET-BEARING, like Secrets.
func (e Env) All() map[string]string {
	if len(e.Config) == 0 && len(e.Secrets) == 0 {
		return nil
	}
	out := make(map[string]string, len(e.Config)+len(e.Secrets))
	maps.Copy(out, e.Config)
	maps.Copy(out, e.Secrets)
	return out
}

// String redacts both parts: key names print, values never do.
func (e Env) String() string {
	return fmt.Sprintf("{Config:%s Secrets:%s}", RedactedEnv(e.Config), RedactedEnv(e.Secrets))
}

// GoString implements fmt.GoStringer so %#v is redacted too.
func (e Env) GoString() string { return e.String() }

// GoString implements fmt.GoStringer so %#v is redacted too.
func (r ProvisionRequest) GoString() string { return r.String() }

// ProvisionResult is what one Provision call produced. A struct rather than more
// positional returns because the credential below is delivered ONCE, and a value that can
// only be observed here deserves a name.
type ProvisionResult struct {
	// InstanceID is the provider's id for the instance. Non-empty on success, and
	// carrying the full teardown obligation from that moment on.
	InstanceID string
	// Reserved is whether the provider committed actual capacity, as opposed to
	// merely accepting the request. See Provision.
	Reserved bool
	// ConnectURL and ConnectToken are the credential for reaching the instance — an address
	// plus the bearer token authenticating against it, which is all a consumer needs:
	//
	//	curl -H "Authorization: Bearer $token" $url
	//
	// Returned here and ONLY here: minting is one-shot with no read-back (Modal's
	// CreateConnectToken returns a DIFFERENT token each call). The caller must persist it
	// durably — the virtual kubelet writes both to a Secret — or it is gone. Empty when
	// the instance needs no credential, or on an idempotent re-Provision.
	//
	// The TOKEN is a SECRET: never log it, never put it on the Pod (annotations are
	// readable with `get pod` and unencrypted in etcd), never in an error string.
	//
	// ConnectURL is not secret, and is NOT Instance.Endpoint even when they agree: this is
	// the one-shot create path, while the endpoint is observed, so it is what reports an
	// address that only exists after boot and survives a manager restart.
	ConnectURL   string
	ConnectToken string
}

// String redacts ConnectToken so a ProvisionResult can be logged safely: the compiler
// cannot stop a future log.Info("...", "result", res), so %v/%s go through here. The URL is
// not secret and prints as-is.
func (r ProvisionResult) String() string {
	return fmt.Sprintf("ProvisionResult{InstanceID:%s Reserved:%t ConnectURL:%s ConnectToken:%s}",
		r.InstanceID, r.Reserved, r.ConnectURL, redacted(r.ConnectToken))
}

// GoString implements fmt.GoStringer so %#v is redacted too.
func (r ProvisionResult) GoString() string { return r.String() }

// Capabilities declares provider quirks as data, so the control plane filters
// and behaves generically rather than branching on provider name.
type Capabilities struct {
	// SupportsStop is true if instances can be stopped/resumed (RunPod: false —
	// lifecycle is create/terminate only).
	SupportsStop bool
	// SupportsSpot is true if the provider offers interruptible capacity.
	SupportsSpot bool
	// SupportsEgressPolicy is true if the provider can enforce NodePoolSpec.Egress on the
	// instances it creates. False means placement SKIPS this provider for any pool that
	// restricts egress, rather than provisioning something with open internet access under
	// a policy that says otherwise (AWS: false — its instances land in the default VPC, so
	// enforcement needs security-group egress rules and no NAT, not one API field).
	SupportsEgressPolicy bool
	// SupportsCPUOnly is true if the provider runs a Pod with no accelerator.
	SupportsCPUOnly bool
	// MaxDiskGiBPerPod is the most local disk the provider can give one Pod; placement skips it
	// for a Pod whose ephemeral-storage asks for more. Each Pod gets its own, so two Pods at the
	// limit both fit. Zero means no known limit. AWS: gp3's 16 TiB less the AMI root. Modal:
	// 512, a sandbox's fixed quota, which it cannot raise.
	MaxDiskGiBPerPod int
	// NativeTags is true if the provider has real instance tags/labels; when
	// false, identity is encoded in the instance name (RunPod: false).
	NativeTags bool
	// PreemptionNotice is the advance warning before a spot reclaim; zero means
	// none (RunPod: 0 — abrupt, detected only by polling).
	PreemptionNotice time.Duration
	// PollInterval is how often the virtual node re-lists this provider to catch
	// changes nobody pushes: Pending→Running, preemption, external teardown. Per
	// provider because a spot-heavy backend wants reclaims noticed fast while an
	// OnDemand-only one can poll lazily. Zero means the vnode default (15s).
	PollInterval time.Duration
	// ProvisionTimeout bounds a single Provision call end to end, so a provider that
	// retries across capacity pools internally (AWS tries each AZ) gives up in time for
	// the outer region failover to run. It bounds the launch attempt, not "the workload
	// became healthy" — that stays the poll loop's job. Zero means no deadline beyond
	// the caller's context; single-pool providers (Modal) leave it zero.
	ProvisionTimeout time.Duration
}

// ServesCapacityTier reports whether the provider can deliver tier. Only Spot is ever refused:
// an OnDemand-only provider (Modal) has no interruptible tier, so placing a Spot candidate
// there would stamp CapacityType=Spot on the Pod, hand it to an adapter that drops the field,
// and bill OnDemand rates for capacity the user asked to be cheap — with no error or event
// revealing the substitution. Skipping lets the pool's next tier take over ([Spot, OnDemand]
// still lands on Modal, now truthfully labelled), and a Spot-only pool leaves the Pod visibly
// unplaceable rather than quietly overcharged.
//
// The empty tier is "the provider's default", which every provider serves, so it passes.
func (c Capabilities) ServesCapacityTier(tier nebulav1alpha1.CapacityType) bool {
	return tier != nebulav1alpha1.CapacitySpot || c.SupportsSpot
}

// ServesEgress reports whether the provider can enforce policy. Open needs no enforcement,
// so every provider serves it; anything else needs SupportsEgressPolicy.
//
// Load-bearing for a different reason than ServesCapacityTier: a provider that drops the
// field would put the workload on the open internet while the pool claims containment.
// Skipping makes that visible — an AWS-only pool asking for Blocked leaves the Pod
// unplaceable instead of silently unprotected.
func (c Capabilities) ServesEgress(policy *nebulav1alpha1.EgressPolicy) bool {
	return !policy.RestrictsEgress() || c.SupportsEgressPolicy
}

// ServesDisk reports whether the provider can give one Pod diskGiB of local disk (see
// MaxDiskGiBPerPod).
// Skipping, not provisioning short: a workload given less than it asked for fails when its
// writes run out, long after placement could have chosen another provider.
func (c Capabilities) ServesDisk(diskGiB int) bool {
	return c.MaxDiskGiBPerPod == 0 || diskGiB <= c.MaxDiskGiBPerPod
}

// Instance is the provider-agnostic view of one external instance, as observed.
type Instance struct {
	ID        string
	ClaimName string // recovered from the naming scheme (for tag-less providers)
	State     InstanceState
	// CapacityType reflects how the instance was provisioned, when known.
	CapacityType nebulav1alpha1.CapacityType
	// Region is where the instance actually lives, in the provider's own
	// vocabulary. Empty for region-simple providers that do not report one.
	Region string
	// Endpoint is the reachable address once ready (e.g. SSH host:port). It is not
	// secret, so unlike the connect credential it rides the level-triggered read path
	// and is re-reported on every tick.
	Endpoint string
	// Err, for InstanceFailed, is why, classified like a failed Provision: a provider sentinel
	// (ErrNoCapacity, ErrSpec) decides what is blocked, in the provider's own words. Nil is the
	// instance's own failure, which blocks nothing. ErrObservationUnavailable means
	// the claim could not be observed. Its state is unset and placement is unaffected.
	Err error
}

// redacted renders a secret's presence without its value.
func redacted(s string) string {
	if s == "" {
		return ""
	}
	return "[REDACTED]"
}

// RedactedEnv renders an env map's shape — size and key names, sorted so two logs of the
// same map read alike — with every value withheld: keys are in the Pod spec, values may
// come from a Secret. Exported because every adapter carrying a resolved environment needs
// this in its own String(), and a second implementation is a second chance to leak.
func RedactedEnv(m map[string]string) string {
	if len(m) == 0 {
		return "{}"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return fmt.Sprintf("{%d keys: %s}", len(keys), strings.Join(keys, ","))
}

// InstanceState is the provider-agnostic lifecycle state, normalized from each
// provider's own status strings.
type InstanceState string

const (
	// InstanceProvisioning: the instance exists (it has an id and must be terminated), but no
	// capacity is allocated to it yet, e.g. a real pod Karpenter has not given a node.
	InstanceProvisioning InstanceState = "Provisioning"
	// InstancePending: created but not yet reachable/ready.
	InstancePending InstanceState = "Pending"
	// InstanceRunning: up and reachable.
	InstanceRunning InstanceState = "Running"
	// InstanceNotReady: running, but not ready (a failing readiness probe, a crash loop). The
	// Pod shows Running with Ready=False, and the readiness deadline fails it if it stays
	// unusable that long.
	InstanceNotReady InstanceState = "NotReady"
	// InstanceTerminated: gone (also the mapping for "absent from List").
	InstanceTerminated InstanceState = "Terminated"
	// InstanceFailed: entered a terminal error state; Instance.Err says why, if the provider
	// knows. An unreserved instance never placed on capacity is Failed with the refusal.
	InstanceFailed InstanceState = "Failed"
)

// Offering is one row of the price/availability catalog. The price/availability
// lookup seam and the embeddable catalog-backed base (Name/Offerings/default
// MapAccelerator) live in the pkg/provider/catalog package, alongside the
// concrete CSV catalog, so all catalog-shaped types share one home.
type Offering struct {
	AcceleratorType string
	CapacityType    nebulav1alpha1.CapacityType
	PricePerHour    float64
	Available       bool
	// Region is the provider region this row prices, in the provider's own
	// vocabulary (e.g. AWS "us-east-1"). Empty when a provider's catalog is not
	// region-partitioned; a region-aware provider emits one row per {accelerator,
	// capacityType, region}.
	//
	// Empty here is about PRICING, and says nothing about whether the provider has a
	// region axis at all — the two are independent. Modal has neither. RunPod prices
	// every data center alike, so its rows carry no region, yet region IS a real
	// placement axis for it (a pool's regions become RunPod dataCenterIds). AWS's rows
	// are blank for a third reason: its per-region truth is probed live rather than
	// hand-maintained.
	Region string
	// AcceleratorID is this provider's own name for what serves the canonical
	// AcceleratorType (AWS "p5.48xlarge" for H100) — the lookup data MapAccelerator
	// returns. Unset when the mapping is identity (Modal names its GPUs like the
	// canonical types) and catalog.Base's default MapAccelerator is used.
	AcceleratorID string
	// GPUCount is how many accelerators the AcceleratorID provides. It matters where the
	// count is baked into the offering: on AWS you pick an instance type with a fixed GPU
	// count (T4x1 = g4dn.xlarge, T4x8 = g4dn.metal), so the mapping key is
	// (AcceleratorType, GPUCount) and each accelerator appears once per count. Left 0 by
	// providers that take the count as a parameter (Modal).
	GPUCount int32
}

// DenyPolicy is how much of a provider a failed placement excludes, from widest to narrowest.
type DenyPolicy string

const (
	// DenyAll excludes every candidate of the provider: a credential that serves all of
	// them stopped working. Still scoped to this one provider; it never spans providers.
	DenyAll DenyPolicy = "All"
	// DenyRegion excludes every accelerator and capacity type in BlockScope.Region: a
	// failure of that region alone, such as one kubernetes cluster's access entry.
	DenyRegion DenyPolicy = "Region"
	// DenyCandidate excludes the failing candidate: BlockScope.Accelerator at its
	// CapacityType in its Region, so failover can route around just what failed.
	DenyCandidate DenyPolicy = "Candidate"
	// DenyWorkload excludes the candidate, as DenyCandidate, for BlockScope.Workload only: the
	// candidate refused that workload's spec, which says nothing about anyone else's.
	DenyWorkload DenyPolicy = "Workload"
)

// BlockScope is how narrowly a failed placement is excluded, matched to what actually
// failed. The zero scope blocks nothing: it is the ONLY such signal, so every block names
// its Deny policy, and the fields below are read only as that policy says.
//
// The scope is built in two places: the adapter classifies from the error alone (which
// knows the region but not the accelerator, a property of the request), and the vnode
// handler supplies the accelerator from the failing Pod.
type BlockScope struct {
	Deny DenyPolicy
	// Accelerator, for DenyCandidate, is the request's POOL identity (type:count), not the
	// provider's SKU id, so a block stays confined to what ran out: an L4:8 shortage must
	// not exclude L4:1. Always an exact match: "" is a CPU-only Pod's, never every
	// accelerator.
	Accelerator string
	// CapacityType, for DenyCandidate: empty => every capacity type.
	CapacityType nebulav1alpha1.CapacityType
	// Region, for DenyRegion and DenyCandidate: that region only, so a shortage there does
	// not disqualify another. Exact like Accelerator: "" matches only candidates without a
	// region, such as a Modal create spanning several, never the region-pinned ones.
	Region string
	// Workload, for DenyWorkload: the Pod's util.WorkloadKey, so replicas share one block and
	// a changed template starts clean.
	Workload string
}
