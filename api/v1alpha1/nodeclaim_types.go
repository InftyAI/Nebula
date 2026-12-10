package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NodeClaimSpec is the durable identity of one external instance: who it serves,
// which provider it lives on, and which policy produced it. Controller-created (not
// user-facing), one per placed Pod. The workload shape (image, resources, GPU
// type/count, spot) is NOT duplicated here — it lives on the Pod, which the provider
// controller reads directly. This is a ledger, not a spec: it exists to survive the
// Node so teardown can reclaim the instance and never leak a paid GPU.
type NodeClaimSpec struct {
	// PodRef links this claim to the Pod it serves. UID pins the exact Pod so a
	// recreated Pod of the same name gets a fresh claim rather than adopting the
	// old instance.
	PodRef PodReference `json:"podRef"`

	// Provider is the chosen NeoCloud. Immutable: a NodeClaim never migrates.
	// Recovery from preemption is delete-and-recreate. Held durably so teardown
	// knows which provider API to call even after status is lost.
	Provider string `json:"provider"`

	// CapacityType is the purchase tier placement selected (Spot/OnDemand). Stored
	// durably because it is a provisioning input that cannot be read off the Pod, and
	// Provision needs it to re-issue the request after a controller restart. Immutable,
	// like Provider. Empty means "use the provider's default" (Modal is OnDemand-only
	// and ignores it).
	// +optional
	CapacityType CapacityType `json:"capacityType,omitempty"`

	// Region is the region candidate placement selected, in the provider's own
	// vocabulary (e.g. AWS "us-east-1"). Durable and immutable for the same reason as
	// CapacityType: Provision must re-issue in the same region after a restart. Empty
	// means the provider's default — a pool that declared no region constraint.
	//
	// Not always a single region NAME: a provider whose create cannot fail over
	// collapses every declared region into ONE candidate, joined by a provider-private
	// separator (Modal uses "|", so us-east + us-west records "us-east|us-west"). Only
	// that provider can split it back. Treat the value as an opaque token.
	// +optional
	Region string `json:"region,omitempty"`

	// Accelerator is the accelerator pool this claim serves, as "type:count" (e.g.
	// "H100:8"), resolved at placement time from the Pod. It names the POOL, not the
	// SKU: a launch may span several interchangeable instance types (AWS's fleet tries
	// alternates), so this stays truthful regardless of which alternate lands. Unlike
	// Provider/CapacityType/Region it is NOT a provisioning input (the provider
	// re-derives it from the Pod) — it is recorded so `kubectl get nc` shows what each
	// instance serves. Empty for a CPU-only claim.
	// +optional
	Accelerator string `json:"accelerator,omitempty"`

	// PoolRef is the NodePool whose policy produced this claim, for reporting.
	// +optional
	PoolRef string `json:"poolRef,omitempty"`
}

// PodReference identifies the namespaced Pod a cluster-scoped NodeClaim serves.
type PodReference struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	// UID pins the exact Pod object; a recreated Pod of the same name gets a new
	// NodeClaim rather than silently adopting the old instance.
	UID string `json:"uid"`
}

// NodeClaimPhase is the coarse, user-facing lifecycle state: Provisioning (no instance yet),
// Allocated (an instance EXISTS and holds its GPU — the guard the teardown backstop trusts),
// Terminating, Terminated (ended). Finer states like Preempted are absent because nothing can
// detect them: an absent instance only says it is gone, not why.
//
// The phase's question is EXISTENCE, not readiness — a booting instance is just as billable as
// a serving one, so both are Allocated. Readiness is the Ready condition's.
type NodeClaimPhase string

const (
	// NodeClaimProvisioning: the served Pod has been observed but the external
	// instance does not yet exist — provisioning is still allocating it. The claim
	// does NOT earn the Allocated teardown guard here: a Pod that vanishes while still
	// provisioning is treated as possible cache lag (grace window), not a real
	// teardown, because we never confirmed an instance was actually created.
	NodeClaimProvisioning NodeClaimPhase = "Provisioning"
	// NOTE: there is deliberately no "Initializing" phase. It meant "exists but not
	// reachable yet" and did NOT earn the teardown guard, which stranded a real,
	// billable instance behind the grace window whenever its Pod vanished mid-boot.
	// That state is now Allocated; readiness lives on the Pod alone.
	//
	// NodeClaimAllocated: an external instance EXISTS at the provider. This is the durable
	// guard the backstop trusts — an Allocated claim whose Pod later disappears is a real
	// teardown, not cache lag, so it is reclaimed immediately instead of after the
	// grace window.
	//
	// Existence, NOT readiness: a booting instance (EC2 "pending", or running with its
	// 2/2 checks outstanding; a Modal sandbox whose probe has not passed) is Allocated,
	// because it bills the same as one that is serving. Usability is the Pod's Ready
	// condition.
	NodeClaimAllocated NodeClaimPhase = "Allocated"
	// NodeClaimBoundDeprecated is what Allocated was called before it was renamed. The
	// NodeClaim controller rewrites it on the next reconcile; nothing else may set it.
	// Remove it with Status.ProvisionedAt.
	NodeClaimBoundDeprecated NodeClaimPhase = "Bound"
	// NodeClaimTerminating: the served Pod is being deleted but the instance may not be
	// reclaimed yet — teardown is in flight. Distinct from Terminated (already GONE):
	// here the Pod object still exists (grace period draining, VK's DeletePod running,
	// a finalizer pending), so the claim reads "going away" rather than being stranded
	// on a stale Provisioning/Allocated. A forward transition from ANY prior phase, since a
	// deleting Pod is on its way out regardless of provisioning progress. The claim
	// self-deletes (firing the backstop) once the Pod object is fully gone.
	NodeClaimTerminating NodeClaimPhase = "Terminating"
	// NodeClaimTerminated: the instance ended. Set with Ready False, whose reason says how: by the
	// virtual node's poll loop, or by the NodeClaim controller from a finished Pod for the endings
	// no poll reports. The record is frozen after. The claim stays
	// as the ledger of the ended instance until its Pod is deleted, and does NOT self-delete here.
	NodeClaimTerminated NodeClaimPhase = "Terminated"
)

// NodeClaimConditionReady is the NodeClaim's one condition, set by the virtual node's poll loop
// from what the provider reports; the served Pod's status is derived from it. The one exception
// is an ending no poll reports (see NodeClaimTerminated). True once the instance is up and reachable. Its reason is otherwise the instance's state
// (Provisioning, Initializing, NotReady) or, once Phase is Terminated, how it ended: one of the
// PodReason values ProvisionFailed, Failed, Terminated or ReadinessTimeout.
const NodeClaimConditionReady = "Ready"

// NotReadyReason is the Ready reason of an instance that runs but is not ready.
const NotReadyReason = "NotReady"

// NodeClaimStatus is the durable record reconciled against the provider by the
// poll loop.
type NodeClaimStatus struct {
	// Phase is the coarse lifecycle state.
	// +optional
	Phase NodeClaimPhase `json:"phase,omitempty"`

	// InstanceID is the provider's identifier for the external instance (e.g. a
	// RunPod pod id). This is the field that must not be lost: the terminate
	// finalizer uses it to reclaim the instance.
	// +optional
	InstanceID string `json:"instanceID,omitempty"`

	// NodeName is the virtual Node created for this instance, once it exists.
	// +optional
	NodeName string `json:"nodeName,omitempty"`

	// Conditions are what the provider reports about the instance: Ready (see
	// NodeClaimConditionReady). None until the first poll after the bind.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Endpoint is the instance's reachable address: the one the provider returned at create
	// (Modal's connect URL, which no later call returns), or the one it reports once booted
	// (AWS's public DNS name). The source of the Pod's endpoint annotation, which only copies it.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// PriceUSDPerHour is what this instance costs per hour in USD, as a decimal string
	// ("7.9000"), resolved from the provider's catalog against the served Pod's shape.
	// Status, not spec: it is a derived result nobody can declare up front. A string
	// because it is written to be READ — a print column can only echo a field, never
	// scale a fixed-point integer back into currency.
	//
	// Empty means UNPRICED, not free: the provider implements no provider.Pricer, or its
	// catalog has no row for this candidate. Consumers must skip such a claim rather than
	// count it as $0.
	//
	// Written once and never refreshed, so a catalog edit cannot retroactively reprice a
	// running instance and rewrite the cost history it has already reported.
	// +optional
	PriceUSDPerHour string `json:"priceUSDPerHour,omitempty"`

	// EstimatedCostUSD is what this instance has cost SO FAR, as a decimal string ("412.94000000")
	// — PriceUSDPerHour integrated over the time it has held an instance. A string for the same
	// reason the rate is one: it exists to be read off a print column.
	//
	// More decimals than the rate, and they are not decoration: each checkpoint re-reads this field
	// to measure the next window, so digits dropped here are money dropped, and a cheap enough claim
	// would round back to where it started every minute and never accrue at all. Round it for
	// display; never round it back into this field.
	//
	// ESTIMATED, and the name says so on purpose: it is our own arithmetic over a list price
	// (see PriceUSDPerHour), not a figure any provider has confirmed. Nothing here has been
	// invoiced. Reconcile against the provider's billing export before anyone is charged.
	//
	// Within those limits it is the AUTHORITATIVE total, not the Prometheus counter: it is
	// written exactly once per window and survives a restart. It is also only LIVE cost — it
	// dies with the claim, so it is not a history. The metric is what outlives an instance.
	// +optional
	EstimatedCostUSD string `json:"estimatedCostUSD,omitempty"`

	// AllocatedAt is when this claim was first observed holding a chargeable instance — the
	// instant billing began. Written once, in the same patch that opens LastAccruedAt, and never
	// refreshed afterwards.
	// +optional
	AllocatedAt *metav1.Time `json:"allocatedAt,omitempty"`

	// ProvisionedAt is AllocatedAt's name before the rename. For one release it is written
	// alongside AllocatedAt and never cleared: a manager rolled back to before the rename bills a
	// Terminating claim only while this is set. Read AllocatedAt; remove this with
	// NodeClaimBoundDeprecated.
	// +optional
	ProvisionedAt *metav1.Time `json:"provisionedAt,omitempty"`

	// TerminatingAt is when teardown began: the served Pod's deletion request (its
	// deletionTimestamp, a deadline, minus the grace period), recorded as the claim first sees
	// the Pod deleting and never rewritten. It is the start of nebula_teardown_duration_seconds;
	// the Pod's own timestamp goes with the Pod, so the claim must hold it. Unset for an instance that ended on its own (Terminated without a
	// delete), and for a Pod gone before the claim saw it deleting: neither is timed.
	// +optional
	TerminatingAt *metav1.Time `json:"terminatingAt,omitempty"`

	// LastAccruedAt is how far cost accrual has counted: an ANCHOR for the next measurement,
	// not a note about the last one. "Accrued" in the accounting sense — cost incurred but not
	// yet invoiced, which is all EstimatedCostUSD ever holds.
	//
	// It is the reason a restart loses nothing: the next window is rate x (now - LastAccruedAt),
	// so time that passed while Nebula was down is still counted on recovery instead of vanishing
	// with the in-memory total.
	//
	// The invariant that makes it safe: this NEVER moves past cost that has been durably
	// recorded, because it advances only in the same patch that writes EstimatedCostUSD. A
	// failed write therefore loses nothing — the same window is counted next time.
	//
	// Unset means "not counting yet". Never treat it as the epoch, which would charge decades
	// on the first tick.
	// +optional
	LastAccruedAt *metav1.Time `json:"lastAccruedAt,omitempty"`

	// CostLabels attributes this claim's spend to whoever asked for it: the values the served
	// Pod carried for the label keys the operator configured (--cost-labels). Keyed by the POD
	// label key, verbatim — so this map reads like the Pod it came from. The metric emits under a
	// derived name Prometheus accepts ("example.com/org-id" here is example_com_org_id there), so
	// do not expect the two to match by string.
	//
	// Status rather than spec because it is observed from the Pod, and it sits with the rest of
	// the billing record for a reason: it is stamped in the SAME patch that opens the accrual
	// anchor, so no window can ever be charged before its attribution is known.
	//
	// Written once, on first observation, and never refreshed — relabeling a Pod must not
	// retroactively re-attribute spend already reported under the old values. A name the
	// current --cost-labels no longer lists is ignored rather than cleaned up; one it lists but
	// this map lacks reports as "none".
	//
	// Nil and EMPTY differ, which is why this field has no omitempty: nil means nothing has been
	// observed yet (or --cost-labels is unset), while an empty map is the settled fact that the
	// Pod carried none of the configured keys. With omitempty an empty map would not survive the
	// write, so every reconcile would re-read the Pod and a label added later could still move
	// the claim's attribution.
	// +optional
	// +kubebuilder:validation:Nullable
	CostLabels map[string]string `json:"costLabels"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=nc
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Provider",type=string,JSONPath=`.spec.provider`
// +kubebuilder:printcolumn:name="Region",type=string,JSONPath=`.spec.region`
// +kubebuilder:printcolumn:name="ACCELERATOR",type=string,JSONPath=`.spec.accelerator`
// +kubebuilder:printcolumn:name="CAPACITY_TYPE",type=string,JSONPath=`.spec.capacityType`
// +kubebuilder:printcolumn:name="PRICE/HR",type=string,JSONPath=`.status.priceUSDPerHour`
// +kubebuilder:printcolumn:name="EST_COST",type=string,JSONPath=`.status.estimatedCostUSD`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.status.instanceID`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// NodeClaim represents one external GPU instance and its lifecycle.
type NodeClaim struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   NodeClaimSpec   `json:"spec,omitempty"`
	Status NodeClaimStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// NodeClaimList contains a list of NodeClaim.
type NodeClaimList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []NodeClaim `json:"items"`
}

func init() {
	SchemeBuilder.Register(&NodeClaim{}, &NodeClaimList{})
}
