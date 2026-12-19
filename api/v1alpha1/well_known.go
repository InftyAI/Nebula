/*
Copyright 2026 The InftyAI Team.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import corev1 "k8s.io/api/core/v1"

// Well-known keys used across the project. Kept here so the webhook, the
// placement controller and the NodeClaim controller share one source of truth.
const (
	// EnabledLabel opts a Pod into Nebula. It doubles as the webhook's
	// objectSelector so only opted-in Pods ever hit the mutating webhook.
	EnabledLabel = "nebula.inftyai.com/enabled"

	// EnabledValue is the only value of EnabledLabel that opts a Pod in. The
	// comparison is exact, so a Pod labelled "True" or "1" is NOT opted in — the
	// label is the webhook's objectSelector, and the API server matches it
	// literally, so anything else would make the controllers and the selector
	// disagree about which Pods are Nebula's.
	EnabledValue = "true"

	// ProviderSelectionGate is the scheduling gate the webhook injects at Pod
	// CREATE. The placement controller removes it once it has chosen a
	// provider (by adding a provider nodeSelector), releasing the Pod to the
	// scheduler.
	ProviderSelectionGate = "nebula.inftyai.com/provider-selection"

	// ProviderLabel is set on each provider's virtual node and added to a Pod's
	// nodeSelector by the placement controller to route it to that provider.
	ProviderLabel = "nebula.inftyai.com/provider"

	// ManagedByLabel marks every object Nebula creates and owns (starting with
	// the virtual nodes). It uses the well-known app.kubernetes.io/managed-by key
	// so standard tooling recognizes it; its value is always ManagedByValue. This
	// is the stable, management-scoped selector for "everything Nebula manages",
	// independent of provider routing — for NetworkPolicies, monitoring scrape
	// configs, and operator queries.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	// ManagedByValue is the sole value of ManagedByLabel.
	ManagedByValue = "nebula"

	// PoolLabel records which NodePool a Pod (and its NodeClaim) belongs to. Its
	// value is the NodePool name, so the key mirrors the CRD kind.
	PoolLabel = "nebula.inftyai.com/nodepool"

	// AcceleratorTypeLabel carries the accelerator TYPE only (e.g. "a100-40gb",
	// "h100"). The COUNT is a standard container resource request/limit
	// (nvidia.com/gpu today), so scheduling fit and provisioning read the same number
	// and there is no bespoke count grammar. A label rather than an annotation so Pods
	// can be selected by accelerator type — and label values forbid ":", which is why
	// the count could never live here. The name says "accelerator", not GPU, so TPUs
	// and friends fit when such a provider lands. Matched case-insensitively against
	// the catalog ("a100" and "A100" both resolve); the provider's canonical casing is
	// what gets provisioned (see catalog.Base.MapAccelerator). Read type+count together
	// via util.AcceleratorRequest.
	AcceleratorTypeLabel = "nebula.inftyai.com/accelerator-type"

	// CapacityTypeLabel is the tier (Spot/OnDemand) placement chose, set by a provider on the
	// instance it creates when that instance is a Pod (kubernetes). Like AcceleratorTypeLabel there,
	// it is for cost tools that read Pod labels (OpenCost); Nebula itself reads the NodeClaim.
	CapacityTypeLabel = "nebula.inftyai.com/capacity-type"

	// RegionsAnnotation narrows ONE workload to a comma-separated list of broad
	// geographies ("eu", or "eu,uk"), which is how a Pod expresses data residency without
	// an operator carving out a NodePool per jurisdiction. Case and spacing are free.
	RegionsAnnotation = "nebula.inftyai.com/regions"

	// ProvidersAnnotation narrows ONE workload to a comma-separated list of its NodePool's
	// providers ("kubernetes", or "kubernetes,modal"), as RegionsAnnotation narrows its
	// geographies: the pool's order stands, and a provider the pool doesn't list is never
	// added. Case and spacing are free.
	ProvidersAnnotation = "nebula.inftyai.com/providers"

	// NodeSelectorAnnotation holds, as a JSON object, the Pod's spec.nodeSelector the webhook
	// moved aside at creation: the placeholder binds to a virtual node, which carries no real
	// node's labels, and the real pod is scheduled by them on a provider that runs one
	// (kubernetes); others ignore it. Written by Nebula only: a Pod that sets it is refused.
	NodeSelectorAnnotation = "nebula.inftyai.com/node-selector"

	// EndpointAnnotation carries the reachable address of the external instance (a DNS
	// name, an IP, or a URL, in the provider's own form). It is the only way to reach
	// the workload, and PodIP cannot hold it — the API server validates PodIP as a
	// literal IP and rejects a DNS name, the common AWS case — so it rides an
	// annotation. The virtual kubelet writes it as soon as it knows the address, which
	// is NOT tied to the phase: a provider that mints a connect URL at create time
	// (Modal) publishes from CreatePod, before Running; one whose address only exists
	// after boot (AWS) publishes from the poll loop. Absent until then, never cleared.
	// This one flows outward — VK writes, operators read.
	EndpointAnnotation = "nebula.inftyai.com/endpoint"

	// InstanceIDAnnotation carries the provider's id for the external instance backing
	// this Pod. Written by the virtual kubelet as soon as Provision returns an id — which
	// is the only place it is ever learned, since VK otherwise holds it in memory — and
	// never cleared.
	//
	// It exists so the NodeClaim controller can record status.InstanceID from the Pod it
	// has already fetched. Before this it asked the PROVIDER, listing every instance and
	// matching on claim name, on every reconcile until the id resolved: correct, but a
	// provider API call per reconcile per claim, which against a real backend means
	// hundreds of DescribeInstances/list calls for one large batch, into APIs that rate
	// limit. The id is a fact VK already knows, so it flows outward on the Pod like the
	// endpoint does rather than being searched for.
	//
	// The claim's own copy is still the durable one: teardown runs after the Pod is gone,
	// so it reads status.InstanceID, falling back to List-by-claim-name when the id never
	// made it across.
	InstanceIDAnnotation = "nebula.inftyai.com/instance-id"

	// TerminateInstanceFinalizer is held by every NodeClaim to guarantee teardown. VK
	// owns the happy path (DeletePod → provider.Terminate), but its teardown is
	// edge-triggered and its tracking in-memory, so a Pod force-deleted during a VK
	// outage would leak a paid instance. This finalizer makes teardown
	// level-triggered: the cluster-scoped claim outlives the namespaced Pod, so on
	// delete the NodeClaim controller resolves the provider, finds the instance by
	// claim name via List, and Terminates before releasing — independent of VK
	// liveness (see docs/architecture.md §3).
	TerminateInstanceFinalizer = "nebula.inftyai.com/terminate-instance"
)

// Pod status reasons the virtual kubelet stamps on the Pods it reports, projecting
// the external instance's lifecycle onto standard Pod status (pkg/vnode/status.go is
// the only writer).
//
// They are public rather than private to pkg/vnode because they are a CONTRACT
// between packages. The Pod phase is lossy — provisioning and booting both surface as
// PodPending — so the reason is the only thing separating "no instance yet" from "an
// instance exists and is coming up", and the NodeClaim controller keys its teardown
// guard off exactly that (see desiredPhase). A rename on the writing side that the
// reader missed would still compile, still pass tests, and silently leak paid
// instances. They are also user-facing (operators match status.reason in jsonpath and
// alerts), so the whole set lives here — not just the values with in-tree readers.
const (
	// PodReasonProvisioning: capacity has not been allocated yet. Stamped by CreatePod
	// before it calls Provision, and HELD if Provision returns an id without reserving
	// capacity — a Modal sandbox the control plane accepted but that is still queued
	// for a GPU. So the instance may exist (and then must be reclaimed) even under this
	// reason; what has not happened is the allocation. Replaced by Initializing as soon
	// as capacity is committed: at once for a provider that allocates synchronously
	// (AWS), otherwise when the first poll observes the instance.
	PodReasonProvisioning = "Provisioning"
	// PodReasonInitializing: the instance EXISTS but is not yet reachable — booting
	// (EC2 "pending"), running with reachability checks outstanding (<2/2, EC2's own
	// "Initializing" term, which this mirrors), or a Modal sandbox whose probe has not
	// passed. Distinct from Provisioning so a Pod stuck here points at a slow boot
	// rather than a stuck allocation, and so the NodeClaim controller can tell an
	// instance exists. VK stamps it only on EVIDENCE of existence: the provider
	// observed the instance in List, or Provision reported it reserved (capacity
	// committed, not merely requested). That is what makes it safe to key Allocated off.
	PodReasonInitializing = "Initializing"
	// PodReasonRunning: the provider reports the instance running.
	PodReasonRunning = "Running"
	// PodReasonProvisionFailed: the provider rejected or failed the Provision call.
	PodReasonProvisionFailed = "ProvisionFailed"
	// PodReasonConfigError: the Pod references something unreadable — a missing Secret or
	// ConfigMap behind an env var, or a downward-API field this node cannot answer — so
	// nothing was requested from the provider. The kubelet's CreateContainerConfigError,
	// and non-terminal for the same reason: the reference usually appears moments later, and
	// waiting is free while nothing exists to bill.
	PodReasonConfigError = "ConfigError"
	// PodReasonFailed: the provider reports the instance in a failed state.
	PodReasonFailed = "Failed"
	// PodReasonTerminated: the instance is gone from the provider (torn down,
	// reclaimed, or exited). Disappearance alone does not say WHY, so this is the
	// neutral term rather than "Preempted".
	PodReasonTerminated = "Terminated"
	// PodReasonReadinessTimeout: the instance never reported ready inside the virtual
	// node's deadline, so we gave up on it (see defaultReadyDeadline).
	PodReasonReadinessTimeout = "ReadinessTimeout"
)

// The component label on logship's relay Pod. Log consumers use it to recognize records
// that wrap another Pod's output.
const (
	LogshipComponentLabel = "app.kubernetes.io/component"
	LogshipComponentValue = "logship"
)

// SecretTypeAWSRole is the type of an imagePullSecret that names an AWS role to pull
// private ECR images with.
const SecretTypeAWSRole corev1.SecretType = "nebula.inftyai.com/aws-role"

// The keys of a SecretTypeAWSRole Secret, both required. The region is the ECR
// registry's, not the workload's.
const (
	AWSRoleARNKey    = "roleARN"
	AWSRoleRegionKey = "region"
)
