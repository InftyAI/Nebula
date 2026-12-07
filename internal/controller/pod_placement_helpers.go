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

package controller

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/failover"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

// poolFor resolves the NodePool a Pod is placed against. The Pod names its pool
// via PoolLabel. Returns (nil, nil) when the label is absent or the named pool
// does not exist, so the caller leaves the Pod gated rather than guessing.
func (r *PodPlacementReconciler) poolFor(ctx context.Context, pod *corev1.Pod) (*nebulav1alpha1.NodePool, error) {
	name := pod.Labels[nebulav1alpha1.PoolLabel]
	if name == "" {
		return nil, nil
	}
	var pool nebulav1alpha1.NodePool
	if err := r.Get(ctx, client.ObjectKey{Name: name}, &pool); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &pool, nil
}

// selectPlacement resolves the pool's policy along the two orthogonal axes, in the
// fixed order the NodePoolSpec doc mandates: capacity tier is the OUTER axis and
// region (nested per provider) is the INNER one. It walks
//
//	FOR each capacityType in CapacityTypes (listed order):   // outer: hard tier
//	    FOR each provider (listed order = Ordered strategy):
//	        FOR each of that provider's regions:              // inner
//	            skip if the candidate is blocklisted; else place here
//
// so every provider's Spot is tried, in every region, before ANY provider's OnDemand.
// Skipping blocklisted candidates is what turns one provision failure into failover: a
// region-scoped block advances to the next region, then the next tier, without hot-looping
// against the placement that just failed. The adapter already swept the region's AZs before
// the failure got here, so this loop walks regions, not zones.
//
// ok=false means every candidate is either unservable (provider unregistered, no such
// accelerator, or cannot serve the tier) or blocked; the caller leaves the Pod gated for a
// pool edit, a provider registering, or a block expiring.
//
// On ok=false, the deferral says why, for the Pod's Event, and when to retry (see deferral).
//
// It owns the placement metrics for what it decides — a skip counter per candidate, and the
// deferral reason on ok=false — because only this scope can tell an invalid request from an
// all-blocked pool from one that cannot serve the request. The caller files its own two
// deferrals (no resolvable pool, stale NodeClaim).
//
// TODO: Strategy (LowestPrice/Weighted) will replace the inner listed order; nothing in the
// caller depends on the ordering, only on a (provider, capacityType, region) coming back.
func (r *PodPlacementReconciler) selectPlacement(ctx context.Context, pod *corev1.Pod, pool *nebulav1alpha1.NodePool) (placement, bool, deferral) {
	log := logf.FromContext(ctx).WithName("placement-select").WithValues(
		"pod", pod.Namespace+"/"+pod.Name, "pool", pool.Name)

	// The (type, count) together select the concrete offering: a provider resolves
	// them through MapAccelerator to its own id (an EC2 instance type on AWS), which
	// is what the blocklist keys on so L4x1 and L4x8 (distinct instance types) block
	// independently. A malformed request is left gated rather than silently routed as
	// CPU-only; the user must fix the Pod spec (or a controller-generated Pod's
	// source object) before placement can proceed.
	accel, count, err := util.AcceleratorRequest(pod)
	if err != nil {
		metrics.RecordDeferral(pool.Name, metrics.DeferInvalidRequest)
		log.Info("invalid accelerator request; leaving Pod gated", "error", err.Error())
		return placement{}, false, deferral{message: "invalid accelerator request: " + err.Error()}
	}

	// The Pod's region ask, read ONCE: region expansion runs per provider ref, so parsing
	// there would repeat this deferral log for every provider in the pool.
	narrowTo, ok := requestedGeographies(pod)
	if !ok {
		metrics.RecordDeferral(pool.Name, metrics.DeferInvalidRequest)
		raw := pod.Annotations[nebulav1alpha1.RegionsAnnotation]
		log.Info("no requested region is a known geography; leaving Pod gated", "regions", raw)
		return placement{}, false, deferral{message: fmt.Sprintf(
			"no region in %s %q is a known geography (want one of %v)",
			nebulav1alpha1.RegionsAnnotation, raw, provider.Geographies)}
	}

	refs, ok := requestedProviders(pod, pool)
	if !ok {
		metrics.RecordDeferral(pool.Name, metrics.DeferInvalidRequest)
		raw := pod.Annotations[nebulav1alpha1.ProvidersAnnotation]
		log.Info("no requested provider is in the pool; leaving Pod gated", "providers", raw)
		return placement{}, false, deferral{message: fmt.Sprintf(
			"no provider in %s %q is in NodePool %s (it lists %s)",
			nebulav1alpha1.ProvidersAnnotation, raw, pool.Name, providerNames(pool.Spec.Providers))}
	}

	diskGiB := util.PodEphemeralStorageGiB(pod)

	var soonest time.Duration                  // 0 = no blocked-but-servable candidate seen
	skipped := map[string]string{}             // provider -> why, for the exhausted walk's message
	for _, tier := range capacityTiers(pool) { // outer: capacity
		for _, ref := range refs { // provider (Ordered = listed order)
			prov, ok := r.provider(ref.Name)
			if !ok {
				// No region on this skip and the three below: they are decided before the
				// walk reaches the region axis, so they rule out every region at once.
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipProviderUnregistered)
				skipped[ref.Name] = "not registered"
				log.V(1).Info("skipping candidate: provider not registered",
					"provider", ref.Name, "capacityType", tier)
				continue // unregistered; NodePool status surfaces this separately
			}
			if !prov.Capabilities().ServesCapacityTier(tier) {
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipCapacityUnsupported)
				// The least specific reason: another tier may have found the real blocker.
				if _, seen := skipped[ref.Name]; !seen {
					skipped[ref.Name] = fmt.Sprintf("doesn't offer capacity type %s", tier)
				}
				log.V(1).Info("skipping candidate: provider does not offer the capacity tier",
					"provider", ref.Name, "capacityType", tier)
				continue
			}
			if !prov.Capabilities().ServesEgress(pool.Spec.Egress) {
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipEgressUnsupported)
				skipped[ref.Name] = fmt.Sprintf("can't enforce egress mode %s", pool.Spec.Egress.ModeOrOpen())
				log.V(1).Info("skipping candidate: provider cannot enforce the pool's egress policy",
					"provider", ref.Name, "egressMode", pool.Spec.Egress.ModeOrOpen())
				continue
			}
			if !prov.Capabilities().ServesDisk(diskGiB) {
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipDiskUnsupported)
				skipped[ref.Name] = fmt.Sprintf("can't give one Pod %d GiB of disk (max %d)",
					diskGiB, prov.Capabilities().MaxDiskGiBPerPod)
				log.V(1).Info("skipping candidate: provider cannot give one Pod that much disk",
					"provider", ref.Name, "diskGiB", diskGiB, "maxDiskGiBPerPod", prov.Capabilities().MaxDiskGiBPerPod)
				continue
			}
			// A CPU-only Pod (no accelerator) matches a provider that SupportsCPUOnly; an
			// accelerator Pod only matches a provider whose catalog serves that (type, count).
			// MapAccelerator is consulted only for that servability check — the block
			// key and the reported identity are the POOL (type:count), not the
			// provider's SKU, so a launch spanning alternates and a post-launch SKU
			// swap never desync the key. Empty for a CPU-only Pod.
			accelerator := util.AcceleratorPool(accel, count)
			if accel != "" {
				if _, offered := prov.MapAccelerator(accel, count); !offered {
					metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipAcceleratorUnsupported)
					skipped[ref.Name] = "doesn't offer " + accelerator
					log.V(1).Info("skipping candidate: provider does not offer the accelerator",
						"provider", ref.Name, "accelerator", accel, "count", count)
					continue
				}
			} else if !prov.Capabilities().SupportsCPUOnly {
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipAcceleratorUnsupported)
				skipped[ref.Name] = "doesn't run CPU-only Pods"
				log.V(1).Info("skipping candidate: provider does not run CPU-only Pods", "provider", ref.Name)
				continue
			}
			// Empty means the pool's declaration, or the Pod's narrowing of it, reaches
			// no region this provider can place in.
			regions := prov.ResolveRegions(ref.Regions, narrowTo)
			if len(regions) == 0 {
				metrics.RecordCandidateSkip(ref.Name, tier, "", metrics.SkipNoAvailableRegions)
				skipped[ref.Name] = noRegionReason(ref.Regions, narrowTo)
				log.V(1).Info("skipping candidate: no available region serves the requested geographies",
					"provider", ref.Name, "capacityType", tier, "regions", narrowTo)
				continue
			}
			// served: some region offers the accelerator, whether or not it is blocked.
			served := false
			for _, region := range regions { // inner: region
				if accel != "" && !servesAcceleratorIn(prov, accel, region) {
					metrics.RecordCandidateSkip(ref.Name, tier, region, metrics.SkipAcceleratorUnsupported)
					log.V(1).Info("skipping candidate: region does not offer the accelerator",
						"provider", ref.Name, "accelerator", accelerator, "region", region)
					continue
				}
				served = true
				if until, blocked := r.blockedUntil(pod, ref.Name, accelerator, tier, region); blocked {
					// Servable but failed recently; try the next region, then the next
					// tier, and remember when this one frees so we can requeue for it.
					metrics.RecordCandidateSkip(ref.Name, tier, region, metrics.SkipBlocked)
					log.Info("skipping candidate: blocked by failover blocklist",
						"provider", ref.Name, "accelerator", accelerator,
						"capacityType", tier, "region", region, "freesIn", until.String())
					if until > 0 && (soonest == 0 || until < soonest) {
						soonest = until
					}
					continue
				}
				log.Info("selected placement candidate",
					"provider", ref.Name, "capacityType", tier, "region", region)
				return placement{
					provider:     ref.Name,
					capacityType: tier,
					region:       region,
					accelerator:  accelerator,
				}, true, deferral{}
			}
			if !served {
				skipped[ref.Name] = fmt.Sprintf("none of regions %v offers %s", regions, accelerator)
			}
		}
	}
	// The walk is exhausted. Which deferral this is turns on whether anything was
	// merely blocked: a positive soonest means a servable candidate exists and failover
	// is holding it off (self-clearing, and the caller requeues for it), while zero
	// means nothing in the pool can serve this request at all.
	request := util.AcceleratorPool(accel, count)
	if request == "" {
		request = "a CPU-only Pod"
	}
	if soonest > 0 {
		metrics.RecordDeferral(pool.Name, metrics.DeferAllBlocked)
		return placement{}, false, deferral{retryAfter: soonest, message: fmt.Sprintf(
			"every candidate in NodePool %s that can serve %s failed recently and is held off by failover",
			pool.Name, request)}
	}
	metrics.RecordDeferral(pool.Name, metrics.DeferNoCandidate)
	log.Info("no provider in pool can serve the Pod; leaving it gated", "accelerator", request, "skipped", skipped)
	return placement{}, false, deferral{message: fmt.Sprintf(
		"no provider in NodePool %s can serve %s: %s", pool.Name, request, skipReasons(refs, skipped))}
}

// deferral is why selectPlacement left a Pod gated. retryAfter is the time until the soonest
// servable-but-blocked candidate frees, or 0 when no TTL can unblock anything; a positive one
// requeues the Pod, since a block expiring emits no event of its own.
type deferral struct {
	retryAfter time.Duration
	message    string
}

// skipReasons renders skipped in the pool's provider order, so the message is stable.
func skipReasons(refs []nebulav1alpha1.ProviderSpec, skipped map[string]string) string {
	parts := make([]string, 0, len(refs))
	for _, ref := range refs {
		if why, ok := skipped[ref.Name]; ok {
			parts = append(parts, ref.Name+" "+why)
		}
	}
	if len(parts) == 0 {
		return "every candidate is held off by failover with no expiry"
	}
	return strings.Join(parts, "; ")
}

// noRegionReason is why a provider resolved no region, naming the side that narrowed it away.
func noRegionReason(declared, narrowTo []string) string {
	if len(narrowTo) > 0 {
		return fmt.Sprintf("has no available region in %v", narrowTo)
	}
	if len(declared) > 0 {
		return fmt.Sprintf("has no available region among %v", declared)
	}
	return "has no available region"
}

func providerNames(refs []nebulav1alpha1.ProviderSpec) string {
	names := make([]string, 0, len(refs))
	for _, ref := range refs {
		names = append(names, ref.Name)
	}
	return strings.Join(names, ", ")
}

// servesAcceleratorIn reports whether prov offers the accelerator in region, which only a
// provider.RegionAccelerators narrows below what MapAccelerator already said.
func servesAcceleratorIn(prov provider.Provider, accel, region string) bool {
	ra, ok := prov.(provider.RegionAccelerators)
	return !ok || ra.ServesAcceleratorIn(accel, region)
}

// placementLabels renders the metric label set for a completed placement. It mirrors
// the virtual kubelet's Handler.metricLabels field for field — that symmetry is the
// point, not a coincidence: the handler reads region and capacity type back off the
// annotations that place() stamps from this very decision, so both halves of a Pod's
// journey report identical label values and their series join cleanly.
//
// The accelerator type and count are passed apart, not as the joined pool identity
// placement.accelerator carries, because a metric label must be aggregatable (see
// metrics.candidateLabels). The parse cannot fail here: selectPlacement already
// rejected a malformed request before any placement was returned.
func placementLabels(pod *corev1.Pod, p placement) metrics.Labels {
	accel, count, _ := util.AcceleratorRequest(pod)
	return metrics.Labels{
		Provider:         p.provider,
		Region:           p.region,
		CapacityType:     string(p.capacityType),
		Accelerator:      accel,
		AcceleratorCount: count,
	}
}

// capacityTiers is the outer axis to walk: the pool's CapacityTypes in fallback
// order. An empty list means "the provider default tier" — a single unnamed
// candidate ("") so the walk still runs once. (Admission defaults the field, so
// this only guards a hand-built pool.)
func capacityTiers(pool *nebulav1alpha1.NodePool) []nebulav1alpha1.CapacityType {
	if len(pool.Spec.CapacityTypes) == 0 {
		return []nebulav1alpha1.CapacityType{""}
	}
	return pool.Spec.CapacityTypes
}

// requestedProviders narrows pool's providers to the Pod's ProvidersAnnotation, keeping the
// pool's order. Absent means the whole pool. ok=false when the annotation names none of the
// pool's providers: an empty result would otherwise read as no narrowing, and a typo would
// place the Pod on a provider it ruled out.
func requestedProviders(pod *corev1.Pod, pool *nebulav1alpha1.NodePool) (refs []nebulav1alpha1.ProviderSpec, ok bool) {
	raw := strings.TrimSpace(pod.Annotations[nebulav1alpha1.ProvidersAnnotation])
	if raw == "" {
		return pool.Spec.Providers, true
	}
	want := map[string]bool{}
	for _, t := range strings.Split(raw, ",") {
		want[strings.ToLower(strings.TrimSpace(t))] = true
	}
	for _, ref := range pool.Spec.Providers {
		if want[strings.ToLower(ref.Name)] {
			refs = append(refs, ref)
		}
	}
	return refs, len(refs) > 0
}

// requestedGeographies reads the Pod's RegionsAnnotation into the narrowing ResolveRegions
// takes. Absent means no narrowing, the common case.
func requestedGeographies(pod *corev1.Pod) (narrowTo []string, ok bool) {
	raw := strings.TrimSpace(pod.Annotations[nebulav1alpha1.RegionsAnnotation])
	if raw == "" {
		return nil, true
	}
	tokens := strings.Split(raw, ",")
	out := make([]string, 0, len(tokens))
	for _, t := range tokens {
		t = strings.ToLower(strings.TrimSpace(t))
		if provider.IsGeography(t) && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out, len(out) > 0
}

// blockedUntil reports whether the failover blocklist holds the (provider, accelerator,
// tier, region) candidate back and, if so, how long until it frees (for the requeue hint).
// A false result admits the candidate, as a lapsed block's probe if it is one, so call it
// only for the candidate about to be selected. accelerator is the request's pool identity
// (type:count; see selectPlacement), so a capacity block matches only candidates on the
// same pool. It is nil-safe: with no blocklist wired (tests, or a blocklist-less build)
// nothing is ever blocked.
func (r *PodPlacementReconciler) blockedUntil(
	pod *corev1.Pod, provName, accelerator string, tier nebulav1alpha1.CapacityType, region string,
) (time.Duration, bool) {
	if r.Blocklist == nil {
		return 0, false
	}
	until, admitted := r.Blocklist.Admit(failover.Candidate{
		Provider:     provName,
		Accelerator:  accelerator,
		CapacityType: tier,
		Region:       region,
		Workload:     util.WorkloadKey(pod),
	})
	return until, !admitted
}

// requeueJitter maps a Pod UID to a stable offset in [0, blockRequeueJitter) to
// desynchronize the requeues of Pods that share a scope-keyed failover block.
// It is deterministic (a hash of the UID, not a random draw) so a given Pod's
// successive retries land at the same offset — the goal is to spread DISTINCT
// Pods apart, not to move one Pod around between attempts. A missing UID hashes
// to a fixed value, which is harmless: real Pods always carry a UID.
func requeueJitter(uid types.UID) time.Duration {
	h := fnv.New64a()
	_, _ = h.Write([]byte(uid))
	return time.Duration(h.Sum64() % uint64(blockRequeueJitter))
}

// ensureClaim creates the NodeClaim for this placement if it does not already
// exist. The claim is the durable teardown ledger (see NodeClaimReconciler): it
// pins the Pod by UID, records the chosen provider and capacity tier, and labels
// itself with the pool for status roll-up. It is created with
// TerminateInstanceFinalizer already set, so no window exists in which a deleted
// claim could drop the instance it was about to own.
//
// It returns ready=true only when a claim pinned to THIS Pod's UID exists, so the
// caller may ungate. Two cases return ready=false with no error, telling the
// caller to requeue rather than ungate:
//   - A pre-existing claim of the same name still pins a PRIOR Pod incarnation
//     (same namespace/name, different UID). This happens when a Pod is recreated
//     faster than the backstop reaps the old Pod's claim. Ungating now would bind
//     the new Pod against a ledger that names the wrong instance, so we wait: the
//     NodeClaim controller sees the old Pod is gone (UID mismatch), self-deletes
//     the stale claim and terminates its instance, after which our Create succeeds
//     with the correct UID.
func (r *PodPlacementReconciler) ensureClaim(ctx context.Context, pod *corev1.Pod, pool *nebulav1alpha1.NodePool, p placement) (ready bool, err error) {
	claim := &nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:       util.ClaimName(pod.Namespace, pod.Name),
			Finalizers: []string{nebulav1alpha1.TerminateInstanceFinalizer},
			Labels: map[string]string{
				nebulav1alpha1.ManagedByLabel: nebulav1alpha1.ManagedByValue,
				nebulav1alpha1.PoolLabel:      pool.Name,
				nebulav1alpha1.ProviderLabel:  p.provider,
			},
		},
		Spec: nebulav1alpha1.NodeClaimSpec{
			PodRef: nebulav1alpha1.PodReference{
				Namespace: pod.Namespace,
				Name:      pod.Name,
				UID:       string(pod.UID),
			},
			Provider:     p.provider,
			CapacityType: p.capacityType,
			Region:       p.region,
			Accelerator:  p.accelerator,
			PoolRef:      pool.Name,
		},
	}
	err = r.Create(ctx, claim)
	if err == nil {
		return true, nil // freshly created for this Pod
	}
	if !apierrors.IsAlreadyExists(err) {
		return false, err
	}

	// A claim of this name already exists. Confirm it belongs to THIS Pod before
	// treating the create as a successful no-op; otherwise it is a stale claim for
	// a prior same-named Pod and we must wait for the backstop to reap it.
	var existing nebulav1alpha1.NodeClaim
	if err := r.Get(ctx, client.ObjectKeyFromObject(claim), &existing); err != nil {
		// A NotFound here means the stale claim was reaped between our Create and
		// Get; let the caller requeue so the next pass re-creates it cleanly.
		return false, client.IgnoreNotFound(err)
	}
	if existing.Spec.PodRef.UID == string(pod.UID) {
		return true, nil // our own claim (a retry after a crash before ungate)
	}
	return false, nil // stale claim for a prior Pod; wait for the backstop
}

// place writes the one thing the Pod itself needs — the nodeSelector that routes it to the
// chosen provider's virtual node — and removes the gate, atomically from the Pod's
// perspective (one Update). After this, the scheduler is free to bind it.
//
// Nothing else about the decision goes on the Pod. The provisioning inputs (capacity tier,
// region) are already on the NodeClaim ensureClaim wrote a moment ago, and the pool's policy
// (egress, failover TTL) stays on the NodePool. All of it used to be stamped here for the VK
// handler to read back, which made every one of them patchable between ungate and CreatePod
// by whoever the policy constrains; the handler reads cluster state instead.
func (r *PodPlacementReconciler) place(ctx context.Context, pod *corev1.Pod, p placement) error {
	// Route to the provider's virtual node.
	if pod.Spec.NodeSelector == nil {
		pod.Spec.NodeSelector = map[string]string{}
	}
	pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] = p.provider

	// Remove our gate, releasing the Pod to the scheduler. Preserve any other
	// gates a different controller may hold.
	pod.Spec.SchedulingGates = removeGate(pod.Spec.SchedulingGates, nebulav1alpha1.ProviderSelectionGate)

	return r.Update(ctx, pod)
}

// removeGate returns gates with the named gate removed, preserving order.
func removeGate(gates []corev1.PodSchedulingGate, name string) []corev1.PodSchedulingGate {
	out := gates[:0]
	for _, g := range gates {
		if g.Name != name {
			out = append(out, g)
		}
	}
	return out
}

// reapTerminalPod deletes a terminated, Nebula-owned, controller-managed Pod so
// its owner recreates it cleanly instead of leaving a Failed tombstone. It
// returns reaped=true when it issued (or already sees) a delete for this Pod, so
// the caller stops processing it as a placement candidate.
//
// The delete is what actually stamps the Pod's deletionTimestamp — that field is
// server-managed and cannot be written directly, so a real Delete call is the
// only way to remove the object. It is scoped narrowly to avoid touching Pods
// that are not ours to reap:
//   - EnabledLabel: only Pods that opted into Nebula (never a plain workload).
//   - terminal phase: only Failed/Succeeded (a live Pod is never touched).
//   - controller-owned: only Pods a ReplicaSet/Job will recreate; a bare Pod is
//     left as an inspectable record.
//   - not a succeeded Job Pod: the Job counts it as a completion.
//
// Delete is UID-pinned so a Pod already replaced by a same-name recreate is not
// clobbered, and a NotFound (already gone) is treated as success.
func (r *PodPlacementReconciler) reapTerminalPod(ctx context.Context, pod *corev1.Pod) (bool, error) {
	if pod.Labels[nebulav1alpha1.EnabledLabel] != nebulav1alpha1.EnabledValue {
		return false, nil
	}
	if !pod.DeletionTimestamp.IsZero() {
		return true, nil // already being deleted; nothing more to place
	}
	if !util.Finished(pod.Status.Phase) {
		return false, nil
	}
	if !isControllerOwned(pod) {
		return false, nil // bare Pod: leave it as a record
	}
	if isSucceededPodOwnedByJob(pod) {
		return false, nil // the Job counts it as a completion; deleting it loses that
	}

	preconditions := metav1.Preconditions{UID: &pod.UID}
	if err := r.Delete(ctx, pod, &client.DeleteOptions{Preconditions: &preconditions}); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	return true, nil
}

// isControllerOwned reports whether the Pod has a controlling owner (e.g. a
// ReplicaSet or Job) that will recreate it after deletion.
func isControllerOwned(pod *corev1.Pod) bool {
	return metav1.GetControllerOf(pod) != nil
}

// isSucceededPodOwnedByJob reports whether the Pod has succeeded and is
// controlled by a batch Job.
func isSucceededPodOwnedByJob(pod *corev1.Pod) bool {
	if pod.Status.Phase != corev1.PodSucceeded {
		return false
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil || owner.Kind != "Job" {
		return false
	}
	gv, err := schema.ParseGroupVersion(owner.APIVersion)
	return err == nil && gv.Group == batchv1.GroupName
}

// SetupWithManager wires the controller. It watches Pods; NodePool edits are not
// watched because a Pod already gated will re-reconcile on the periodic resync,
// and a newly-created Pod always triggers its own event.
func (r *PodPlacementReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&corev1.Pod{}).
		Watches(&nebulav1alpha1.NodePool{}, handler.EnqueueRequestsFromMapFunc(r.podsForPool)).
		Named("pod-placement").
		// Every opted-in Pod passes through here before the scheduler may touch it, so this
		// controller's throughput is the fleet's admission rate (see concurrentReconciles).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrentReconciles}).
		Complete(r)
}

// podsForPool re-enqueues gated Pods that name a pool when that pool changes, so
// a pool edit (e.g. adding a provider that can now serve a stuck Pod) promptly
// retries placement instead of waiting for the resync.
func (r *PodPlacementReconciler) podsForPool(ctx context.Context, obj client.Object) []reconcile.Request {
	pool, ok := obj.(*nebulav1alpha1.NodePool)
	if !ok {
		return nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingLabels{nebulav1alpha1.PoolLabel: pool.Name}); err != nil {
		return nil
	}
	var reqs []reconcile.Request
	for i := range pods.Items {
		if needsPlacement(&pods.Items[i]) {
			reqs = append(reqs, reconcile.Request{
				NamespacedName: client.ObjectKeyFromObject(&pods.Items[i]),
			})
		}
	}
	return reqs
}
