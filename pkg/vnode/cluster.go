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

package vnode

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
)

// Cluster is the handler's view of the two cluster-scoped objects every provision is derived
// from, and the one thing it writes back:
//
//	NodePool  - the pool's POLICY (the egress policy, the failover TTL). Admin-owned.
//	NodeClaim - the placement DECISION for this Pod (capacity tier, region), recorded by
//	            the placement controller before provisioning. Controller-owned, except for the
//	            facts about its instance, which only the provider can supply (see recordInstance).
//
// Cluster-scoped is the point, not an incidental: it puts both objects out of reach of the
// namespaced RBAC a workload's owner holds. The Pod says what to run; these say under what
// policy and where. Anything the handler took off the Pod instead would be patchable by
// whoever the policy is meant to constrain — the Pod webhook runs on CREATE only, and
// placement stops watching a Pod once its gate is gone.
//
// Narrower than client.Client, and no test needs a scheme for it.
type Cluster interface {
	Pool(ctx context.Context, name string) (*nebulav1alpha1.NodePool, error)
	Claim(ctx context.Context, name string) (*nebulav1alpha1.NodeClaim, error)
	// PatchClaimStatus writes nc's status as a patch against base, failing with a conflict if
	// the claim changed since base was read: several writers move a claim's phase, and a patch
	// built on a stale cache read must not move it back.
	PatchClaimStatus(ctx context.Context, nc, base *nebulav1alpha1.NodeClaim) error
	// UnallocatedClaims lists the provider's claims that record an instance not yet Allocated
	// and are not being deleted: the ones the poll loop settles (see observeUnallocated).
	UnallocatedClaims(ctx context.Context, prov string) ([]nebulav1alpha1.NodeClaim, error)
	// Pod reads a Pod, for the block a refused unallocated claim records.
	Pod(ctx context.Context, namespace, name string) (*corev1.Pod, error)
}

// cachedCluster adapts the manager's client.
type cachedCluster struct{ client client.Client }

// NewCachedCluster wraps a controller-runtime client as a Cluster. Pass the manager's client:
// its cache is already synced before runnables start, and both informers are shared with the
// controllers that watch NodePools and NodeClaims, so the reads cost no API call.
func NewCachedCluster(c client.Client) Cluster {
	return &cachedCluster{client: c}
}

func (c *cachedCluster) Pool(ctx context.Context, name string) (*nebulav1alpha1.NodePool, error) {
	var pool nebulav1alpha1.NodePool
	if err := c.client.Get(ctx, client.ObjectKey{Name: name}, &pool); err != nil {
		return nil, err
	}
	return &pool, nil
}

func (c *cachedCluster) Claim(ctx context.Context, name string) (*nebulav1alpha1.NodeClaim, error) {
	var claim nebulav1alpha1.NodeClaim
	if err := c.client.Get(ctx, client.ObjectKey{Name: name}, &claim); err != nil {
		return nil, err
	}
	return &claim, nil
}

func (c *cachedCluster) UnallocatedClaims(ctx context.Context, prov string) ([]nebulav1alpha1.NodeClaim, error) {
	var list nebulav1alpha1.NodeClaimList
	if err := c.client.List(ctx, &list, client.MatchingLabels{nebulav1alpha1.ProviderLabel: prov}); err != nil {
		return nil, err
	}
	out := list.Items[:0]
	for _, nc := range list.Items {
		if nc.Status.InstanceID != "" && nc.DeletionTimestamp.IsZero() &&
			(nc.Status.Phase == "" || nc.Status.Phase == nebulav1alpha1.NodeClaimProvisioning) {
			out = append(out, nc)
		}
	}
	return out, nil
}

func (c *cachedCluster) Pod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	var pod corev1.Pod
	if err := c.client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &pod); err != nil {
		return nil, err
	}
	return &pod, nil
}

func (c *cachedCluster) PatchClaimStatus(ctx context.Context, nc, base *nebulav1alpha1.NodeClaim) error {
	return c.client.Status().Patch(ctx, nc, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
}

// awaitCapacity marks an instance that holds no capacity yet as Provisioning on the claim. The
// condition's lastTransitionTime then says when the instance was recorded, which is how
// observeUnallocated tells a List that has not caught up from an instance that is gone.
func awaitCapacity(nc *nebulav1alpha1.NodeClaim) bool {
	reason, msg := readyReason(provider.InstanceProvisioning)
	return meta.SetStatusCondition(&nc.Status.Conditions, metav1.Condition{
		Type: nebulav1alpha1.NodeClaimConditionReady, Status: metav1.ConditionFalse,
		Reason: reason, Message: msg,
	})
}

// recordInstance applies what the provider says about a claim's instance — its id, and
// Allocated once it holds capacity — returning whether it mutated the claim. The claim's
// facts come from the provider alone; nothing here is read off the Pod, whose annotations
// the workload's owner can write.
//
// Forward only: Allocated is set over no phase or Provisioning, never over a later one. An id
// already recorded is never replaced, because a different id under the same claim name is a
// stray from a prior incarnation, not this claim's instance.
func recordInstance(nc *nebulav1alpha1.NodeClaim, id string, allocated bool) bool {
	if id == "" || (nc.Status.InstanceID != "" && nc.Status.InstanceID != id) {
		return false
	}
	changed := false
	if nc.Status.InstanceID == "" {
		nc.Status.InstanceID = id
		changed = true
	}
	if allocated && (nc.Status.Phase == "" || nc.Status.Phase == nebulav1alpha1.NodeClaimProvisioning) {
		nc.Status.Phase = nebulav1alpha1.NodeClaimAllocated
		changed = true
	}
	return changed
}

// applyObservation records what the poll loop saw of the claim's instance, returning whether it
// changed the claim: its Ready condition, its address (see recordEndpoint) and how it ended.
// Only for the instance the claim records. An ending is written once, as Phase Terminated with
// Ready's reason, and freezes the record, so a later report cannot revive an ended instance.
func applyObservation(nc *nebulav1alpha1.NodeClaim, o observation) bool {
	if nc.Status.InstanceID != o.instance || nc.Status.Phase == nebulav1alpha1.NodeClaimTerminated {
		return false
	}
	changed := recordEndpoint(nc, o.instance, o.endpoint)
	ready := metav1.Condition{Type: nebulav1alpha1.NodeClaimConditionReady, Status: metav1.ConditionFalse}
	switch {
	case o.reason != "":
		ready.Reason, ready.Message = o.reason, o.message
		nc.Status.Phase = nebulav1alpha1.NodeClaimTerminated
		changed = true
	case o.state != "":
		ready.Reason, ready.Message = readyReason(o.state)
		if o.state == provider.InstanceRunning {
			ready.Status = metav1.ConditionTrue
		}
	default:
		return changed
	}
	if meta.SetStatusCondition(&nc.Status.Conditions, ready) {
		changed = true
	}
	return changed
}

// recordEndpoint records the instance's address on the claim, returning whether it changed:
// the create-time one from Provision, or one the poll loop observed. Only for the instance the
// claim records, and an empty url never clears it: a re-ask and Modal's List return none.
func recordEndpoint(nc *nebulav1alpha1.NodeClaim, id, url string) bool {
	if url == "" || nc.Status.InstanceID != id || nc.Status.Endpoint == url {
		return false
	}
	nc.Status.Endpoint = url
	return true
}

// poolFor resolves the NodePool a Pod is placed against — the trusted source for the pool's
// own policy: the egress policy applied to the instance, and the TTL of any block a failed
// provision records.
//
// FAIL-CLOSED: no pool means no policy, and provisioning under an unknown policy is the
// failure this path exists to prevent. Callers treat the error as non-terminal, so a pool
// not yet in cache costs a retry rather than an unrestricted instance.
//
// Read ONCE per provision and passed down, so the egress policy applied and the TTL of any
// resulting block come from the same observation. The returned pool is shared informer
// state — read it, never mutate it.
func (h *Handler) poolFor(ctx context.Context, pod *corev1.Pod) (*nebulav1alpha1.NodePool, error) {
	name := pod.Labels[nebulav1alpha1.PoolLabel]
	if name == "" {
		return nil, fmt.Errorf("no %s label on the Pod, so its pool policy cannot be established",
			nebulav1alpha1.PoolLabel)
	}
	if h.cluster == nil {
		// Wiring bug, not a user error: every production handler gets a reader (see
		// NewRunner). Refusing keeps it a loud, immediate failure instead of a fleet that
		// silently provisions unrestricted.
		return nil, fmt.Errorf("no cluster reader configured, cannot establish the policy for pool %q", name)
	}
	pool, err := h.cluster.Pool(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("read NodePool %q for its policy: %w", name, err)
	}
	return pool, nil
}

// claimFor resolves the NodeClaim placement recorded for this Pod — the trusted source for
// the DECISION: which capacity tier and which region to provision in.
func (h *Handler) claimFor(ctx context.Context, pod *corev1.Pod, name string) (*nebulav1alpha1.NodeClaim, error) {
	if h.cluster == nil {
		return nil, fmt.Errorf("no cluster reader configured, cannot establish the placement for claim %q", name)
	}
	claim, err := h.cluster.Claim(ctx, name)
	if err != nil {
		return nil, fmt.Errorf("read NodeClaim %q for its placement decision: %w", name, err)
	}
	// The claim name is derived from namespace/name, which a recreated Pod reuses, so the
	// UID is what proves this ledger is OURS. Placement already refuses to ungate against a
	// stale claim, so this should never fire — and if it does, the alternative is
	// provisioning in a region chosen for a different Pod.
	if claim.Spec.PodRef.UID != string(pod.UID) {
		return nil, fmt.Errorf("NodeClaim %q records Pod UID %q, not %q; refusing to provision against a stale ledger",
			name, claim.Spec.PodRef.UID, pod.UID)
	}
	return claim, nil
}

// blocklistTTLOf is the base exclusion a failed placement gets, from the pool's own
// FailoverPolicy. A non-positive TTL reads as unset, because zero would install a permanent
// block. Pure, and driven by the pool poolFor already returned, so the failure path never
// re-reads (and never has to decide what an unreadable pool means for a block).
func blocklistTTLOf(pool *nebulav1alpha1.NodePool) time.Duration {
	if pool == nil || pool.Spec.Failover == nil || pool.Spec.Failover.BlocklistTTL.Duration <= 0 {
		return defaultBlocklistTTL
	}
	return pool.Spec.Failover.BlocklistTTL.Duration
}
