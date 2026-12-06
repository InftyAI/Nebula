/*
Copyright 2026.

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
	"errors"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

// placementGracePeriod is how long a claim whose served Pod has NEVER been
// observed waits before it is treated as genuinely orphaned and self-deletes.
// It guards against a cache-lag false-negative: the reconciler reads the Pod
// from the shared informer cache, which can briefly lag the API server right
// after the Pod is created, and a stale "absent" must not trigger teardown of a
// live instance.
//
// The window is small: a claim is always created AFTER its Pod, so the Pod already exists at
// the API server and only cache propagation is being waited on. A Pod watch re-enqueues the
// claim as soon as the cache catches up, so this is just the backstop for a missed event.
// Once an instance has been confirmed (Phase Allocated), a later disappearance is trusted
// immediately — we KNOW the Pod existed and is now gone.
const placementGracePeriod = 15 * time.Second

// podReasonInitializing is the Pod status.Reason the virtual node stamps while the
// external instance EXISTS but is not yet reachable. It is the claim's evidence of
// existence for a Pod that is still Pending: Provisioning and "booting" share the
// Pending phase, and only the reason separates them — so this must be the SAME
// string the virtual node writes, which is why it aliases the shared API constant
// rather than repeating the literal.
const podReasonInitializing = nebulav1alpha1.PodReasonInitializing

// NodeClaimReconciler reconciles a NodeClaim object.
//
// Ownership model: the virtual kubelet owns the instance lifecycle (provision on CreatePod,
// terminate on DeletePod), and workload status is the POD's job. The claim exists for one
// reason: to be a durable, cluster-scoped TEARDOWN BACKSTOP.
//
// Why a backstop is needed: VK's teardown is edge-triggered and its tracking in-memory, so a
// Pod force-deleted while that provider's VK is down leaks a paid instance — on restart VK
// sees no Pod and no delete event, so it never calls Terminate. The claim is cluster-scoped,
// so it outlives the namespaced Pod and is reconciled level-triggered on every restart. When
// the served Pod is gone it self-deletes, and its finalizer reclaims the instance (resolve
// provider → find by claim name → Terminate) independent of VK liveness.
//
// Self-delete is guarded by placementGracePeriod, but only for a claim that has never
// observed its Pod, so cache lag never tears down a live workload.
type NodeClaimReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Providers resolves a provider name (NodeClaim.spec.provider) to its backend, for
	// the teardown path (Terminate) and for pricing (the optional provider.Pricer).
	// Defaults to the process-wide registry; overridable in tests.
	Providers func(name string) (provider.Provider, bool)
}

// +kubebuilder:rbac:groups=nebula.inftyai.com,resources=nodeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=nebula.inftyai.com,resources=nodeclaims/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=nebula.inftyai.com,resources=nodeclaims/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch

// Reconcile drives the claim's own lifecycle: hold the terminate finalizer,
// track whether the served Pod exists, self-delete when it is gone (guarded
// against cache lag), and run the teardown backstop on the deletion path. It
// does NOT mirror the Pod's workload status — the Pod is the source of truth for
// that.
func (r *NodeClaimReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var nc nebulav1alpha1.NodeClaim
	if err := r.Get(ctx, req.NamespacedName, &nc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Deletion path: run the teardown backstop before the finalizer is released.
	if !nc.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, &nc)
	}

	// Ensure the terminate finalizer is present before the claim is treated as
	// placed, so a delete that races provisioning still triggers teardown.
	if !controllerutil.ContainsFinalizer(&nc, nebulav1alpha1.TerminateInstanceFinalizer) {
		controllerutil.AddFinalizer(&nc, nebulav1alpha1.TerminateInstanceFinalizer)
		if err := r.Update(ctx, &nc); err != nil {
			return ctrl.Result{}, err
		}
		// Requeue via the fresh watch event from our own update.
		return ctrl.Result{}, nil
	}

	pod, err := r.servedPod(ctx, &nc)
	if err != nil {
		return ctrl.Result{}, err
	}

	if pod != nil {
		// The workload is present. We do not mirror the Pod's fine-grained runtime
		// status, but we DO reflect the coarse phase that matters to the ledger.
		// markPhase maps the Pod onto that phase (Terminated / Terminating / Allocated /
		// Provisioning, see desiredPhase) and persists it, together with the instance id
		// the Pod carries, idempotently.
		return ctrl.Result{}, r.markPhase(ctx, &nc, pod)
	}

	// The served Pod is absent. Decide whether this is a real teardown or a
	// transient cache-lag false-negative.
	if nc.Status.Phase != "" {
		// Any phase proves this controller already saw the Pod alive: markPhase is the only
		// writer of status.phase and runs only from the pod != nil branch above, while
		// ensureClaim creates the claim with no status. So this is a real teardown — delete
		// the claim so its finalizer fires the backstop. Provisioning counts too: waiting
		// on it delayed every workload deleted while its instance was still booting.
		log.Info("served Pod is gone after being observed placed; deleting claim to trigger teardown",
			"pod", nc.Spec.PodRef.Name, "phase", nc.Status.Phase)
		return ctrl.Result{}, r.deleteSelf(ctx, &nc)
	}

	// No phase yet, so the claim has no evidence of its own and the cached read is all
	// there is. Since the claim is always created after its Pod, the Pod exists at the API
	// server; an "absent" this early is almost certainly the informer cache lagging, not a
	// real teardown. Wait out the short grace window (a Pod watch re-enqueues us as soon
	// as the cache catches up) rather than tearing down a live instance.
	if age := time.Since(nc.CreationTimestamp.Time); age < placementGracePeriod {
		return ctrl.Result{RequeueAfter: placementGracePeriod - age}, nil
	}

	// Grace elapsed and the Pod never appeared: nothing was ever provisioned for
	// this claim. Delete it; the backstop finds no instance and the finalizer
	// releases cleanly.
	log.Info("served Pod never appeared within grace period; deleting orphaned claim",
		"pod", nc.Spec.PodRef.Name)
	return ctrl.Result{}, r.deleteSelf(ctx, &nc)
}

// reconcileDelete is the teardown backstop. It guarantees the external instance
// is reclaimed before the finalizer is released, independent of whether VK ever
// processed the Pod deletion.
//
// In the HAPPY PATH this is redundant work: VK's DeletePod already called
// provider.Terminate on the instance (see pkg/vnode Handler.DeletePod), so by
// the time we get here the instance is usually already gone and the Terminate
// below is a no-op — which is exactly why the provider contract requires
// Terminate to be idempotent. The finalizer earns its keep only when DeletePod
// never ran: the Pod was force-deleted while this provider's VK was down (VK
// misses the delete event), or VK crashed mid-DeletePod. In those cases nothing
// else will ever terminate the instance, and this backstop is the only path that
// reclaims it — which is why teardown lives here and not solely in VK.
func (r *NodeClaimReconciler) reconcileDelete(ctx context.Context, nc *nebulav1alpha1.NodeClaim) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	if !controllerutil.ContainsFinalizer(nc, nebulav1alpha1.TerminateInstanceFinalizer) {
		return ctrl.Result{}, nil // already cleaned up
	}

	prov, ok := r.provider(nc.Spec.Provider)
	if !ok {
		// No adapter registered: we cannot call Terminate. Do NOT wedge deletion
		// forever on a provider we can't reach — drop the finalizer. A manager
		// restart with the adapter registered is the operator's recovery path if
		// an instance is later found orphaned.
		log.Info("provider not registered while deleting; releasing finalizer to avoid a stuck claim",
			"provider", nc.Spec.Provider)
		return r.releaseFinalizer(ctx, nc)
	}

	// status.InstanceID can be empty: VK died before the id reached the Pod (the very
	// case this backstop exists for), or a failed Provision created an instance without
	// ever returning its id. The Pod-derived claim name is then the only way to reclaim
	// it. If DeletePod already ran, nothing matches and id stays "" (a no-op Terminate).
	//
	// A recorded id is only trusted once the provider says it is this claim's instance: it
	// is copied from a Pod annotation the workload's owner can write (see recordInstanceID),
	// so taken as-is it would let anyone have Nebula terminate an instance of their choosing.
	claim := util.ClaimName(nc.Spec.PodRef.Namespace, nc.Spec.PodRef.Name)
	id := nc.Status.InstanceID
	if id != "" && !r.instanceOfClaim(ctx, prov, id, claim, nc.Spec.Region) {
		id = ""
	}
	if id == "" {
		var err error
		if id, err = r.findInstanceID(ctx, prov, claim, nc.Spec.Region); err != nil {
			log.Error(err, "looking up the claim's instance for teardown; will retry")
			return ctrl.Result{}, err
		}
	}

	// Terminate is idempotent (terminating an already-gone or empty instance
	// returns nil per the provider contract). In the happy path VK's DeletePod
	// already terminated this instance, so this is a redundant no-op; the call is
	// only load-bearing when DeletePod never ran. Idempotency also makes retries
	// after a transient error safe.
	// spec.Region is written before provisioning and never rewritten, so unlike the region
	// VK holds in memory it is still readable in the case this backstop exists for.
	if err := prov.Terminate(ctx, id, nc.Spec.Region); err != nil {
		log.Error(err, "terminate failed; will retry", "instanceID", id)
		return ctrl.Result{}, err
	}
	if id != "" {
		log.Info("instance terminated by backstop", "instanceID", id, "provider", prov.Name())
	}

	return r.releaseFinalizer(ctx, nc)
}

// findInstanceID returns the id of claim's live instance, or "" when none exists
// (already gone or never provisioned), which Terminate treats as a no-op.
// instanceOfClaim reports whether the provider knows id as claim's instance. Anything short of
// that, gone, unreadable or another claim's, is false, and teardown falls back to the lookup
// by claim rather than retrying on an id that may be forged.
func (r *NodeClaimReconciler) instanceOfClaim(
	ctx context.Context, prov provider.Provider, id, claim, region string,
) bool {
	inst, err := prov.Get(ctx, id, region)
	if err == nil && inst != nil && inst.ClaimName == claim {
		return true
	}
	logf.FromContext(ctx).Info("recorded instance id is not this claim's; looking the instance up by claim",
		"instanceID", id, "claim", claim, "error", err)
	return false
}

func (r *NodeClaimReconciler) findInstanceID(ctx context.Context, prov provider.Provider, claim, region string) (string, error) {
	inst, err := prov.FindByClaim(ctx, claim, region)
	if err != nil || inst == nil {
		return "", err
	}
	return inst.ID, nil
}

// releaseFinalizer removes the terminate finalizer, allowing the API server to
// delete the NodeClaim — and settles what the instance cost over its whole life on the
// way out, since status.estimatedCostUSD goes with the object.
func (r *NodeClaimReconciler) releaseFinalizer(ctx context.Context, nc *nebulav1alpha1.NodeClaim) (ctrl.Result, error) {
	if controllerutil.RemoveFinalizer(nc, nebulav1alpha1.TerminateInstanceFinalizer) {
		if err := r.Update(ctx, nc); err != nil {
			return ctrl.Result{}, err
		}
		// Strictly after the update, which is what makes the cost booking inside exactly-once:
		// this branch is unreachable on a retry, since the finalizer is already gone. The
		// teardown observation rides on the same guarantee.
		settleFinalCost(ctx, nc)
		if nc.Status.TerminatingAt != nil {
			metrics.ObserveTeardown(claimLabels(nc), time.Since(nc.Status.TerminatingAt.Time))
		}
	}
	return ctrl.Result{}, nil
}

// provider resolves the backend for name via the injected resolver, defaulting
// to the process-wide registry.
func (r *NodeClaimReconciler) provider(name string) (provider.Provider, bool) {
	if r.Providers != nil {
		return r.Providers(name)
	}
	return provider.Get(name)
}

// deletionRequestedAt is when the Pod's deletion was asked for. Its deletionTimestamp is the
// graceful deadline, the request plus the grace period, and a shortened grace period moves both
// by the same amount, so subtracting one from the other gives back the request.
func deletionRequestedAt(pod *corev1.Pod) *metav1.Time {
	t := pod.DeletionTimestamp.Time
	if g := pod.DeletionGracePeriodSeconds; g != nil {
		t = t.Add(-time.Duration(*g) * time.Second)
	}
	return &metav1.Time{Time: t}
}

// desiredPhase maps a present served Pod onto the claim phase to record. The
// claim does NOT mirror the Pod's fine-grained runtime status — it tracks only
// the coarse lifecycle its teardown job needs:
//
//   - Terminal Pod (Failed/Succeeded) => Terminated. A restartPolicy:Never Pod lingers
//     terminal rather than being deleted, so keying off existence alone would wedge the
//     claim at Allocated.
//   - Pod being deleted => Terminating. A forward transition from ANY phase, checked before
//     the Allocated-hold so a deleting Pod is not stranded on its prior phase. Terminal wins:
//     an already-gone instance is Terminated, not merely terminating.
//   - Allocated already => "" (hold). Allocated is the durable teardown guard and must never be
//     stripped, or a later disappearance would read as cache lag and skip teardown of a
//     live instance. "" holds the phase while markPhase still refreshes the id.
//   - An instance EXISTS => Allocated. Both Running and Pending/Initializing prove existence,
//     and the claim's question is existence, not readiness: a booting GPU box is just as
//     billable as a serving one, so if its Pod vanishes it is reclaimed with no grace.
//   - Otherwise => Provisioning. No capacity allocated yet (the call may be in flight, or
//     returned an unreserved id), so a vanished Pod may be cache lag and grace applies. An
//     unreserved instance does exist, so this understates it for one tick; the grace path
//     still reclaims by asking the provider what exists.
func (r *NodeClaimReconciler) desiredPhase(nc *nebulav1alpha1.NodeClaim, pod *corev1.Pod) nebulav1alpha1.NodeClaimPhase {
	switch {
	case util.Finished(pod.Status.Phase):
		return nebulav1alpha1.NodeClaimTerminated
	case !pod.DeletionTimestamp.IsZero():
		return nebulav1alpha1.NodeClaimTerminating
	case r.wasAllocated(nc):
		return "" // hold Allocated (or Terminated); never downgrade
	case pod.Status.Phase == corev1.PodRunning,
		pod.Status.Reason == podReasonInitializing:
		return nebulav1alpha1.NodeClaimAllocated
	default:
		return nebulav1alpha1.NodeClaimProvisioning
	}
}

// markPhase reflects the served Pod into the claim's status: the coarse phase
// desiredPhase maps it to, plus best-effort status.InstanceID and status.PriceUSDPerHour,
// in one idempotent write. An empty desiredPhase means "leave the phase as-is" (the
// Allocated-flap hold); the id is still refreshed. The provider id is the one datum that must
// not be lost — the teardown backstop reclaims the instance by it even if VK (which
// otherwise holds it only in memory) has died — so it is captured as soon as the Pod
// carries it, regardless of phase. A no-op (nothing to change) writes nothing.
func (r *NodeClaimReconciler) markPhase(ctx context.Context, nc *nebulav1alpha1.NodeClaim, pod *corev1.Pod) error {
	// First, so wasAllocated sees the new name of a claim written before the rename.
	changed := migrateDeprecatedStatus(nc)
	if phase := r.desiredPhase(nc, pod); phase != "" && nc.Status.Phase != phase {
		nc.Status.Phase = phase
		changed = true
	}
	if recordInstanceID(nc, pod) {
		changed = true
	}
	if nc.Status.TerminatingAt == nil && !pod.DeletionTimestamp.IsZero() {
		nc.Status.TerminatingAt = deletionRequestedAt(pod)
		changed = true
	}
	if r.recordPrice(ctx, nc, pod) {
		changed = true
	}
	if stampCostLabels(nc, pod) {
		changed = true
	}
	// Last, so it sees the phase and price the two calls above just set: the window opens the
	// moment those make the claim chargeable — and in the same patch as the attribution above,
	// so no window is ever charged before we know who to charge it to.
	if stampAccrualStart(nc) {
		changed = true
	}
	if changed {
		if err := r.patchStatus(ctx, nc); err != nil {
			return err
		}
	}
	// After the patch, and on every pass rather than only the one that stamps: the anchor has to be
	// durable before a baseline claims a window exists, and re-publishing is what makes this cover a
	// restart too (see seedClaimBaseline). Idempotent — a series that exists is left where it is.
	seedClaimBaseline(nc)
	return nil
}

// recordInstanceID copies the instance id off the served Pod into status.InstanceID when it
// is not already set, returning whether it mutated the claim.
//
// The id comes from the Pod the caller already holds, not from the provider: VK stamps it
// the moment Provision returns (see InstanceIDAnnotation). Asking the provider instead
// meant listing every instance and matching on claim name on EVERY reconcile until the id
// resolved — a remote API call per claim per reconcile, into APIs that rate limit.
//
// Best-effort: an absent annotation means the Pod has not been provisioned yet, or the
// endpoint patch has not landed, so this is a no-op and the Pod watch brings us back when
// it does. Even if the id never arrives, the teardown backstop re-derives it by claim name.
func recordInstanceID(nc *nebulav1alpha1.NodeClaim, pod *corev1.Pod) bool {
	if nc.Status.InstanceID != "" || pod == nil {
		return false
	}
	id := pod.Annotations[nebulav1alpha1.InstanceIDAnnotation]
	if id == "" {
		return false
	}
	nc.Status.InstanceID = id
	return true
}

// priceDecimals is how many fractional digits status.PriceUSDPerHour keeps. Four, not two:
// the cheapest catalog rows are sub-cent per hour (a T4 fraction, Modal's memory
// component), and rounding those to cents would price them at 0.00 — indistinguishable
// from the UNPRICED empty string.
const priceDecimals = 4

// recordPrice resolves the hourly cost of what this claim runs and records it, returning
// whether it mutated the claim. Set ONCE: a claim already carrying a price keeps it, which
// is what pins the rate against a later catalog edit (see Status.PriceUSDPerHour).
//
// Here rather than at claim creation because the status subresource strips status on Create,
// and here rather than in the optimizer because the price must describe what was actually
// launched — the Pod's own CPU/memory reservation included, which only a provider metering
// them apart from the accelerator charges for.
//
// Unpriceable is not a failure: a provider with no Pricer, or a candidate with no catalog
// row, leaves the field empty and every consumer skips the claim. Pricing NEVER fails a
// reconcile — a wrong-looking cost column must not stop a teardown ledger from doing its
// actual job.
func (r *NodeClaimReconciler) recordPrice(ctx context.Context, nc *nebulav1alpha1.NodeClaim, pod *corev1.Pod) bool {
	if nc.Status.PriceUSDPerHour != "" || pod == nil {
		return false
	}
	prov, ok := r.provider(nc.Spec.Provider)
	if !ok {
		return false
	}
	pricer, ok := prov.(provider.Pricer)
	if !ok {
		return false // this provider cannot price its instances
	}

	log := logf.FromContext(ctx)
	accelerator, count, err := util.AcceleratorRequest(pod)
	if err != nil {
		// A contradictory request (a GPU count with no type). Provision rejects it too, so
		// there is nothing here worth more than a trace.
		log.V(1).Info("skipping price: unreadable accelerator request", "error", err)
		return false
	}
	cpuCores, memoryMiB := util.PodReservation(pod)
	rate, err := pricer.PricePerHour(provider.PriceRequest{
		AcceleratorType: accelerator,
		Count:           count,
		CapacityType:    nc.Spec.CapacityType,
		CPUCores:        cpuCores,
		MemoryMiB:       memoryMiB,
		DiskGiB:         util.PodEphemeralStorageGiB(pod),
	})
	if err != nil {
		if errors.Is(err, provider.ErrNoPrice) {
			log.V(1).Info("no price for claim", "provider", nc.Spec.Provider, "accelerator", nc.Spec.Accelerator)
		} else {
			// A malformed request, i.e. our bug: loud, but still not fatal to the reconcile.
			log.Error(err, "pricing claim", "provider", nc.Spec.Provider)
		}
		return false
	}
	nc.Status.PriceUSDPerHour = strconv.FormatFloat(rate, 'f', priceDecimals, 64)
	return true
}

// migrateDeprecatedStatus rewrites what a claim written before the Bound → Allocated rename
// still carries: the phase, and ProvisionedAt copied into AllocatedAt. ProvisionedAt is kept (see
// its doc), so a migrated claim matches on the next pass and is written once. Returns whether it
// mutated the claim. Remove it with NodeClaimBoundDeprecated.
func migrateDeprecatedStatus(nc *nebulav1alpha1.NodeClaim) bool {
	changed := false
	if nc.Status.Phase == nebulav1alpha1.NodeClaimBoundDeprecated {
		nc.Status.Phase = nebulav1alpha1.NodeClaimAllocated
		changed = true
	}
	if nc.Status.ProvisionedAt != nil && nc.Status.AllocatedAt == nil {
		nc.Status.AllocatedAt = nc.Status.ProvisionedAt.DeepCopy()
		changed = true
	}
	return changed
}

// wasAllocated reports whether an external instance has ever been confirmed to exist
// for this claim — the fact the teardown backstop keys off. A Terminated claim was
// necessarily Allocated first, so it also counts.
func (r *NodeClaimReconciler) wasAllocated(nc *nebulav1alpha1.NodeClaim) bool {
	return nc.Status.Phase == nebulav1alpha1.NodeClaimAllocated ||
		nc.Status.Phase == nebulav1alpha1.NodeClaimTerminated
}

// deleteSelf deletes the claim, which triggers reconcileDelete (the backstop)
// via the deletion timestamp + finalizer. Idempotent: a NotFound is treated as
// success.
func (r *NodeClaimReconciler) deleteSelf(ctx context.Context, nc *nebulav1alpha1.NodeClaim) error {
	if err := r.Delete(ctx, nc); err != nil {
		return client.IgnoreNotFound(err)
	}
	return nil
}

// servedPod fetches the Pod named by spec.PodRef, enforcing the UID pin: a
// recreated Pod of the same name (different UID) is treated as gone, so this
// claim is not silently re-attached to a different workload. Returns (nil, nil)
// when the Pod is absent or the UID no longer matches.
func (r *NodeClaimReconciler) servedPod(ctx context.Context, nc *nebulav1alpha1.NodeClaim) (*corev1.Pod, error) {
	var pod corev1.Pod
	key := types.NamespacedName{Namespace: nc.Spec.PodRef.Namespace, Name: nc.Spec.PodRef.Name}
	if err := r.Get(ctx, key, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if nc.Spec.PodRef.UID != "" && string(pod.UID) != nc.Spec.PodRef.UID {
		return nil, nil // same name, different object => the pinned Pod is gone
	}
	return &pod, nil
}

// patchStatus writes the status subresource.
func (r *NodeClaimReconciler) patchStatus(ctx context.Context, nc *nebulav1alpha1.NodeClaim) error {
	return r.Status().Update(ctx, nc)
}

// SetupWithManager wires the controller. It watches NodeClaims and also watches
// Pods (mapping a Pod back to the claim that references it) so that a Pod's
// appearance promptly marks the claim Allocated and its deletion promptly triggers
// the self-delete/teardown path — rather than waiting for the grace-period
// requeue.
func (r *NodeClaimReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&nebulav1alpha1.NodeClaim{}, builder.WithPredicates(ignoreCostAccrual())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.claimsForPod)).
		Named("nodeclaim").
		// One claim per Pod, and the teardown path is the expensive one: per claim a
		// self-delete, a provider call to reclaim the instance, and a finalizer update,
		// each a round trip. Serialized, that made drain the slowest stage of the
		// benchmark by a wide margin (see concurrentReconciles).
		WithOptions(controller.Options{MaxConcurrentReconciles: concurrentReconciles}).
		Complete(r)
}

// ignoreCostAccrual drops the update events whose ONLY change is a cost checkpoint (see
// CostAccrual). Without it every claim in the fleet is re-enqueued on the accrual cadence for a
// reconcile that has nothing to do — at 500 claims, a few hundred wasted reconciles every
// interval into the workqueue that is already this controller's bottleneck at scale.
//
// Deliberately narrow: it compares the whole object with the cost fields neutralized, rather
// than filtering on generation, so the finalizer update this reconciler relies on for its own
// requeue still comes through. Anything else that changed alongside the cost is not dropped.
func ignoreCostAccrual() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			before, okOld := e.ObjectOld.(*nebulav1alpha1.NodeClaim)
			after, okNew := e.ObjectNew.(*nebulav1alpha1.NodeClaim)
			if !okOld || !okNew {
				return true
			}
			rest := after.DeepCopy()
			rest.Status.EstimatedCostUSD = before.Status.EstimatedCostUSD
			rest.Status.LastAccruedAt = before.Status.LastAccruedAt
			rest.ResourceVersion = before.ResourceVersion
			rest.ManagedFields = before.ManagedFields
			return !equality.Semantic.DeepEqual(before, rest)
		},
	}
}

// claimsForPod maps a Pod event to the claim that serves it. The name is DERIVED rather
// than searched for: util.ClaimName is what ensureClaim named the claim, so the same
// namespace/name yields the same token, truncate-and-hash case included.
//
// This used to List every NodeClaim and filter on PodRef, which cost a full cluster-wide
// list plus a deep copy per claim on EVERY Pod event — and the poll loop re-emits every
// tracked pod each tick, so at 500 replicas that was 500 events × 500 copies per tick,
// all of it in this event-handler goroutine, ahead of the workqueue where extra workers
// cannot help. Deriving the name is O(1).
//
// Reconcile still verifies PodRef and the UID pin, so enqueueing a claim that turns out
// to name a different Pod incarnation is harmless.
func (r *NodeClaimReconciler) claimsForPod(_ context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Name: util.ClaimName(pod.Namespace, pod.Name)},
	}}
}
