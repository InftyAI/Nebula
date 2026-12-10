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
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/source"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/util"
	"github.com/InftyAI/Nebula/pkg/vnode"
)

// provisionWorkers is how many claims one provider provisions at once. Each worker blocks on a
// provider call for up to its ProvisionTimeout (Modal: a minute), so width is what lets a burst
// through; it is the width virtual-kubelet's pod workers had when CreatePod provisioned (see
// vnode.podSyncWorkers), per provider as before, so a slow provider cannot starve another.
const provisionWorkers = 64

// provisionFailedRequeue paces a failure that blocked nothing, which the next call may well
// repeat (a bad credential): fixed, where error backoff would start at milliseconds.
const provisionFailedRequeue = 30 * time.Second

// ClaimProvisioner is one provider's provisioning, implemented by its virtual node's handler.
type ClaimProvisioner interface {
	// Provision creates the claim's instance and records it on the claim; see
	// vnode.Handler.Provision for what each error means.
	Provision(ctx context.Context, pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error
}

// ProvisionerReconciler provisions one provider's NodeClaims while their Pods are still gated,
// and removes the gate once the claim is Allocated. A refusal deletes the claim, whose
// finalizer tears down anything the create made, and placement then tries the next candidate:
// the Pod was never bound, so nothing about it has to be undone.
type ProvisionerReconciler struct {
	client.Client
	Provider    string
	Provisioner ClaimProvisioner
	// EnvCaches holds the workers until the caches the Provisioner resolves env from have
	// synced (see vnode.Runner.EnvCaches). Nil only in tests.
	EnvCaches source.SyncingSource
	// InFlight is shared with the NodeClaim controller, whose finalizer waits for it.
	InFlight *InFlight
}

// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;update
// +kubebuilder:rbac:groups="",resources=pods/status,verbs=update;patch
// +kubebuilder:rbac:groups=nebula.inftyai.com,resources=nodeclaims,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=nebula.inftyai.com,resources=nodeclaims/status,verbs=get;patch

func (r *ProvisionerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var nc nebulav1alpha1.NodeClaim
	if err := r.Get(ctx, req.NamespacedName, &nc); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !nc.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}
	pod, err := r.gatedPod(ctx, &nc)
	if err != nil || pod == nil {
		return ctrl.Result{}, err
	}

	switch nc.Status.Phase {
	case nebulav1alpha1.NodeClaimAllocated:
		return ctrl.Result{}, r.ungate(ctx, pod, &nc)
	case nebulav1alpha1.NodeClaimTerminated:
		// The poll loop ended it before capacity came: refused, or gone.
		return ctrl.Result{}, r.retryElsewhere(ctx, pod, &nc)
	case "", nebulav1alpha1.NodeClaimProvisioning:
	default:
		return ctrl.Result{}, nil
	}
	if nc.Status.InstanceID != "" {
		// Created without capacity: the poll loop settles it (see vnode.Handler.observeUnallocated).
		return ctrl.Result{}, r.awaitAllocation(ctx, pod, &nc)
	}

	admitted, err := r.InFlight.admit(nc.Name, func() (bool, error) { return r.released(ctx, &nc) })
	if err != nil || !admitted {
		return ctrl.Result{}, err
	}
	err = r.Provisioner.Provision(ctx, pod, &nc)
	r.InFlight.done(nc.Name)

	log := logf.FromContext(ctx).WithValues("pod", client.ObjectKeyFromObject(pod), "provider", r.Provider)
	switch {
	case err == nil:
		log.Info("instance allocated; releasing the Pod to bind", "instanceID", nc.Status.InstanceID,
			"capacityType", nc.Spec.CapacityType, "region", nc.Spec.Region)
		return ctrl.Result{}, r.ungate(ctx, pod, &nc)
	case errors.Is(err, vnode.ErrNotAllocated):
		return ctrl.Result{}, r.awaitAllocation(ctx, pod, &nc)
	case errors.Is(err, vnode.ErrRefused):
		metrics.RecordAttempt(landingLabels(pod, &nc), metrics.AttemptRefused)
		msg := fmt.Sprintf("%s refused: %v; trying the next candidate", r.Provider, err)
		if err := setGatedReason(ctx, r.Client, pod, msg); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.deleteClaim(ctx, &nc)
	case errors.Is(err, vnode.ErrInstanceLost):
		metrics.RecordAttempt(landingLabels(pod, &nc), metrics.AttemptLost)
		msg := fmt.Sprintf("%s lost instance %s before allocating it; trying again: %v", r.Provider, nc.Status.InstanceID, err)
		if err := setGatedReason(ctx, r.Client, pod, msg); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, r.deleteClaim(ctx, &nc)
	case errors.Is(err, vnode.ErrProvisionFailed):
		metrics.RecordAttempt(landingLabels(pod, &nc), metrics.AttemptFailed)
		// Not failed: a Pod's owner recreates a failed one onto the same candidate anyway.
		msg := fmt.Sprintf("%s failed: %v; retrying", r.Provider, err)
		return ctrl.Result{RequeueAfter: provisionFailedRequeue}, setGatedReason(ctx, r.Client, pod, msg)
	default:
		msg := fmt.Sprintf("cannot provision at %s yet: %v", r.Provider, err)
		if err := setGatedReason(ctx, r.Client, pod, msg); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, err
	}
}

// gatedPod returns the claim's Pod while it is still waiting on this claim: the same
// incarnation, gated, and neither deleting nor finished. Anything else is the NodeClaim
// controller's to clean up.
func (r *ProvisionerReconciler) gatedPod(ctx context.Context, nc *nebulav1alpha1.NodeClaim) (*corev1.Pod, error) {
	var pod corev1.Pod
	key := types.NamespacedName{Namespace: nc.Spec.PodRef.Namespace, Name: nc.Spec.PodRef.Name}
	if err := r.Get(ctx, key, &pod); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if string(pod.UID) != nc.Spec.PodRef.UID || !pod.DeletionTimestamp.IsZero() ||
		util.Finished(pod.Status.Phase) || !hasGateNamed(&pod) {
		return nil, nil
	}
	return &pod, nil
}

// ungate routes the Pod to this provider's virtual node and removes the gate, in one Update.
// The point of no return: a gate can never be added back.
//
// It is also where the placement decision and the allocated attempt are counted: after the
// Update, so a retried ungate counts once, on the claim the Pod landed on.
func (r *ProvisionerReconciler) ungate(ctx context.Context, pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error {
	if pod.Spec.NodeSelector == nil {
		pod.Spec.NodeSelector = map[string]string{}
	}
	pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] = r.Provider
	pod.Spec.SchedulingGates = removeGate(pod.Spec.SchedulingGates, nebulav1alpha1.ProviderSelectionGate)
	if err := r.Update(ctx, pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	l := landingLabels(pod, nc)
	metrics.ObservePlacement(l, time.Since(pod.CreationTimestamp.Time))
	metrics.RecordAttempt(l, metrics.AttemptAllocated)
	return nil
}

// landingLabels is the candidate nc placed pod on, as the provisioning metrics label it.
func landingLabels(pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) metrics.Labels {
	accel, count, _ := util.AcceleratorRequest(pod)
	return metrics.Labels{
		Provider:         nc.Spec.Provider,
		Region:           nc.Spec.Region,
		CapacityType:     string(nc.Spec.CapacityType),
		Accelerator:      accel,
		AcceleratorCount: count,
	}
}

// released reports whether nc is gone, deleting, or replaced by a new incarnation, as the
// shared cache has it now. Run under InFlight's lock (see InFlight.admit).
func (r *ProvisionerReconciler) released(ctx context.Context, nc *nebulav1alpha1.NodeClaim) (bool, error) {
	var now nebulav1alpha1.NodeClaim
	if err := r.Get(ctx, client.ObjectKeyFromObject(nc), &now); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}
	return now.UID != nc.UID || !now.DeletionTimestamp.IsZero(), nil
}

// awaitAllocation says on the gated Pod what it is waiting for.
func (r *ProvisionerReconciler) awaitAllocation(ctx context.Context, pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error {
	msg := fmt.Sprintf("waiting for %s to allocate capacity to instance %s", r.Provider, nc.Status.InstanceID)
	return setGatedReason(ctx, r.Client, pod, msg)
}

// retryElsewhere deletes a claim whose instance ended before it was allocated, so placement
// makes the next attempt. A refusal (ProvisionFailed) already recorded its block.
func (r *ProvisionerReconciler) retryElsewhere(ctx context.Context, pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error {
	outcome, why := metrics.AttemptLost, "lost"
	ready := meta.FindStatusCondition(nc.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady)
	if ready != nil && ready.Reason == nebulav1alpha1.PodReasonProvisionFailed {
		outcome, why = metrics.AttemptRefused, "refused"
	}
	metrics.RecordAttempt(landingLabels(pod, nc), outcome)
	msg := fmt.Sprintf("%s %s instance %s before allocating it; trying again", r.Provider, why, nc.Status.InstanceID)
	if ready != nil && ready.Message != "" {
		msg += ": " + ready.Message
	}
	if err := setGatedReason(ctx, r.Client, pod, msg); err != nil {
		return err
	}
	return r.deleteClaim(ctx, nc)
}

// deleteClaim deletes this incarnation of the claim, so placement can make the next attempt.
func (r *ProvisionerReconciler) deleteClaim(ctx context.Context, nc *nebulav1alpha1.NodeClaim) error {
	return client.IgnoreNotFound(r.Delete(ctx, nc, client.Preconditions{UID: &nc.UID}))
}

// SetupWithManager wires one provisioner per provider, each over that provider's claims only.
func (r *ProvisionerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	ofProvider := predicate.NewPredicateFuncs(func(o client.Object) bool {
		return o.GetLabels()[nebulav1alpha1.ProviderLabel] == r.Provider
	})
	b := ctrl.NewControllerManagedBy(mgr).
		For(&nebulav1alpha1.NodeClaim{}, builder.WithPredicates(ofProvider, ignoreCostAccrual())).
		Named("provisioner-" + r.Provider).
		WithOptions(controller.Options{MaxConcurrentReconciles: provisionWorkers})
	if r.EnvCaches != nil {
		b = b.WatchesRawSource(r.EnvCaches)
	}
	return b.Complete(r)
}

// InFlight is the set of claims with a Provision call in progress. The NodeClaim finalizer
// waits for a claim to leave it: a gated Pod's deletion is immediate, so without the wait
// teardown could look for the instance before the create that makes it has answered.
//
// A Provision registers through admit, which re-reads the claim under the same lock has takes.
// Teardown runs only once the deletion is in the cache, so either it sees the Provision or the
// re-read sees the deletion. That holds only while the Provisioner and the NodeClaim controller
// share one cache.
type InFlight struct {
	mu sync.Mutex
	m  map[string]int
}

// NewInFlight returns an empty set.
func NewInFlight() *InFlight { return &InFlight{m: map[string]int{}} }

// admit registers a Provision for claim unless released says the claim is going away. A nil
// set tracks nothing and only checks released.
func (f *InFlight) admit(claim string, released func() (bool, error)) (bool, error) {
	if f == nil {
		gone, err := released()
		return err == nil && !gone, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if gone, err := released(); err != nil || gone {
		return false, err
	}
	f.m[claim]++
	return true, nil
}

func (f *InFlight) done(claim string) {
	if f == nil {
		return
	}
	f.mu.Lock()
	if f.m[claim]--; f.m[claim] <= 0 {
		delete(f.m, claim)
	}
	f.mu.Unlock()
}

// has reports whether a Provision for claim is in progress. A nil set has none.
func (f *InFlight) has(claim string) bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.m[claim] > 0
}
