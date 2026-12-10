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
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/vnode"
)

// fakeClaimProvisioner records the claims it was asked to provision or forget and answers
// every Provision with err. during, when set, runs inside the call.
type fakeClaimProvisioner struct {
	err       error
	during    func(nc *nebulav1alpha1.NodeClaim)
	provision []string
}

func (f *fakeClaimProvisioner) Provision(_ context.Context, _ *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error {
	f.provision = append(f.provision, nc.Name)
	if f.during != nil {
		f.during(nc)
	}
	return f.err
}

func newProvisioner(t *testing.T, objs []client.Object, prov *fakeClaimProvisioner) (*ProvisionerReconciler, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).
		WithStatusSubresource(&corev1.Pod{}, &nebulav1alpha1.NodeClaim{}).Build()
	return &ProvisionerReconciler{Client: c, Provider: "modal", Provisioner: prov, InFlight: NewInFlight()}, c
}

// provisionClaim builds the claim placement makes for gatedPod("p1", "default", "uid-1", ...).
func provisionClaim() *nebulav1alpha1.NodeClaim {
	nc := newClaim("default-p1", "p1", "default", "uid-1", "modal")
	nc.UID = "claim-uid-1"
	nc.Labels = map[string]string{nebulav1alpha1.ProviderLabel: "modal"}
	return nc
}

func reconcileProvisioner(r *ProvisionerReconciler) (reconcile.Result, error) {
	return r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: "default-p1"}})
}

func TestProvisioner_ProvisionedClaimUngatesAndRoutes(t *testing.T) {
	pod := gatedPod("p1", "default", "uid-1", "pool-a", "H100")
	// Another controller's gate is not ours to remove.
	pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: "example.com/other"})
	prov := &fakeClaimProvisioner{}
	r, c := newProvisioner(t, []client.Object{pod, provisionClaim()}, prov)

	if res, err := reconcileProvisioner(r); err != nil || res != (reconcile.Result{}) {
		t.Fatalf("reconcile = %+v, %v", res, err)
	}
	if len(prov.provision) != 1 {
		t.Fatalf("Provision called %d times, want 1", len(prov.provision))
	}
	got := getPod(t, c, "default", "p1")
	if hasGateNamed(got) {
		t.Fatal("expected the provider-selection gate removed")
	}
	if len(got.Spec.SchedulingGates) != 1 || got.Spec.SchedulingGates[0].Name != "example.com/other" {
		t.Fatalf("gates = %v, want only example.com/other kept", got.Spec.SchedulingGates)
	}
	if got.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] != "modal" {
		t.Fatalf("nodeSelector = %v, want provider=modal", got.Spec.NodeSelector)
	}
}

// The finalizer reads InFlight to decide whether teardown may look for the instance yet.
func TestProvisioner_ClaimIsInFlightOnlyDuringProvision(t *testing.T) {
	var during bool
	prov := &fakeClaimProvisioner{}
	r, _ := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)
	prov.during = func(nc *nebulav1alpha1.NodeClaim) { during = r.InFlight.has(nc.Name) }

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !during {
		t.Fatal("expected the claim in flight while Provision runs")
	}
	if r.InFlight.has("default-p1") {
		t.Fatal("expected the claim out of flight once Provision answered")
	}
}

// No capacity yet leaves the Pod gated with no requeue: the poll loop settles the claim, and
// its write is what reconciles the claim next.
func TestProvisioner_NotAllocatedStaysGatedForThePollLoop(t *testing.T) {
	prov := &fakeClaimProvisioner{err: fmt.Errorf("wrapped: %w", vnode.ErrNotAllocated)}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)

	res, err := reconcileProvisioner(r)
	if err != nil || res != (reconcile.Result{}) {
		t.Fatalf("reconcile = %+v, %v; want no requeue", res, err)
	}
	got := getPod(t, c, "default", "p1")
	if !hasGateNamed(got) {
		t.Fatal("expected the Pod still gated until capacity is committed")
	}
	if msg := scheduledCondition(t, got).Message; !strings.Contains(msg, "waiting for modal to allocate") {
		t.Fatalf("gated reason = %q", msg)
	}
}

// A claim already recording an instance is the poll loop's to settle: asking Provision again
// would be a provider call per claim per pass.
func TestProvisioner_RecordedInstanceIsNotAskedAgain(t *testing.T) {
	nc := provisionClaim()
	nc.Status.InstanceID = "sb-1"
	prov := &fakeClaimProvisioner{}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), nc}, prov)

	if res, err := reconcileProvisioner(r); err != nil || res != (reconcile.Result{}) {
		t.Fatalf("reconcile = %+v, %v", res, err)
	}
	if len(prov.provision) != 0 {
		t.Fatalf("provisioned %v, want the recorded instance left to the poll loop", prov.provision)
	}
	if got := getPod(t, c, "default", "p1"); !hasGateNamed(got) {
		t.Fatal("expected the Pod still gated")
	}
}

// The poll loop ends a claim whose instance was refused or lost before allocation; the
// Provisioner deletes it so placement tries again, and counts which it was.
func TestProvisioner_EndedBeforeAllocationTriesAgain(t *testing.T) {
	for name, tc := range map[string]struct {
		reason, outcome string
	}{
		"refused": {reason: nebulav1alpha1.PodReasonProvisionFailed, outcome: metrics.AttemptRefused},
		"lost":    {reason: nebulav1alpha1.PodReasonTerminated, outcome: metrics.AttemptLost},
	} {
		t.Run(name, func(t *testing.T) {
			nc := provisionClaim()
			nc.Spec.CapacityType, nc.Spec.Region = nebulav1alpha1.CapacityOnDemand, "us-east"
			nc.Status.InstanceID, nc.Status.Phase = "sb-1", nebulav1alpha1.NodeClaimTerminated
			nc.Status.Conditions = []metav1.Condition{{Type: nebulav1alpha1.NodeClaimConditionReady,
				Status: metav1.ConditionFalse, Reason: tc.reason, Message: "no node", LastTransitionTime: metav1.Now()}}
			prov := &fakeClaimProvisioner{}
			r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", "H100"), nc}, prov)
			l := attemptLabels("modal", nebulav1alpha1.CapacityOnDemand, "us-east", "H100", tc.outcome)
			before := counterVal(t, metrics.ProvisionAttempts, l)

			if _, err := reconcileProvisioner(r); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if len(prov.provision) != 0 || getClaim(t, c, "default-p1").DeletionTimestamp.IsZero() {
				t.Fatalf("provisioned %v; want the claim deleted for the next attempt", prov.provision)
			}
			if got := counterVal(t, metrics.ProvisionAttempts, l) - before; got != 1 {
				t.Fatalf("%s attempts += %v, want 1", tc.outcome, got)
			}
			if msg := scheduledCondition(t, getPod(t, c, "default", "p1")).Message; !strings.Contains(msg, "no node") {
				t.Fatalf("gated reason = %q, want the cause", msg)
			}
		})
	}
}

// A refusal deletes the claim so placement can try the next candidate; the precondition keeps
// it from deleting a newer attempt that took the same name meanwhile.
func TestProvisioner_RefusedDeletesOnlyThatClaimIncarnation(t *testing.T) {
	t.Run("same incarnation", func(t *testing.T) {
		prov := &fakeClaimProvisioner{err: fmt.Errorf("%w: no capacity", vnode.ErrRefused)}
		r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)

		if _, err := reconcileProvisioner(r); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if nc := getClaim(t, c, "default-p1"); nc.DeletionTimestamp.IsZero() {
			t.Fatal("expected the refused claim deleted")
		}
		got := getPod(t, c, "default", "p1")
		if !hasGateNamed(got) {
			t.Fatal("expected the Pod still gated for the next candidate")
		}
		if msg := scheduledCondition(t, got).Message; !strings.Contains(msg, "trying the next candidate") {
			t.Fatalf("gated reason = %q", msg)
		}
	})
	// The fake client ignores a UID precondition, so this checks the one sent.
	t.Run("UID precondition", func(t *testing.T) {
		var uid *types.UID
		c := fake.NewClientBuilder().WithScheme(testScheme(t)).
			WithObjects(gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()).
			WithStatusSubresource(&corev1.Pod{}, &nebulav1alpha1.NodeClaim{}).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					o := &client.DeleteOptions{}
					o.ApplyOptions(opts)
					if o.Preconditions != nil {
						uid = o.Preconditions.UID
					}
					return cl.Delete(ctx, obj, opts...)
				},
			}).Build()
		r := &ProvisionerReconciler{Client: c, Provider: "modal",
			Provisioner: &fakeClaimProvisioner{err: vnode.ErrRefused}, InFlight: NewInFlight()}

		if _, err := reconcileProvisioner(r); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if uid == nil || *uid != "claim-uid-1" {
			t.Fatalf("delete precondition UID = %v, want claim-uid-1", uid)
		}
	})
}

// A failure that blocked nothing keeps the Pod gated on the same claim: failing it would only
// have its owner recreate it onto the same candidate.
func TestProvisioner_InstanceLostStartsAFreshClaim(t *testing.T) {
	prov := &fakeClaimProvisioner{err: fmt.Errorf("%w: answered inst-B", vnode.ErrInstanceLost)}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if nc := getClaim(t, c, "default-p1"); nc.DeletionTimestamp.IsZero() {
		t.Fatal("expected the claim deleted so placement makes a fresh one")
	}
	got := getPod(t, c, "default", "p1")
	if !hasGateNamed(got) {
		t.Fatal("expected the Pod still gated")
	}
	if msg := scheduledCondition(t, got).Message; !strings.Contains(msg, "trying again") {
		t.Fatalf("gated reason = %q", msg)
	}
}

func TestProvisioner_ProvisionFailedStaysGatedAndRetries(t *testing.T) {
	prov := &fakeClaimProvisioner{err: fmt.Errorf("%w: bad image", vnode.ErrProvisionFailed)}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)

	res, err := reconcileProvisioner(r)
	if err != nil || res.RequeueAfter != provisionFailedRequeue {
		t.Fatalf("reconcile = %+v, %v; want RequeueAfter %v", res, err, provisionFailedRequeue)
	}
	got := getPod(t, c, "default", "p1")
	if got.Status.Phase == corev1.PodFailed || !hasGateNamed(got) {
		t.Fatalf("pod %s, gated %v; want it still gated", got.Status.Phase, hasGateNamed(got))
	}
	if msg := scheduledCondition(t, got).Message; !strings.Contains(msg, "bad image") {
		t.Fatalf("gated reason = %q, want the cause", msg)
	}
	if nc := getClaim(t, c, "default-p1"); !nc.DeletionTimestamp.IsZero() {
		t.Fatal("the claim is retried, not deleted")
	}
}

func TestProvisioner_OtherErrorStaysGatedAndRetries(t *testing.T) {
	prov := &fakeClaimProvisioner{err: errors.New("caches not synced")}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()}, prov)

	if _, err := reconcileProvisioner(r); !errors.Is(err, prov.err) {
		t.Fatalf("reconcile error = %v, want %v", err, prov.err)
	}
	got := getPod(t, c, "default", "p1")
	if !hasGateNamed(got) {
		t.Fatal("expected the Pod still gated")
	}
	if msg := scheduledCondition(t, got).Message; !strings.Contains(msg, "caches not synced") {
		t.Fatalf("gated reason = %q", msg)
	}
	if nc := getClaim(t, c, "default-p1"); !nc.DeletionTimestamp.IsZero() {
		t.Fatal("expected the claim kept for the retry")
	}
}

// A claim no gated Pod is waiting on is the NodeClaim controller's to clean up.
func TestProvisioner_LeavesClaimsNoGatedPodWaitsOn(t *testing.T) {
	now := metav1.Now()
	for _, tc := range []struct {
		name string
		pod  func(*corev1.Pod) *corev1.Pod
	}{
		{"no Pod", func(*corev1.Pod) *corev1.Pod { return nil }},
		{"another incarnation", func(p *corev1.Pod) *corev1.Pod { p.UID = "uid-2"; return p }},
		{"ungated", func(p *corev1.Pod) *corev1.Pod { p.Spec.SchedulingGates = nil; return p }},
		{"deleting", func(p *corev1.Pod) *corev1.Pod {
			p.DeletionTimestamp, p.Finalizers = &now, []string{"example.com/hold"}
			return p
		}},
		{"finished", func(p *corev1.Pod) *corev1.Pod { p.Status.Phase = corev1.PodSucceeded; return p }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objs := []client.Object{provisionClaim()}
			pod := tc.pod(gatedPod("p1", "default", "uid-1", "pool-a", ""))
			if pod != nil {
				objs = append(objs, pod)
			}
			prov := &fakeClaimProvisioner{}
			r, c := newProvisioner(t, objs, prov)

			if res, err := reconcileProvisioner(r); err != nil || res != (reconcile.Result{}) {
				t.Fatalf("reconcile = %+v, %v", res, err)
			}
			if len(prov.provision) != 0 {
				t.Fatalf("Provision called for %v", prov.provision)
			}
			if pod != nil {
				if got := getPod(t, c, "default", "p1"); got.ResourceVersion != "999" {
					t.Fatalf("Pod written: gates %v nodeSelector %v", got.Spec.SchedulingGates, got.Spec.NodeSelector)
				}
			}
		})
	}
}

// Allocated is Provision's answer already recorded, as after an ungate that failed: release the
// Pod without asking the provider again.
func TestProvisioner_AllocatedClaimUngatesWithoutProvisioning(t *testing.T) {
	nc := provisionClaim()
	nc.Status.Phase = nebulav1alpha1.NodeClaimAllocated
	prov := &fakeClaimProvisioner{}
	r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), nc}, prov)

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(prov.provision) != 0 {
		t.Fatalf("Provision called for an Allocated claim")
	}
	got := getPod(t, c, "default", "p1")
	if hasGateNamed(got) || got.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] != "modal" {
		t.Fatalf("expected ungated and routed, got gates %v nodeSelector %v", got.Spec.SchedulingGates, got.Spec.NodeSelector)
	}
}

func TestProvisioner_EndingClaimIsLeftAlone(t *testing.T) {
	for _, phase := range []nebulav1alpha1.NodeClaimPhase{nebulav1alpha1.NodeClaimTerminating, nebulav1alpha1.NodeClaimTerminated} {
		t.Run(string(phase), func(t *testing.T) {
			nc := provisionClaim()
			nc.Status.Phase = phase
			prov := &fakeClaimProvisioner{}
			r, c := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), nc}, prov)

			if _, err := reconcileProvisioner(r); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if len(prov.provision) != 0 || !hasGateNamed(getPod(t, c, "default", "p1")) {
				t.Fatalf("expected nothing done: Provision calls %v", prov.provision)
			}
		})
	}
}

func TestProvisioner_DeletingClaimIsNotProvisioned(t *testing.T) {
	nc := provisionClaim()
	deleteClaim(t, nc)
	prov := &fakeClaimProvisioner{}
	r, _ := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", ""), nc}, prov)

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if len(prov.provision) != 0 {
		t.Fatalf("provisioned %v, want nothing for a deleting claim", prov.provision)
	}
}

// The claim is deleted after the Provisioner's first read, before it registers in InFlight.
// Teardown then sees nothing in flight and looks for an instance, so a create after that point
// would make one nothing reclaims.
func TestProvisioner_ClaimDeletedBeforeAdmissionIsNotProvisioned(t *testing.T) {
	prov := &fakeClaimProvisioner{}
	inFlight := NewInFlight()
	var tornDown bool
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).
		WithObjects(gatedPod("p1", "default", "uid-1", "pool-a", ""), provisionClaim()).
		WithStatusSubresource(&corev1.Pod{}, &nebulav1alpha1.NodeClaim{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, isPod := obj.(*corev1.Pod); isPod && !tornDown {
					tornDown = true
					if err := cl.Delete(ctx, provisionClaim()); err != nil {
						t.Fatalf("delete claim: %v", err)
					}
					if inFlight.has("default-p1") {
						t.Fatal("the claim is in flight before the Provisioner admitted it")
					}
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).Build()
	r := &ProvisionerReconciler{Client: c, Provider: "modal", Provisioner: prov, InFlight: inFlight}

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if !tornDown {
		t.Fatal("the Pod read never ran; the test no longer splits the first read from admission")
	}
	if len(prov.provision) != 0 {
		t.Fatalf("provisioned %v after teardown found nothing in flight; the instance would leak", prov.provision)
	}
	if inFlight.has("default-p1") {
		t.Fatal("a refused admission must not stay in flight")
	}
}

func TestProvisioner_MissingClaimIsNothingToDo(t *testing.T) {
	prov := &fakeClaimProvisioner{}
	r, _ := newProvisioner(t, nil, prov)

	if res, err := reconcileProvisioner(r); err != nil || res != (reconcile.Result{}) {
		t.Fatalf("reconcile = %+v, %v", res, err)
	}
	if len(prov.provision) != 0 {
		t.Fatalf("provisioned %v, want nothing", prov.provision)
	}
}

// Overlapping calls for one claim (a cache-lagged retry) must not clear it while one still runs.
func TestInFlight_CountsOverlappingCalls(t *testing.T) {
	f := NewInFlight()
	start(t, f, "c1")
	start(t, f, "c1")
	f.done("c1")
	if !f.has("c1") {
		t.Fatal("expected c1 in flight while one call remains")
	}
	f.done("c1")
	if f.has("c1") {
		t.Fatal("expected c1 out of flight after both calls")
	}

	var none *InFlight
	start(t, none, "c1")
	none.done("c1")
	if none.has("c1") {
		t.Fatal("a nil set has nothing in flight")
	}
}

// A claim the re-read says is going away is never registered, so teardown never waits on it.
func TestInFlight_AdmitRefusesAReleasedClaim(t *testing.T) {
	f := NewInFlight()
	if ok, err := f.admit("c1", func() (bool, error) { return true, nil }); ok || err != nil {
		t.Fatalf("admit = %v, %v; want refused", ok, err)
	}
	if f.has("c1") {
		t.Fatal("a refused claim must not be in flight")
	}
	readErr := errors.New("cache read failed")
	if ok, err := f.admit("c1", func() (bool, error) { return false, readErr }); ok || !errors.Is(err, readErr) {
		t.Fatalf("admit = %v, %v; want refused with the read error", ok, err)
	}
}

// start admits claim as a Provision whose claim is live.
func start(t *testing.T, f *InFlight, claim string) {
	t.Helper()
	if ok, err := f.admit(claim, func() (bool, error) { return false, nil }); !ok || err != nil {
		t.Fatalf("admit %s = %v, %v", claim, ok, err)
	}
}

// attemptLabels is decisionLabels with an attempt outcome.
func attemptLabels(prov string, tier nebulav1alpha1.CapacityType, region, accel, outcome string) prometheus.Labels {
	l := decisionLabels(prov, tier, region, accel)
	l["result"] = outcome
	return l
}

// The landing is counted once, as an allocated attempt, and its wait runs from POD CREATION to
// the gate coming off: a Pod that sat gated through a refused attempt must report that time,
// not the moment its last claim was made.
func TestProvisioner_UngateRecordsTheLandingAndItsWait(t *testing.T) {
	landed := decisionLabels("modal", nebulav1alpha1.CapacityOnDemand, "us-east", "H100")
	allocated := attemptLabels("modal", nebulav1alpha1.CapacityOnDemand, "us-east", "H100", metrics.AttemptAllocated)
	beforeAllocated := counterVal(t, metrics.ProvisionAttempts, allocated)
	beforeSamples, beforeSum := histStats(t, metrics.PlacementWaitDuration, landed)

	pod := gatedPod("p1", "default", "uid-1", "pool-a", "H100")
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * time.Minute))
	nc := provisionClaim()
	nc.Spec.CapacityType = nebulav1alpha1.CapacityOnDemand
	nc.Spec.Region = "us-east"
	r, _ := newProvisioner(t, []client.Object{pod, nc}, &fakeClaimProvisioner{})

	if _, err := reconcileProvisioner(r); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := counterVal(t, metrics.ProvisionAttempts, allocated) - beforeAllocated; got != 1 {
		t.Fatalf("allocated attempts delta = %v, want 1", got)
	}
	samples, sum := histStats(t, metrics.PlacementWaitDuration, landed)
	if got := samples - beforeSamples; got != 1 {
		t.Fatalf("wait observations delta = %d, want 1", got)
	}
	if got := sum - beforeSum; got < 100 {
		t.Fatalf("observed wait = %vs, want >= 100s (measured from Pod creation)", got)
	}
}

// Each attempt is counted once, by how it ended. One not yet settled (not allocated, or an
// error that decided nothing) counts nothing until it does.
func TestProvisioner_RecordsEachAttemptsOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string // "" for no outcome yet
	}{
		{name: "refused", err: fmt.Errorf("wrapped: %w", vnode.ErrRefused), want: metrics.AttemptRefused},
		{name: "failed", err: fmt.Errorf("wrapped: %w", vnode.ErrProvisionFailed), want: metrics.AttemptFailed},
		{name: "lost", err: fmt.Errorf("wrapped: %w", vnode.ErrInstanceLost), want: metrics.AttemptLost},
		{name: "not allocated", err: fmt.Errorf("wrapped: %w", vnode.ErrNotAllocated)},
		{name: "undecided", err: errors.New("caches not synced")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcomes := []string{metrics.AttemptAllocated, metrics.AttemptRefused, metrics.AttemptFailed, metrics.AttemptLost}
			before := map[string]float64{}
			for _, o := range outcomes {
				before[o] = counterVal(t, metrics.ProvisionAttempts, attemptLabels("modal", "", "", "H100", o))
			}
			prov := &fakeClaimProvisioner{err: tc.err}
			r, _ := newProvisioner(t, []client.Object{gatedPod("p1", "default", "uid-1", "pool-a", "H100"), provisionClaim()}, prov)

			_, _ = reconcileProvisioner(r)
			for _, o := range outcomes {
				want := 0.0
				if o == tc.want {
					want = 1
				}
				got := counterVal(t, metrics.ProvisionAttempts, attemptLabels("modal", "", "", "H100", o)) - before[o]
				if got != want {
					t.Fatalf("%s attempts delta = %v, want %v", o, got, want)
				}
			}
		})
	}
}
