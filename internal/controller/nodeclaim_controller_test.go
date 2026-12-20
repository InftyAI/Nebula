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
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

// fakeProvider is a minimal provider.Provider. On the happy path the NodeClaim
// controller never touches a provider (VK owns provisioning), but the teardown
// backstop calls FindByClaim/Terminate on the deletion path, so this records those.
type fakeProvider struct {
	name string

	list             []provider.Instance // what List returns, and what FindByClaim searches
	listErr          error               // if set, List and FindByClaim fail
	findRegions      []string            // regions passed to FindByClaim, one per call
	terminated       []string            // instance ids passed to Terminate, in order
	regions          []string            // regions passed to Terminate, positionally paired with terminated
	terminateErr     error               // if set, Terminate fails
	gpus             []string            // accelerators MapAccelerator offers; nil = offer any
	spot             bool                // Capabilities().SupportsSpot (placement skips Spot without it)
	egress           bool                // Capabilities().SupportsEgressPolicy (placement skips restricted pools without it)
	gpuOnly          bool                // !Capabilities().SupportsCPUOnly (placement skips CPU-only Pods)
	maxDiskGiBPerPod int                 // Capabilities().MaxDiskGiBPerPod (placement skips Pods asking more)
	// expandRegions overrides ResolveRegions; nil = pass the declaration through.
	expandRegions func([]string) []string
}

func (f *fakeProvider) Name() string { return f.name }
func (f *fakeProvider) Capabilities() provider.Capabilities {
	return provider.Capabilities{
		SupportsSpot: f.spot, SupportsEgressPolicy: f.egress, SupportsCPUOnly: !f.gpuOnly, MaxDiskGiBPerPod: f.maxDiskGiBPerPod,
	}
}
func (f *fakeProvider) Provision(context.Context, *corev1.Pod, provider.ProvisionRequest) (provider.ProvisionResult, error) {
	return provider.ProvisionResult{}, nil
}
func (f *fakeProvider) Terminate(_ context.Context, id, region string) error {
	f.terminated = append(f.terminated, id)
	f.regions = append(f.regions, region)
	return f.terminateErr
}
func (f *fakeProvider) Get(_ context.Context, id, _ string) (*provider.Instance, error) {
	for _, inst := range f.list {
		if inst.ID == id {
			return &inst, nil
		}
	}
	return nil, nil
}
func (f *fakeProvider) List(context.Context) ([]provider.Instance, error) {
	return f.list, f.listErr
}
func (f *fakeProvider) FindByClaim(_ context.Context, claim, region string) (*provider.Instance, error) {
	f.findRegions = append(f.findRegions, region)
	if f.listErr != nil {
		return nil, f.listErr
	}
	for _, inst := range f.list {
		if inst.ClaimName == claim {
			return &inst, nil
		}
	}
	return nil, nil
}
func (f *fakeProvider) Offerings(context.Context) ([]provider.Offering, error) { return nil, nil }
func (f *fakeProvider) MapAccelerator(c string, _ int32) ([]string, bool) {
	if f.gpus == nil {
		return []string{c}, true // offer any accelerator
	}
	for _, g := range f.gpus {
		if g == c {
			return []string{c}, true
		}
	}
	return nil, false
}

// ResolveRegions is region-simple like Modal: declared tokens are their own geographies, an
// unconstrained pool takes the narrowing as its constraint, and no declaration at all is
// one unpinned candidate. Tests that need group expansion set expandRegions.
func (f *fakeProvider) ResolveRegions(declared, narrowTo []string) []string {
	if f.expandRegions != nil {
		declared = f.expandRegions(declared)
	}
	switch {
	case len(narrowTo) > 0 && len(declared) == 0:
		return narrowTo
	case len(narrowTo) > 0:
		var out []string
		for _, d := range declared {
			if slices.Contains(narrowTo, d) {
				out = append(out, d)
			}
		}
		return out
	case len(declared) == 0:
		return []string{""}
	}
	return declared
}
func (f *fakeProvider) ClassifyProvisionError(error, string, string) provider.BlockScope {
	return provider.BlockScope{}
}

// resolver returns a Providers func that resolves only the given provider.
// It takes the interface, not *fakeProvider, so a test can register a REAL adapter where the
// thing under test is that adapter's own behaviour (see the region-narrowing tests).
func resolver(provs ...provider.Provider) func(string) (provider.Provider, bool) {
	return func(name string) (provider.Provider, bool) {
		for _, p := range provs {
			if p.Name() == name {
				return p, true
			}
		}
		return nil, false
	}
}

// testScheme builds a scheme with core + Nebula types registered.
func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := nebulav1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("add nebula scheme: %v", err)
	}
	return s
}

// newClaimReconciler wires a NodeClaimReconciler over a fake client seeded with
// objs. Any fakeProviders passed are registered as the reconciler's resolver so
// the teardown backstop can reach them.
func newClaimReconciler(t *testing.T, objs []client.Object, provs ...provider.Provider) (*NodeClaimReconciler, client.Client) {
	t.Helper()
	s := testScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithStatusSubresource(&nebulav1alpha1.NodeClaim{}).
		Build()
	r := &NodeClaimReconciler{Client: c, Scheme: s}
	if len(provs) > 0 {
		r.Providers = resolver(provs...)
	}
	return r, c
}

func newPod(name, ns, uid string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, UID: types.UID(uid)},
		Spec: corev1.PodSpec{
			NodeName:   "nebula-fake",
			Containers: []corev1.Container{{Name: "main", Image: "img"}},
		},
		Status: corev1.PodStatus{Phase: phase, PodIP: "1.2.3.4"},
	}
}

// newClaim builds a steady-state claim: it already carries the terminate
// finalizer, since the normal reconcile adds that before doing anything else.
// Use newClaimNoFinalizer to exercise the finalizer-addition path itself.
func newClaim(name, podName, podNS, podUID, prov string) *nebulav1alpha1.NodeClaim {
	nc := newClaimNoFinalizer(name, podName, podNS, podUID, prov)
	nc.Finalizers = []string{nebulav1alpha1.TerminateInstanceFinalizer}
	return nc
}

func newClaimNoFinalizer(name, podName, podNS, podUID, prov string) *nebulav1alpha1.NodeClaim {
	return &nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: nebulav1alpha1.NodeClaimSpec{
			PodRef:   nebulav1alpha1.PodReference{Namespace: podNS, Name: podName, UID: podUID},
			Provider: prov,
		},
	}
}

func reconcileClaim(t *testing.T, r *NodeClaimReconciler, name string) reconcile.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), reconcile.Request{
		NamespacedName: types.NamespacedName{Name: name},
	})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return res
}

func getClaim(t *testing.T, c client.Client, name string) *nebulav1alpha1.NodeClaim {
	t.Helper()
	var nc nebulav1alpha1.NodeClaim
	if err := c.Get(context.Background(), types.NamespacedName{Name: name}, &nc); err != nil {
		t.Fatalf("get claim %s: %v", name, err)
	}
	return &nc
}

func TestReconcile_AddsFinalizerBeforePlacing(t *testing.T) {
	// A claim with no finalizer: the first reconcile must add the terminate
	// finalizer (and do nothing else) so teardown is guaranteed from the start.
	pod := newPod("p1", "default", "uid-1", corev1.PodRunning)
	claim := newClaimNoFinalizer("c1", "p1", "default", "uid-1", "fake")
	r, c := newClaimReconciler(t, []client.Object{pod, claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if !hasFinalizer(got) {
		t.Fatal("expected terminate finalizer to be added on first reconcile")
	}
	// Phase must NOT yet be Running: the finalizer-add reconcile returns early.
	if got.Status.Phase == nebulav1alpha1.NodeClaimRunning {
		t.Fatal("must not mark Running in the same reconcile that adds the finalizer")
	}
}

func TestReconcile_MarksRunningWhenPodPresent(t *testing.T) {
	// With the finalizer already present and the served Pod alive, the claim is
	// marked Running, reason Allocated, and nothing is torn down.
	pod := newPod("p1", "default", "uid-1", corev1.PodRunning)
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	r, c := newClaimReconciler(t, []client.Object{pod, claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimRunning || got.Status.Reason != nebulav1alpha1.NodeClaimReasonAllocated {
		t.Fatalf("phase %q reason %q, want Running, Allocated", got.Status.Phase, got.Status.Reason)
	}
	if !got.DeletionTimestamp.IsZero() {
		t.Fatal("must not delete a claim whose Pod is present")
	}
}

func TestReconcile_PendingPodDoesNotMarkRunning(t *testing.T) {
	// A served Pod that exists but is still provisioning (PodPending) must NOT
	// flip the claim to Running: nothing holds capacity yet, so nothing bills.
	pod := newPod("p1", "default", "uid-1", corev1.PodPending)
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	r, c := newClaimReconciler(t, []client.Object{pod, claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase == nebulav1alpha1.NodeClaimRunning {
		t.Fatal("must not mark Running while the Pod is still provisioning")
	}
	if got.Status.Phase != nebulav1alpha1.NodeClaimPending || got.Status.Reason != nebulav1alpha1.NodeClaimReasonProvisioning {
		t.Fatalf("phase %q reason %q, want Pending, Provisioning", got.Status.Phase, got.Status.Reason)
	}
}

func TestReconcile_BootingPodEarnsRunning(t *testing.T) {
	// A served Pod that is Pending with reason Initializing means the instance EXISTS
	// and is booting (e.g. EC2 running but <2/2 checks, or a Modal sandbox whose
	// readiness probe has not passed). vnode stamps that reason only for an instance
	// it observed in the provider's List, so it is positive evidence of existence —
	// and existence, not readiness, is what the claim tracks. It must be Running: the
	// box is real and billable.
	pod := newPod("p1", "default", "uid-1", corev1.PodPending)
	pod.Status.Reason = podReasonInitializing
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	r, c := newClaimReconciler(t, []client.Object{pod, claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimRunning {
		t.Fatalf("expected phase Running for a booting instance, got %q", got.Status.Phase)
	}
}

func TestReconcile_BootingPodGoneIsTornDownWithoutGrace(t *testing.T) {
	// The point of the change: a claim whose instance was confirmed to exist while
	// still BOOTING, and whose Pod then disappears, must self-delete immediately so
	// the finalizer reclaims the instance. Previously such a claim sat at
	// Initializing, which did not earn the guard, so a real billable GPU box was left
	// running behind the cache-lag grace window.
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.Phase = nebulav1alpha1.NodeClaimRunning // earned while booting
	prov := &fakeProvider{
		name: "fake",
		list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1"}},
	}
	// No Pod object: the served Pod is gone.
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	got := &nebulav1alpha1.NodeClaim{}
	err := c.Get(context.Background(), types.NamespacedName{Name: "c1"}, got)
	if err == nil && got.DeletionTimestamp.IsZero() {
		t.Fatal("expected the claim to be deleted (no grace) once its instance was known to exist")
	}
}

func TestReconcile_RunningClaimDoesNotDowngradeOnStatusFlap(t *testing.T) {
	// A Running claim whose Pod briefly drops back to Pending (a status-check flap) must
	// NOT downgrade: the instance it confirmed is still billing.
	pod := newPod("p1", "default", "uid-1", corev1.PodPending)
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.Phase = nebulav1alpha1.NodeClaimRunning
	prov := &fakeProvider{
		name: "fake",
		list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1"}},
	}
	r, c := newClaimReconciler(t, []client.Object{pod, claim}, prov)

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimRunning {
		t.Fatalf("Running must not downgrade on a transient flap, got %q", got.Status.Phase)
	}
}

func TestReconcile_MigratesDeprecatedBoundClaim(t *testing.T) {
	// A claim written before both renames. Its Pod is Pending with no Initializing reason,
	// which on its own reads as Pending: unless the migration runs before the hold, the
	// claim would stop billing.
	pod := newPod("p1", "default", "uid-1", corev1.PodPending)
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	at := metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	claim.Status.Phase = nebulav1alpha1.NodeClaimBoundDeprecated
	claim.Status.ProvisionedAt = &at
	r, c := newClaimReconciler(t, []client.Object{pod, claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimRunning {
		t.Fatalf("expected phase Running, got %q", got.Status.Phase)
	}
	// ProvisionedAt is kept: a rolled-back manager bills teardown only while it is set.
	if got.Status.AllocatedAt == nil || !got.Status.AllocatedAt.Equal(&at) ||
		got.Status.ProvisionedAt == nil || !got.Status.ProvisionedAt.Equal(&at) {
		t.Fatalf("allocatedAt %v provisionedAt %v, want both %v",
			got.Status.AllocatedAt, got.Status.ProvisionedAt, at)
	}

	// Migrated once: the next pass has nothing to write.
	rv := got.ResourceVersion
	reconcileClaim(t, r, "c1")
	if again := getClaim(t, c, "c1"); again.ResourceVersion != rv {
		t.Fatalf("a migrated claim was written again (resourceVersion %s -> %s)", rv, again.ResourceVersion)
	}
}

func TestReconcile_TerminalPodMarksFailed(t *testing.T) {
	// A served Pod that has reached a terminal phase (VK reports the external
	// instance gone) must move the claim to Failed, with the Pod's reason, rather
	// than leave it billing as Running. The claim is NOT deleted — its Pod still
	// exists (restartPolicy: Never leaves it around), and the instance is already gone.
	pod := newPod("p1", "default", "uid-1", corev1.PodFailed)
	pod.Status.Reason, pod.Status.Message = nebulav1alpha1.PodReasonTerminated, "external instance is gone"
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.Phase = nebulav1alpha1.NodeClaimRunning
	prov := &fakeProvider{name: "fake"} // instance already gone from List
	r, c := newClaimReconciler(t, []client.Object{pod, claim}, prov)

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimFailed || got.Status.Reason != pod.Status.Reason ||
		got.Status.Message != pod.Status.Message {
		t.Fatalf("phase %q reason %q message %q, want Failed with the Pod's reason and message",
			got.Status.Phase, got.Status.Reason, got.Status.Message)
	}
	if !got.DeletionTimestamp.IsZero() {
		t.Fatal("must not delete a Failed claim whose Pod still exists")
	}
}

// deletingPod is a Pod whose deletion was requested; the finalizer lets the fake client hold it.
func deletingPod(phase corev1.PodPhase) *corev1.Pod {
	pod := newPod("p1", "default", "uid-1", phase)
	pod.Finalizers = []string{"test.nebula.inftyai.com/hold"}
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	return pod
}

func TestReconcile_DeletePodMarksReclaimed(t *testing.T) {
	// DeletePod marks the Pod Succeeded once it has terminated the instance: the claim is
	// Reclaimed, and stops billing, before the Pod object goes.
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.Phase = nebulav1alpha1.NodeClaimRunning
	r, c := newClaimReconciler(t, []client.Object{deletingPod(corev1.PodSucceeded), claim})

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimReclaimed || got.Status.Reason != nebulav1alpha1.NodeClaimReasonReclaimed {
		t.Fatalf("phase %q reason %q, want Reclaimed", got.Status.Phase, got.Status.Reason)
	}
}

func TestReconcile_DeletingPendingClaimFollowsTheEvidence(t *testing.T) {
	// A Pod deleted before its claim saw it allocated still promotes the claim when it shows an
	// instance, so the rest of teardown bills; without that evidence it stays Pending and unbilled.
	for name, tc := range map[string]struct {
		phase  corev1.PodPhase
		reason string
		want   nebulav1alpha1.NodeClaimPhase
	}{
		"running":     {corev1.PodRunning, "", nebulav1alpha1.NodeClaimRunning},
		"booting":     {corev1.PodPending, podReasonInitializing, nebulav1alpha1.NodeClaimRunning},
		"no instance": {corev1.PodPending, nebulav1alpha1.PodReasonProvisioning, nebulav1alpha1.NodeClaimPending},
	} {
		t.Run(name, func(t *testing.T) {
			pod := deletingPod(tc.phase)
			pod.Status.Reason = tc.reason
			claim := newClaim("c1", "p1", "default", "uid-1", "fake")
			claim.Status.Phase = nebulav1alpha1.NodeClaimPending
			claim.Status.PriceUSDPerHour = "1.0000"
			r, c := newClaimReconciler(t, []client.Object{pod, claim})

			reconcileClaim(t, r, "c1")

			got := getClaim(t, c, "c1")
			if got.Status.Phase != tc.want || got.Status.Reason != nebulav1alpha1.NodeClaimReasonTerminating {
				t.Fatalf("phase %q reason %q, want %s, Terminating", got.Status.Phase, got.Status.Reason, tc.want)
			}
			if billing := got.Status.LastAccruedAt != nil; billing != (tc.want == nebulav1alpha1.NodeClaimRunning) {
				t.Fatalf("accrual anchor %v for a %s claim", got.Status.LastAccruedAt, tc.want)
			}
		})
	}
}

func TestReconcile_MigratesTerminatedByItsPod(t *testing.T) {
	// Only the Pod knows whether a Terminated claim was reclaimed or ended on its own.
	for podPhase, want := range map[corev1.PodPhase]nebulav1alpha1.NodeClaimPhase{
		corev1.PodSucceeded: nebulav1alpha1.NodeClaimReclaimed,
		corev1.PodFailed:    nebulav1alpha1.NodeClaimFailed,
	} {
		t.Run(string(podPhase), func(t *testing.T) {
			claim := newClaim("c1", "p1", "default", "uid-1", "fake")
			claim.Status.Phase = nebulav1alpha1.NodeClaimTerminatedDeprecated
			r, c := newClaimReconciler(t, []client.Object{newPod("p1", "default", "uid-1", podPhase), claim})

			reconcileClaim(t, r, "c1")

			if got := getClaim(t, c, "c1"); got.Status.Phase != want || got.Status.Reason == "" {
				t.Fatalf("phase %q reason %q, want %s with a reason", got.Status.Phase, got.Status.Reason, want)
			}
		})
	}
}

func TestReconcile_RunningClaimWithGonePodSelfDeletes(t *testing.T) {
	// A claim we previously observed Running, whose Pod has since vanished, is a
	// real teardown: the claim self-deletes (a finalizer keeps it around for the
	// backstop rather than dropping it immediately).
	claim := newClaim("c1", "gone", "default", "uid-1", "fake")
	claim.Status.Phase = nebulav1alpha1.NodeClaimRunning
	prov := &fakeProvider{name: "fake"}
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.DeletionTimestamp.IsZero() {
		t.Fatal("expected a Running claim with a gone Pod to be deleted")
	}
}

func TestReconcile_PendingPodGoneDeletesWithoutGrace(t *testing.T) {
	// A Pending claim has already reconciled on a live Pod, so an absent Pod is a
	// real teardown, not cache lag: delete at once instead of sitting out the grace window.
	claim := newClaim("c1", "pending", "default", "uid-1", "fake")
	claim.CreationTimestamp = metav1.NewTime(time.Now())
	claim.Status.Phase = nebulav1alpha1.NodeClaimPending
	prov := &fakeProvider{name: "fake"}
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	res := reconcileClaim(t, r, "c1")

	if res.RequeueAfter > 0 {
		t.Fatalf("expected no grace requeue for a claim that observed its Pod, got %+v", res)
	}
	got := getClaim(t, c, "c1")
	if got.DeletionTimestamp.IsZero() {
		t.Fatal("expected a Pending claim with a gone Pod to be deleted immediately")
	}
}

func TestReconcile_NeverObservedPodWaitsForGrace(t *testing.T) {
	// A claim that never reached Running and whose Pod is absent is treated as
	// possible cache lag within the grace window: requeue, do NOT delete.
	claim := newClaim("c1", "pending", "default", "uid-1", "fake")
	claim.CreationTimestamp = metav1.NewTime(time.Now())
	r, c := newClaimReconciler(t, []client.Object{claim})

	res := reconcileClaim(t, r, "c1")

	if res.RequeueAfter <= 0 {
		t.Fatalf("expected a requeue within the grace period, got %+v", res)
	}
	got := getClaim(t, c, "c1")
	if !got.DeletionTimestamp.IsZero() {
		t.Fatal("must not delete a never-observed claim inside the grace window (cache-lag guard)")
	}
}

func TestReconcile_NeverObservedPodDeletedAfterGrace(t *testing.T) {
	// Same claim, but the grace window has elapsed and the Pod never appeared:
	// nothing was ever provisioned, so the orphaned claim is deleted.
	claim := newClaim("c1", "pending", "default", "uid-1", "fake")
	claim.CreationTimestamp = metav1.NewTime(time.Now().Add(-2 * placementGracePeriod))
	prov := &fakeProvider{name: "fake"}
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	got := getClaim(t, c, "c1")
	if got.DeletionTimestamp.IsZero() {
		t.Fatal("expected an orphaned claim to be deleted after the grace period")
	}
}

func TestReconcileDelete_TerminatesInstanceByClaimName(t *testing.T) {
	// The backstop: on the deletion path, the instance is found by its
	// Pod-derived claim name and terminated before the finalizer drops. The lookup
	// gets spec.Region for the same reason Terminate does (see the test below).
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Spec.Region = "eu-west-1"
	deleteClaim(t, claim) // set deletionTimestamp; finalizer keeps it alive
	prov := &fakeProvider{
		name: "fake",
		list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1"}},
	}
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.terminated) != 1 || prov.terminated[0] != "inst-1" {
		t.Fatalf("expected Terminate(inst-1), got %v", prov.terminated)
	}
	if len(prov.findRegions) != 1 || prov.findRegions[0] != "eu-west-1" {
		t.Fatalf("regions passed to FindByClaim = %v, want [eu-west-1]", prov.findRegions)
	}
	if claimExists(t, c, "c1") {
		t.Fatal("expected finalizer released and claim gone after teardown")
	}
}

func TestReconcileDelete_UsesRecordedInstanceID(t *testing.T) {
	// When status.InstanceID is set (VK wrote it), the backstop terminates it
	// directly without a provider lookup.
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.InstanceID = "inst-recorded"
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake", list: []provider.Instance{{ID: "inst-recorded", ClaimName: "default-p1"}}}
	r, _ := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.terminated) != 1 || prov.terminated[0] != "inst-recorded" {
		t.Fatalf("expected Terminate(inst-recorded) from recorded id, got %v", prov.terminated)
	}
	if len(prov.findRegions) != 0 {
		t.Fatalf("FindByClaim called %d times with a recorded id, want 0", len(prov.findRegions))
	}
}

// The recorded id comes from a Pod annotation the workload's owner can write, so one naming
// another claim's instance must not be terminated: the backstop falls back to its own claim's.
func TestReconcileDelete_IgnoresForgedInstanceID(t *testing.T) {
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Status.InstanceID = "someone-elses"
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake", list: []provider.Instance{
		{ID: "someone-elses", ClaimName: "other-ns-victim"},
		{ID: "mine", ClaimName: "default-p1"},
	}}
	r, _ := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.terminated) != 1 || prov.terminated[0] != "mine" {
		t.Fatalf("terminated %v, want only this claim's instance", prov.terminated)
	}
}

// The backstop runs when VK never did, so the region VK held in memory is gone too. It
// must pass spec.Region, written before provisioning and never rewritten — otherwise a
// region-partitioned provider has to search for the instance and can conclude "already
// gone" about one it never looked for (see provider.Terminate).
func TestReconcileDelete_PassesTheClaimRegion(t *testing.T) {
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	claim.Spec.Region = "eu-west-1"
	claim.Status.InstanceID = "inst-1"
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake"}
	r, _ := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.regions) != 1 || prov.regions[0] != "eu-west-1" {
		t.Fatalf("regions passed to Terminate = %v, want [eu-west-1]", prov.regions)
	}
}

func TestReconcileDelete_NoInstanceIsIdempotentNoOp(t *testing.T) {
	// The happy path: VK's DeletePod already terminated, so List finds nothing.
	// Terminate is called with "" (idempotent no-op) and the finalizer releases.
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake"} // empty list
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.terminated) != 1 || prov.terminated[0] != "" {
		t.Fatalf("expected a no-op Terminate(\"\"), got %v", prov.terminated)
	}
	if claimExists(t, c, "c1") {
		t.Fatal("expected claim gone after a no-op teardown")
	}
}

func TestReconcileDelete_UnknownProviderReleasesFinalizer(t *testing.T) {
	// If no adapter is registered for the claim's provider, we must not wedge
	// deletion forever — the finalizer is released so the claim can be removed.
	claim := newClaim("c1", "p1", "default", "uid-1", "ghost")
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake"} // does not match "ghost"
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	reconcileClaim(t, r, "c1")

	if len(prov.terminated) != 0 {
		t.Fatalf("must not call Terminate on an unresolved provider, got %v", prov.terminated)
	}
	if claimExists(t, c, "c1") {
		t.Fatal("expected finalizer released so the claim is not stuck")
	}
}

func TestReconcileDelete_ListErrorRetries(t *testing.T) {
	// A transient List error must NOT release the finalizer — teardown retries
	// so the instance is never abandoned.
	claim := newClaim("c1", "p1", "default", "uid-1", "fake")
	deleteClaim(t, claim)
	prov := &fakeProvider{name: "fake", listErr: errListFailed}
	r, c := newClaimReconciler(t, []client.Object{claim}, prov)

	_, err := r.Reconcile(context.Background(), reconcile.Request{
		NamespacedName: types.NamespacedName{Name: "c1"},
	})
	if err == nil {
		t.Fatal("expected an error so reconcile retries on a List failure")
	}
	if !claimExists(t, c, "c1") {
		t.Fatal("must not release the finalizer while teardown is unresolved")
	}
}

func TestClaimsForPod_DerivesTheClaimName(t *testing.T) {
	// One Pod event enqueues exactly one request, named the way ensureClaim named the
	// claim — no cluster-wide List, so the cost does not grow with the number of claims.
	pod := newPod("p1", "default", "uid-1", corev1.PodRunning)
	other := newClaim(util.ClaimName("default", "other"), "other", "default", "uid-2", "fake")
	r, _ := newClaimReconciler(t, []client.Object{pod, other})

	reqs := r.claimsForPod(context.Background(), pod)
	if len(reqs) != 1 || reqs[0].Name != util.ClaimName("default", "p1") {
		t.Fatalf("expected only the derived claim name for pod p1, got %+v", reqs)
	}
}

var errListFailed = errTest("list failed")

type errTest string

func (e errTest) Error() string { return string(e) }

func hasFinalizer(nc *nebulav1alpha1.NodeClaim) bool {
	for _, f := range nc.Finalizers {
		if f == nebulav1alpha1.TerminateInstanceFinalizer {
			return true
		}
	}
	return false
}

// deleteClaim stamps a deletionTimestamp on an in-memory claim so it can be
// seeded into the fake client already on the deletion path. (The fake client
// only accepts a deletionTimestamp on objects that carry a finalizer.)
func deleteClaim(t *testing.T, nc *nebulav1alpha1.NodeClaim) {
	t.Helper()
	now := metav1.Now()
	nc.DeletionTimestamp = &now
}

// claimExists reports whether the named claim is still present.
func claimExists(t *testing.T, c client.Client, name string) bool {
	t.Helper()
	var nc nebulav1alpha1.NodeClaim
	err := c.Get(context.Background(), types.NamespacedName{Name: name}, &nc)
	if err == nil {
		return true
	}
	if apierrors.IsNotFound(err) {
		return false
	}
	t.Fatalf("get claim %s: %v", name, err)
	return false
}
