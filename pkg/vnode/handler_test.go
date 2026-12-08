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
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

// fakeProvider records lifecycle calls and returns canned results so each
// Handler branch can be driven deterministically.
type fakeProvider struct {
	mu          sync.Mutex
	provisionID string
	// provisionReserved is the reserved return: whether the provider committed
	// capacity, not merely accepted the request. It defaults to FALSE (the Modal-like
	// case), so a test that cares about the reserved path must opt in — the zero value
	// should not silently assert the stronger guarantee.
	provisionReserved bool
	// provisionURL/provisionToken are the connect credential Provision returns — the
	// one-shot value the handler must persist, since it can never be re-read.
	provisionURL    string
	provisionToken  string
	provisionErr    error
	provisionCnt    int
	lastReq         provider.ProvisionRequest
	lastPod         *corev1.Pod
	terminateCnt    int
	terminateID     string
	terminateRegion string
	terminateErr    error
	// list is what List returns, and what Get finds an instance in by its id.
	list    []provider.Instance
	listErr error
	getErr  error
	// getRegion is the region GetPod's adoption asked Get for.
	getRegion string
	// listHook runs inside List, before it answers, so a test can act in the window in
	// which the snapshot is already taken.
	listHook     func()
	capabilities provider.Capabilities
	// classifyScope is what ClassifyProvisionError returns for a failure; the zero
	// value (empty scope) means "not blocklistable". classifyAccel/classifyRegion
	// record what the handler passed in, so a test can assert it resolved them off the
	// Pod (the provider now owns the whole scope; the handler only supplies these).
	classifyScope  provider.BlockScope
	classifyAccel  string
	classifyRegion string
	// provisionBlocksUntilDeadline makes Provision consume its whole ctx budget before
	// returning successfully, the way a real backend that answers just under the
	// timeout does. It exists to prove the provision deadline does not leak into the
	// writes that follow.
	provisionBlocksUntilDeadline bool
	classifyErr                  error // the error last passed to ClassifyProvisionError
}

// fake lets a test helper reach the fakeProvider under a wrapper that embeds it.
func (f *fakeProvider) fake() *fakeProvider { return f }

func (f *fakeProvider) Name() string                        { return "fake" }
func (f *fakeProvider) Capabilities() provider.Capabilities { return f.capabilities }

func (f *fakeProvider) Provision(
	ctx context.Context, pod *corev1.Pod, req provider.ProvisionRequest,
) (provider.ProvisionResult, error) {
	if f.provisionBlocksUntilDeadline {
		<-ctx.Done() // burn the provision budget, then succeed anyway
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.provisionCnt++
	f.lastReq = req
	f.lastPod = pod
	if f.provisionErr != nil {
		return provider.ProvisionResult{}, f.provisionErr
	}
	return provider.ProvisionResult{
		InstanceID:   f.provisionID,
		Reserved:     f.provisionReserved,
		ConnectURL:   f.provisionURL,
		ConnectToken: f.provisionToken,
	}, nil
}

func (f *fakeProvider) Terminate(_ context.Context, id, region string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.terminateCnt++
	f.terminateID = id
	f.terminateRegion = region
	return f.terminateErr
}

func (f *fakeProvider) Get(_ context.Context, id, region string) (*provider.Instance, error) {
	f.getRegion = region
	if f.getErr != nil {
		return nil, f.getErr
	}
	for _, inst := range f.list {
		if inst.ID == id {
			return &inst, nil
		}
	}
	return nil, nil
}
func (f *fakeProvider) List(context.Context) ([]provider.Instance, error) {
	list, err := f.list, f.listErr
	if f.listHook != nil {
		f.listHook()
	}
	return list, err
}
func (f *fakeProvider) FindByClaim(_ context.Context, claim, _ string) (*provider.Instance, error) {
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
func (f *fakeProvider) MapAccelerator(c string, _ int32) ([]string, bool)      { return []string{c}, true }
func (f *fakeProvider) ResolveRegions(declared, _ []string) []string           { return declared }

// denyAll is the scope a provider-wide failure (auth) classifies to.
var denyAll = provider.BlockScope{Deny: provider.DenyAll}

func (f *fakeProvider) ClassifyProvisionError(err error, accel, region string) provider.BlockScope {
	f.classifyErr = err
	f.classifyAccel = accel
	f.classifyRegion = region
	return f.classifyScope
}

// recordingBlocklist captures Record calls so a test can assert what the handler
// blocklisted on a Provision failure.
type recordingBlocklist struct {
	prov  string
	scope provider.BlockScope
	ttl   time.Duration
	calls int
}

func (b *recordingBlocklist) Record(prov string, scope provider.BlockScope, ttl time.Duration) {
	b.prov = prov
	b.scope = scope
	b.ttl = ttl
	b.calls++
}

// testPoolName is the pool every testPod is placed against. Provisioning resolves the
// pool by this label, so a Pod without it cannot be provisioned at all (see poolFor).
const testPoolName = "pool-a"

// testPodUID is the UID every testPod carries, and the one the NodeClaim openCluster serves
// records. The two must agree: claimFor refuses a claim naming a different Pod incarnation,
// so a fake that ignored the UID would pass what the real reader rejects.
const testPodUID = "uid-1"

func testPod(ns, name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns, Name: name, UID: testPodUID,
			Labels: map[string]string{nebulav1alpha1.PoolLabel: testPoolName},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "img"}}},
	}
}

// testClaim is the claim placement writes for pod, for a test that provisions without a
// fakeCluster to serve one.
func testClaim(pod *corev1.Pod) *nebulav1alpha1.NodeClaim {
	return &nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: util.ClaimName(pod.Namespace, pod.Name)},
		Spec: nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{
			Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID),
		}},
	}
}

// fakeCluster stands in for the manager's cache of the two objects a provision is derived
// from, so a test can pin what the handler is supposed to find there — and count that it
// looked, instead of reading a copy off the Pod.
type fakeCluster struct {
	pools map[string]*nebulav1alpha1.NodePool
	// claim is served under whatever name is asked for, since the name is derived from the
	// Pod and every test Pod is placed the same way. Nil serves NotFound. A claim once
	// patched is served as patched instead, so an adoption reads what Provision wrote.
	claim  *nebulav1alpha1.NodeClaim
	stored map[string]*nebulav1alpha1.NodeClaim

	err        error // when set, every read fails with it
	calls      int   // pool reads
	claimCalls int

	// patched records every PatchClaimStatus, in order.
	patchMu   sync.Mutex
	patched   []*nebulav1alpha1.NodeClaim
	patchErr  error
	patchHook func()
	// patchCtxErr is the ctx error the last successful patch ran under.
	patchCtxErr error
}

func (f *fakeCluster) PatchClaimStatus(ctx context.Context, nc, _ *nebulav1alpha1.NodeClaim) error {
	if f.patchHook != nil {
		f.patchHook()
	}
	if f.patchErr != nil {
		return f.patchErr
	}
	f.patchMu.Lock()
	defer f.patchMu.Unlock()
	f.patched = append(f.patched, nc.DeepCopy())
	f.patchCtxErr = ctx.Err()
	if f.stored == nil {
		f.stored = map[string]*nebulav1alpha1.NodeClaim{}
	}
	f.stored[nc.Name] = nc.DeepCopy()
	return nil
}

func (f *fakeCluster) Pool(_ context.Context, name string) (*nebulav1alpha1.NodePool, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	pool, ok := f.pools[name]
	if !ok {
		return nil, apierrors.NewNotFound(
			schema.GroupResource{Group: nebulav1alpha1.GroupVersion.Group, Resource: "nodepools"}, name)
	}
	return pool, nil
}

func (f *fakeCluster) Claim(_ context.Context, name string) (*nebulav1alpha1.NodeClaim, error) {
	f.claimCalls++
	if f.err != nil {
		return nil, f.err
	}
	f.patchMu.Lock()
	stored := f.stored[name]
	f.patchMu.Unlock()
	if stored != nil {
		return stored.DeepCopy(), nil
	}
	if f.claim == nil {
		return nil, apierrors.NewNotFound(
			schema.GroupResource{Group: nebulav1alpha1.GroupVersion.Group, Resource: "nodeclaims"}, name)
	}
	claim := f.claim.DeepCopy()
	claim.Name = name
	return claim, nil
}

// clusterWithEgress serves testPoolName with the given policy; nil is an unrestricted pool,
// which is what a pool that never set spec.egress means. The claim it serves records no
// placement, the common case for a provider that has one tier and one region.
func clusterWithEgress(egress *nebulav1alpha1.EgressPolicy) *fakeCluster {
	return &fakeCluster{
		pools: map[string]*nebulav1alpha1.NodePool{
			testPoolName: {
				ObjectMeta: metav1.ObjectMeta{Name: testPoolName},
				Spec:       nebulav1alpha1.NodePoolSpec{Egress: egress},
			},
		},
		// Created now, so after any handler's zero startedAt: made in this process.
		claim: &nebulav1alpha1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.Now()},
			Spec: nebulav1alpha1.NodeClaimSpec{
				PodRef: nebulav1alpha1.PodReference{UID: testPodUID},
			},
		},
	}
}

// openCluster is the default for the many tests that provision without caring about the
// pool's policy or where placement landed.
func openCluster() *fakeCluster { return clusterWithEgress(nil) }

// clusterWithTTL serves testPoolName with an explicit failover TTL, for the blocklist tests:
// the TTL is pool policy, read when a block is recorded.
func clusterWithTTL(ttl time.Duration) *fakeCluster {
	c := openCluster()
	c.pools[testPoolName].Spec.Failover = &nebulav1alpha1.FailoverPolicy{
		BlocklistTTL: metav1.Duration{Duration: ttl},
	}
	return c
}

// clusterWithPlacement serves a claim recording the decision placement made, which is where
// the tier and region a provision runs under come from.
func clusterWithPlacement(tier nebulav1alpha1.CapacityType, region string) *fakeCluster {
	c := openCluster()
	c.claim.Spec.CapacityType = tier
	c.claim.Spec.Region = region
	return c
}

// recordedClaim makes c serve a claim for namespace/name that records id, what a restarted
// process finds and nothing else.
func recordedClaim(c *fakeCluster, namespace, name, id string) *fakeCluster {
	c.claim.Spec.PodRef.Namespace, c.claim.Spec.PodRef.Name = namespace, name
	c.claim.Status.InstanceID = id
	return c
}

// provisionClaim runs Provision as the Provisioner does, on the claim the handler's
// fakeCluster serves for pod.
func provisionClaim(h *Handler, pod *corev1.Pod) (*nebulav1alpha1.NodeClaim, error) {
	nc, err := h.cluster.(*fakeCluster).Claim(context.Background(), util.ClaimName(pod.Namespace, pod.Name))
	if err != nil {
		return nil, err
	}
	nc.Spec.PodRef.Namespace, nc.Spec.PodRef.Name = pod.Namespace, pod.Name
	return nc, h.Provision(context.Background(), pod, nc)
}

// provisionAndAdopt starts a Pod's life as it now starts: Provision while it is gated, then
// virtual-kubelet's GetPod and UpdatePod once it is bound. The fake provider lists the
// instance from then on, as a real one would.
func provisionAndAdopt(t *testing.T, h *Handler, pod *corev1.Pod) {
	t.Helper()
	if _, err := provisionClaim(h, pod); err != nil && !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("Provision: %v", err)
	}
	fp := h.prov.(interface{ fake() *fakeProvider }).fake()
	state := provider.InstanceProvisioning
	if fp.provisionReserved {
		state = provider.InstancePending
	}
	fp.list = append(fp.list, provider.Instance{
		ID: fp.provisionID, ClaimName: util.ClaimName(pod.Namespace, pod.Name), State: state,
	})
	if _, err := h.GetPod(context.Background(), pod.Namespace, pod.Name); err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	// The adopted Pod is a stub; UpdatePod is how virtual-kubelet hands over the real one.
	if err := h.UpdatePod(context.Background(), pod); err != nil {
		t.Fatalf("UpdatePod: %v", err)
	}
}

// TestProvision_ReadsPlacementFromClaim pins where the tier and region come FROM. Unlike the
// egress policy they cannot be recomputed from the pool — the pool declares an ordered
// fallback list, and which candidate won depends on the blocklist as it stood when placement
// ran — so the decision has to be CARRIED. It rides the NodeClaim, not the Pod: the claim is
// cluster-scoped and controller-written, while the Pod is patchable by its owner, where a
// patched tier bills the cluster owner OnDemand rates for a pool pinned to Spot and a patched
// region provisions outside a residency boundary.
func TestProvision_ReadsPlacementFromClaim(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
	h := NewHandler(fp, nil, nil, clusterWithPlacement(nebulav1alpha1.CapacitySpot, "us-east-1"))

	pod := testPod("default", "p1")
	// Exactly what such a patch would look like, in the keys this used to read. Spelled out
	// rather than referenced: the constants are gone, and nothing may resurrect them.
	pod.Annotations = map[string]string{
		"nebula.inftyai.com/capacity-type": string(nebulav1alpha1.CapacityOnDemand),
		"nebula.inftyai.com/region":        "eu-central-1",
	}

	if _, err := provisionClaim(h, pod); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if fp.provisionCnt != 1 || fp.lastReq.ClaimName != "default-p1" {
		t.Fatalf("provisions = %d for claim %q, want 1 for default-p1", fp.provisionCnt, fp.lastReq.ClaimName)
	}
	if fp.lastReq.CapacityType != nebulav1alpha1.CapacitySpot {
		t.Errorf("req.CapacityType = %q, want Spot from the claim", fp.lastReq.CapacityType)
	}
	if fp.lastReq.Region != "us-east-1" {
		t.Errorf("req.Region = %q, want us-east-1 from the claim", fp.lastReq.Region)
	}
}

// TestProvision_ReadsEgressPolicyFromPool pins where the policy comes FROM. It reverses the
// earlier decision to reconstruct it from the Pod's annotations: they are writable by anyone
// with patch on the Pod, so the object being contained was deciding its own containment.
func TestProvision_ReadsEgressPolicyFromPool(t *testing.T) {
	for _, tc := range []struct {
		name        string
		pool        *nebulav1alpha1.EgressPolicy
		wantMode    nebulav1alpha1.EgressMode
		wantTargets []string
	}{{
		// A pool that never set spec.egress, which is the common case.
		name:     "unset is Open",
		pool:     nil,
		wantMode: nebulav1alpha1.EgressOpen,
	}, {
		name:     "blocked needs no targets",
		pool:     &nebulav1alpha1.EgressPolicy{Mode: nebulav1alpha1.EgressBlocked},
		wantMode: nebulav1alpha1.EgressBlocked,
	}, {
		name: "allowlist targets reach the provider verbatim",
		pool: &nebulav1alpha1.EgressPolicy{
			Mode:    nebulav1alpha1.EgressAllowlist,
			Targets: []string{"10.0.0.0/8", "*.huggingface.co"},
		},
		wantMode:    nebulav1alpha1.EgressAllowlist,
		wantTargets: []string{"10.0.0.0/8", "*.huggingface.co"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
			pools := clusterWithEgress(tc.pool)
			h := NewHandler(fp, nil, nil, pools)

			if _, err := provisionClaim(h, testPod("default", "p1")); err != nil {
				t.Fatalf("Provision: %v", err)
			}
			if pools.calls != 1 {
				t.Errorf("pool reads = %d, want 1; the policy must be read from the pool", pools.calls)
			}
			if got := fp.lastReq.Egress.ModeOrOpen(); got != tc.wantMode {
				t.Errorf("req.Egress mode = %q, want %q", got, tc.wantMode)
			}
			if got := fp.lastReq.Egress.GetTargets(); !slices.Equal(got, tc.wantTargets) {
				t.Errorf("req.Egress targets = %v, want %v", got, tc.wantTargets)
			}
		})
	}
}

// The error class is the caller's whole decision: a refusal names a scope another candidate
// may not share, so placement moves on; a failure names none, so the Pod fails. Neither
// writes the claim, since nothing was created.
func TestProvision_ErrorClasses(t *testing.T) {
	provErr := errors.New("no capacity")
	for _, tc := range []struct {
		name       string
		scope      provider.BlockScope
		blocklist  bool
		want       error
		wantBlocks int
	}{
		{name: "refused", scope: denyAll, blocklist: true, want: ErrRefused, wantBlocks: 1},
		{name: "refused with no blocklist wired", scope: denyAll, want: ErrRefused},
		// The zero scope is what a real adapter returns for a transport error (see
		// provider.ClassifyError): nothing may be blocked against a candidate that never
		// misbehaved, and no wildcard block may exclude the whole provider.
		{name: "unattributable", blocklist: true, want: ErrProvisionFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionErr: provErr, classifyScope: tc.scope}
			bl := &recordingBlocklist{}
			var blocklist Blocklister
			if tc.blocklist {
				blocklist = bl
			}
			cluster := openCluster()
			h := NewHandler(fp, nil, blocklist, cluster)

			_, err := provisionClaim(h, testPod("default", "p1"))
			if !errors.Is(err, tc.want) || !errors.Is(err, provErr) {
				t.Fatalf("err = %v, want %v wrapping the provider's error", err, tc.want)
			}
			if bl.calls != tc.wantBlocks {
				t.Errorf("Record calls = %d, want %d", bl.calls, tc.wantBlocks)
			}
			if len(cluster.patched) != 0 {
				t.Errorf("claim writes = %d, want 0 after a failed Provision", len(cluster.patched))
			}
		})
	}
}

// Reserved records the id and Allocated in one write. Unreserved records the id alone and says
// so, since the instance must be reclaimable either way but nothing is allocated yet.
func TestProvision_RecordsTheInstanceOnItsClaim(t *testing.T) {
	for _, reserved := range []bool{true, false} {
		fp := &fakeProvider{provisionID: "inst-1", provisionReserved: reserved}
		cluster := openCluster()
		h := NewHandler(fp, nil, nil, cluster)

		nc, err := provisionClaim(h, testPod("default", "p1"))
		if reserved && err != nil || !reserved && !errors.Is(err, ErrNotAllocated) {
			t.Fatalf("reserved=%v: err = %v", reserved, err)
		}
		if len(cluster.patched) != 1 {
			t.Fatalf("reserved=%v: %d claim writes, want 1", reserved, len(cluster.patched))
		}
		want := nebulav1alpha1.NodeClaimPhase("")
		if reserved {
			want = nebulav1alpha1.NodeClaimAllocated
		}
		if got := cluster.patched[0].Status; got.InstanceID != "inst-1" || got.Phase != want {
			t.Fatalf("reserved=%v: claim recorded id %q phase %q, want inst-1 %q", reserved, got.InstanceID, got.Phase, want)
		}
		if nc.Status.InstanceID != "inst-1" {
			t.Fatalf("reserved=%v: the caller's claim carries id %q, want the write applied to it",
				reserved, nc.Status.InstanceID)
		}
	}
}

// The id is what makes the instance reachable for teardown, so Provision decides nothing until
// it is written: a failed write is a retry, which Provision's idempotency makes safe. A claim
// already gone is the exception, since no retry or teardown will ever name the instance again.
func TestProvision_AFailedClaimWriteIsARetry(t *testing.T) {
	gone := apierrors.NewNotFound(
		schema.GroupResource{Group: nebulav1alpha1.GroupVersion.Group, Resource: "nodeclaims"}, "default-p1")
	for _, tc := range []struct {
		name          string
		patchErr      error
		wantTerminate int
	}{
		{name: "conflict", patchErr: errors.New("conflict")},
		{name: "claim deleted meanwhile", patchErr: gone, wantTerminate: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
			cluster := clusterWithPlacement(nebulav1alpha1.CapacitySpot, "eu-west-1")
			cluster.patchErr = tc.patchErr
			h := NewHandler(fp, nil, nil, cluster)

			_, err := provisionClaim(h, testPod("default", "p1"))
			if !errors.Is(err, tc.patchErr) {
				t.Fatalf("err = %v, want the claim write's error", err)
			}
			for _, class := range []error{ErrRefused, ErrProvisionFailed, ErrNotAllocated} {
				if errors.Is(err, class) {
					t.Fatalf("err = %v reads as %v; a failed write decided nothing", err, class)
				}
			}
			if fp.terminateCnt != tc.wantTerminate {
				t.Fatalf("terminations = %d, want %d", fp.terminateCnt, tc.wantTerminate)
			}
			if tc.wantTerminate > 0 && (fp.terminateID != "inst-1" || fp.terminateRegion != "eu-west-1") {
				t.Fatalf("terminated %q in %q, want inst-1 in the claim's eu-west-1", fp.terminateID, fp.terminateRegion)
			}
		})
	}
}

// An id is never replaced (see recordInstance), so a claim already naming another instance is
// not this attempt's success: the id the provider returned is recorded nowhere.
func TestProvision_ClaimRecordingAnotherInstanceIsAnError(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-new", provisionReserved: true}
	cluster := openCluster()
	cluster.claim.Status.InstanceID = "inst-old"
	h := NewHandler(fp, nil, nil, cluster)

	_, err := provisionClaim(h, testPod("default", "p1"))
	if err == nil || errors.Is(err, ErrNotAllocated) {
		t.Fatalf("err = %v, want a plain error", err)
	}
	if len(cluster.patched) != 0 {
		t.Fatalf("patched %+v over the recorded instance", cluster.patched[0].Status)
	}
}

// Provision runs while the Pod is gated and not yet this node's, so it must not report a Pod
// status (virtual-kubelet would write it), nor track the Pod: GetPod adopts it once bound.
func TestProvision_EmitsNoPodStatus(t *testing.T) {
	for _, provErr := range []error{nil, errors.New("no capacity")} {
		fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true, provisionErr: provErr, classifyScope: denyAll}
		h := NewHandler(fp, nil, &recordingBlocklist{}, openCluster())
		var emitted atomic.Int32
		h.NotifyPods(context.Background(), func(*corev1.Pod) { emitted.Add(1) })

		pod := testPod("default", "p1")
		_, _ = provisionClaim(h, pod)
		if n := emitted.Load(); n != 0 {
			t.Errorf("provisionErr=%v: emitted %d statuses, want none", provErr, n)
		}
		if pod.Status.Phase != "" || pod.Status.Reason != "" {
			t.Errorf("provisionErr=%v: the Pod was stamped %s/%s", provErr, pod.Status.Phase, pod.Status.Reason)
		}
		if h.Tracks("default", "p1") {
			t.Errorf("provisionErr=%v: a gated Pod is tracked", provErr)
		}
	}
}

// A create-time address is recorded on the claim with the instance, in the same write: no
// later call returns it. GetPod then puts it on the Pod.
func TestProvision_RecordsTheCreateTimeAddressOnTheClaim(t *testing.T) {
	const url = "https://sb-1.modal.host"
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true, provisionURL: url}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	pod := testPod("default", "p1")

	if _, err := provisionClaim(h, pod); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	nc, _ := cluster.Claim(context.Background(), "default-p1")
	if nc.Status.InstanceID != "inst-1" || nc.Status.Endpoint != url {
		t.Fatalf("claim records %q at %q, want inst-1 at %q", nc.Status.InstanceID, nc.Status.Endpoint, url)
	}

	// Modal reports no address on Get, so the adopted Pod's can only come from the claim.
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstancePending}}
	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if ep := got.Annotations[nebulav1alpha1.EndpointAnnotation]; ep != url {
		t.Fatalf("adopted endpoint = %q, want the claim's %q", ep, url)
	}
}

// A re-ask answered with an instance other than the recorded one: the new one is terminated
// at once, since nothing records it, and its credential is never stored.
func TestProvision_DuplicateInstanceIsDroppedAndTheAttemptLost(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)
	fp := &fakeProvider{provisionID: "inst-B", provisionReserved: true,
		provisionURL: "https://sb-b.modal.host", provisionToken: "tok-b"}
	cluster := recordedClaim(openCluster(), "default", "p1", "inst-A")
	h := NewHandler(fp, client, nil, cluster)

	if _, err := provisionClaim(h, pod); !errors.Is(err, ErrInstanceLost) {
		t.Fatalf("Provision = %v, want ErrInstanceLost", err)
	}
	if fp.terminateID != "inst-B" {
		t.Fatalf("terminated %q, want the duplicate inst-B", fp.terminateID)
	}
	if nc, _ := cluster.Claim(context.Background(), "default-p1"); nc.Status.InstanceID != "inst-A" {
		t.Fatalf("claim records %q, want inst-A left for its teardown", nc.Status.InstanceID)
	}
	if connectSecret(t, client, "default", "p1") != nil {
		t.Fatal("the duplicate's credential was stored")
	}
}

func TestProvision_ProvisionFailureRecordsBlock(t *testing.T) {
	scope := provider.BlockScope{
		Deny:         provider.DenyCandidate,
		Accelerator:  "H100",
		CapacityType: nebulav1alpha1.CapacitySpot,
		Region:       "us-east-1",
	}
	fp := &fakeProvider{provisionErr: errors.New("no capacity"), classifyScope: scope}
	bl := &recordingBlocklist{}
	// A non-default TTL on the POOL, so this asserts the pool's policy is honored rather
	// than that it happens to equal defaultBlocklistTTL.
	h := NewHandler(fp, nil, bl, clusterWithTTL(7*time.Minute))
	h.jitterFn = func() time.Duration { return 0 } // pin jitter so the base TTL is asserted exactly

	pod := withGPU(testPod("default", "p1"), "H100")

	if _, err := provisionClaim(h, pod); !errors.Is(err, ErrRefused) {
		t.Fatalf("Provision: %v, want ErrRefused", err)
	}
	if bl.calls != 1 {
		t.Fatalf("expected exactly one Record call, got %d", bl.calls)
	}
	// The handler must resolve the accelerator POOL identity (type:count) off the Pod
	// and hand it to the provider (which owns scope assembly), not mutate the returned
	// scope itself. The Pod labels H100 with no explicit count, so the pool is "H100:1".
	if fp.classifyAccel != "H100:1" {
		t.Fatalf("handler passed accelerator %q to ClassifyProvisionError, want H100:1", fp.classifyAccel)
	}
	if bl.prov != "fake" {
		t.Fatalf("recorded provider = %q, want fake", bl.prov)
	}
	if bl.scope != scope {
		t.Fatalf("recorded scope = %+v, want %+v", bl.scope, scope)
	}
	// TTL comes from the pool's FailoverPolicy, read at the moment the block is recorded.
	if bl.ttl != 7*time.Minute {
		t.Fatalf("recorded ttl = %v, want 7m from the pool", bl.ttl)
	}
}

// TestProvision_BlocklistTTLFallsBackToDefault covers the two ways a READABLE pool can fail
// to supply a usable TTL. An unreadable pool is not among them: poolFor fails closed before
// Provision is ever called, so there is no failure to blocklist — which is why the fallback
// is a pure function of the pool rather than a second read that would have to decide.
func TestProvision_BlocklistTTLFallsBackToDefault(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster *fakeCluster
	}{{
		name:    "pool sets no failover policy",
		cluster: openCluster(),
	}, {
		// Zero would install a PERMANENT block, so it has to read as "unset".
		name:    "pool sets a zero TTL",
		cluster: clusterWithTTL(0),
	}} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionErr: errors.New("no capacity"), classifyScope: denyAll}
			bl := &recordingBlocklist{}
			h := NewHandler(fp, nil, bl, tc.cluster)
			h.jitterFn = func() time.Duration { return 0 } // pin jitter so the base default is exact

			if _, err := provisionClaim(h, testPod("default", "p1")); err == nil {
				t.Fatal("expected Provision to return the provision error")
			}
			if bl.calls != 1 {
				t.Fatalf("expected the block to be recorded anyway, got %d Record calls", bl.calls)
			}
			if bl.ttl != defaultBlocklistTTL {
				t.Fatalf("recorded ttl = %v, want default %v", bl.ttl, defaultBlocklistTTL)
			}
		})
	}
}

// The recorded TTL is the base (the pool's, or the default) PLUS the handler's jitter, so
// Pods failing for one scope do not re-probe the freed candidate in lockstep.
func TestProvision_BlocklistTTLAddsJitter(t *testing.T) {
	fp := &fakeProvider{provisionErr: errors.New("no capacity"), classifyScope: denyAll}
	bl := &recordingBlocklist{}
	h := NewHandler(fp, nil, bl, clusterWithTTL(30*time.Second))
	h.jitterFn = func() time.Duration { return 20 * time.Second } // deterministic jitter

	if _, err := provisionClaim(h, testPod("default", "p1")); err == nil {
		t.Fatal("expected Provision to return the provision error")
	}
	if want := 30*time.Second + 20*time.Second; bl.ttl != want {
		t.Fatalf("recorded ttl = %v, want base+jitter %v", bl.ttl, want)
	}
}

// The region a failure is BLOCKLISTED under comes from the claim for a sharper reason: the
// blocklist is one process-wide map shared by every tenant, so a Pod-borne region would let
// whoever can patch a Pod fence a region off for everybody by failing a provision once.
func TestProvision_BlocklistRegionComesFromTheClaim(t *testing.T) {
	fp := &fakeProvider{
		provisionErr:  errors.New("no capacity"),
		classifyScope: provider.BlockScope{Deny: provider.DenyAll},
	}
	bl := &recordingBlocklist{}
	h := NewHandler(fp, nil, bl, clusterWithPlacement(nebulav1alpha1.CapacitySpot, "us-east-1"))

	pod := testPod("default", "p1")
	pod.Annotations = map[string]string{"nebula.inftyai.com/region": "eu-central-1"}

	if _, err := provisionClaim(h, pod); err == nil {
		t.Fatal("expected Provision to return the provision error")
	}
	if bl.calls != 1 {
		t.Fatalf("Record calls = %d, want 1", bl.calls)
	}
	if fp.classifyRegion != "us-east-1" {
		t.Errorf("classified region = %q, want us-east-1 from the claim", fp.classifyRegion)
	}
}

// TestProvision_FailsClosedWithoutItsInputs covers every input that can fail to resolve before
// the provider is asked. None may fall back to a default: the pool IS the policy, so
// provisioning without it means provisioning on terms nobody chose. Each is a plain error, a
// retry: nothing was decided, and a block over OUR failure to read would exclude serviceable
// capacity for every tenant sharing the blocklist.
func TestProvision_FailsClosedWithoutItsInputs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster func() Cluster
		pod     func() *corev1.Pod
	}{{
		// A Pod that never went through placement: a scheduling gate can be removed by
		// anyone who can patch the Pod, so reaching a virtual node proves nothing.
		name:    "no pool label",
		cluster: func() Cluster { return openCluster() },
		pod: func() *corev1.Pod {
			pod := testPod("default", "p1")
			delete(pod.Labels, nebulav1alpha1.PoolLabel)
			return pod
		},
	}, {
		name:    "pool does not exist",
		cluster: func() Cluster { return &fakeCluster{} },
		pod:     func() *corev1.Pod { return testPod("default", "p1") },
	}, {
		name:    "pool unreadable",
		cluster: func() Cluster { return &fakeCluster{err: errors.New("cache not synced")} },
		pod:     func() *corev1.Pod { return testPod("default", "p1") },
	}, {
		name:    "no reader wired",
		cluster: func() Cluster { return nil },
		pod:     func() *corev1.Pod { return testPod("default", "p1") },
	}, {
		// Left unresolved, the reference would be silently dropped (see literalEnv).
		name:    "env still refers to its source",
		cluster: func() Cluster { return openCluster() },
		pod: func() *corev1.Pod {
			pod := testPod("default", "p1")
			pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "S", ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{Key: "k"}}}}
			return pod
		},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionID: "inst-1", provisionErr: errors.New("no capacity"), classifyScope: denyAll}
			bl := &recordingBlocklist{}
			h := NewHandler(fp, nil, bl, tc.cluster())
			pod := tc.pod()

			err := h.Provision(context.Background(), pod, testClaim(pod))
			if err == nil || errors.Is(err, ErrRefused) || errors.Is(err, ErrProvisionFailed) {
				t.Fatalf("err = %v, want a plain error, a retry", err)
			}
			if fp.provisionCnt != 0 {
				t.Errorf("provision calls = %d, want 0; nothing may be requested", fp.provisionCnt)
			}
			if bl.calls != 0 {
				t.Errorf("Record calls = %d, want 0", bl.calls)
			}
		})
	}
}

// CreatePod is reached only when GetPod found nothing to adopt, and a bound Pod cannot go back
// to placement, so it fails without provisioning. Stored, so virtual-kubelet does not call
// CreatePod again, and emitted, since the terminal status is what the owner replaces it on.
func TestCreatePod_FailsThePod(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	var mu sync.Mutex
	var emitted []corev1.PodPhase
	h.NotifyPods(context.Background(), func(p *corev1.Pod) {
		mu.Lock()
		emitted = append(emitted, p.Status.Phase)
		mu.Unlock()
	})

	pod := testPod("default", "p1")
	if err := h.CreatePod(context.Background(), pod); err == nil {
		t.Fatal("CreatePod returned nil for a Pod with no instance")
	}
	if fp.provisionCnt != 0 {
		t.Fatalf("provision calls = %d; CreatePod must never provision", fp.provisionCnt)
	}
	if pod.Status.Phase != corev1.PodFailed || pod.Status.Reason != reasonProvisionFailed {
		t.Fatalf("status = %s/%s, want %s/%s", pod.Status.Phase, pod.Status.Reason, corev1.PodFailed, reasonProvisionFailed)
	}
	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil || got.Status.Phase != corev1.PodFailed {
		t.Fatalf("GetPod = %v, %v; want the failed Pod tracked", got, err)
	}
	if id := h.tracked[key("default", "p1")].instance; id != "" {
		t.Fatalf("tracked with instance %q, want none", id)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(emitted, []corev1.PodPhase{corev1.PodFailed}) {
		t.Fatalf("emitted %v, want [Failed]", emitted)
	}
}

// The production jitter draw stays within [0, blocklistJitter) — never negative
// (which would shorten the block below its base) and never at/over the bound.
func TestProductionJitterInRange(t *testing.T) {
	h := NewHandler(&fakeProvider{}, nil, nil, openCluster())
	for i := 0; i < 1000; i++ {
		j := h.jitterFn()
		if j < 0 || j >= blocklistJitter {
			t.Fatalf("jitter %v out of [0, %v)", j, blocklistJitter)
		}
	}
}

func TestDeletePod_TerminatesAndUntracks(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	pod := testPod("default", "p1")
	provisionAndAdopt(t, h, pod)

	if err := h.DeletePod(context.Background(), pod); err != nil {
		t.Fatalf("DeletePod: %v", err)
	}
	if fp.terminateCnt != 1 {
		t.Fatalf("expected 1 terminate, got %d", fp.terminateCnt)
	}
	if fp.terminateID != "inst-1" {
		t.Fatalf("expected terminate of recorded instance id, got %q", fp.terminateID)
	}
	if h.Tracks("default", "p1") {
		t.Fatal("still tracked after delete")
	}
}

func TestDeletePod_Idempotent(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	pod := testPod("default", "p1")
	provisionAndAdopt(t, h, pod)

	_ = h.DeletePod(context.Background(), pod)
	// A second DeletePod (VK may call more than once) must not error; Terminate is
	// idempotent and there is no longer a tracked instance id.
	if err := h.DeletePod(context.Background(), pod); err != nil {
		t.Fatalf("second DeletePod: %v", err)
	}
}

// Teardown must name the region the instance was provisioned in: on a region-partitioned
// provider the id alone does not say which endpoint owns the instance. For a pod this
// process provisioned, that comes from the tracked placement — no re-read of the claim,
// which by then may already be deleted (the claim controller races the Pod's deletion).
func TestDeletePod_TerminatesInTheProvisionedRegion(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := clusterWithPlacement(nebulav1alpha1.CapacitySpot, "eu-west-1")
	h := NewHandler(fp, nil, nil, cluster)
	pod := testPod("default", "p1")
	provisionAndAdopt(t, h, pod)

	reads := cluster.claimCalls
	if err := h.DeletePod(context.Background(), pod); err != nil {
		t.Fatalf("DeletePod: %v", err)
	}
	if fp.terminateRegion != "eu-west-1" {
		t.Fatalf("terminate region = %q, want eu-west-1", fp.terminateRegion)
	}
	if cluster.claimCalls != reads {
		t.Fatalf("claim reads = %d, want %d (the tracked region is enough)", cluster.claimCalls, reads)
	}
}

// A pod re-adopted after a restart lost the tracked region with the process, so teardown
// reads it back off the NodeClaim — the durable record. Without it the provider would have
// to search for the instance, which can silently miss (see provider.Terminate).
func TestDeletePod_ReAdoptedPodReadsRegionFromClaim(t *testing.T) {
	fp := &fakeProvider{list: []provider.Instance{{
		ID: "inst-9", ClaimName: "default-p1", State: provider.InstanceRunning,
	}}}
	cluster := recordedClaim(clusterWithPlacement(nebulav1alpha1.CapacitySpot, "ap-south-1"), "default", "p1", "inst-9")
	h := NewHandler(fp, nil, nil, cluster)
	pod := testPod("default", "p1")

	// Cold map: GetPod adopts the claim's instance, with no placement to inherit.
	if _, err := h.GetPod(context.Background(), "default", "p1"); err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if err := h.DeletePod(context.Background(), pod); err != nil {
		t.Fatalf("DeletePod: %v", err)
	}
	if fp.terminateID != "inst-9" {
		t.Fatalf("terminate id = %q, want inst-9", fp.terminateID)
	}
	if fp.terminateRegion != "ap-south-1" {
		t.Fatalf("terminate region = %q, want ap-south-1 (read from the claim)", fp.terminateRegion)
	}
}

func TestReconcileOnce_ReportsRunning(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	// Capture notifications.
	var mu sync.Mutex
	var notified []*corev1.Pod
	h.NotifyPods(context.Background(), func(p *corev1.Pod) {
		mu.Lock()
		notified = append(notified, p)
		mu.Unlock()
	})

	// Provider now reports the instance running under the derived claim name.
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: "5.6.7.8",
	}}
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodRunning {
		t.Fatalf("expected Running after poll, got %q", got.Status.Phase)
	}
	if got.Status.PodIP != "5.6.7.8" {
		t.Fatalf("expected endpoint set as PodIP, got %q", got.Status.PodIP)
	}

	if got.Annotations[nebulav1alpha1.EndpointAnnotation] != "5.6.7.8" {
		t.Fatalf("expected endpoint annotation set, got %q", got.Annotations[nebulav1alpha1.EndpointAnnotation])
	}

	mu.Lock()
	defer mu.Unlock()
	if len(notified) == 0 {
		t.Fatal("expected a status notification on the running transition")
	}
}

func TestReconcileOnce_LeavesATerminalPodTerminal(t *testing.T) {
	// CreatePod failed this Pod for want of an instance. One may still turn up under its claim
	// name (Modal's mint runs after the sandbox exists, so a failed Provision can leave one), and
	// the poll loop matches by claim: walking the Pod back out of Failed would make it Running
	// with no instance id, a workload logs and exec both refuse.
	fp := &fakeProvider{}
	h := NewHandler(fp, nil, nil, openCluster())

	if err := h.CreatePod(context.Background(), testPod("default", "p1")); err == nil {
		t.Fatal("expected CreatePod to fail the Pod")
	}
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: "5.6.7.8",
	}}
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodFailed {
		t.Fatalf("phase = %q, want Failed to survive the poll tick", got.Status.Phase)
	}
	if got.Annotations[nebulav1alpha1.InstanceIDAnnotation] != "" {
		t.Fatalf("instance id = %q, want none: the poll loop never records one",
			got.Annotations[nebulav1alpha1.InstanceIDAnnotation])
	}
}

func TestReconcileOnce_LeavesADeletingPodAlone(t *testing.T) {
	// A pod whose deletion is in flight is on its way to terminal by our own hand, so the
	// instance's live state is no longer news: reporting Ready=True again would re-promote a
	// workload that is being torn down.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	pod := testPod("default", "p1")
	provisionAndAdopt(t, h, pod)

	// VK delivers the deletion through UpdatePod before it calls DeletePod.
	deleting := pod.DeepCopy()
	deleting.DeletionTimestamp = ptrNow(metav1.Now())
	if err := h.UpdatePod(context.Background(), deleting); err != nil {
		t.Fatalf("UpdatePod: %v", err)
	}

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: "5.6.7.8",
	}}
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase == corev1.PodRunning {
		t.Fatal("a deleting pod was promoted to Running by the poll loop")
	}
}

func TestReconcileOnce_DNSEndpointNotWrittenToPodIP(t *testing.T) {
	// AWS reports a public DNS name as the endpoint. PodIP is validated by the API
	// server as a literal IP, so a DNS name there fails the whole status write; it
	// must be left empty. The reachable address is surfaced on the annotation
	// instead, which accepts any form.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	const dns = "ec2-54-161-33-206.compute-1.amazonaws.com"
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: dns,
	}}
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodRunning {
		t.Fatalf("expected Running, got %q", got.Status.Phase)
	}
	if got.Status.PodIP != "" {
		t.Fatalf("a DNS endpoint must not be written to PodIP, got %q", got.Status.PodIP)
	}
	if got.Annotations[nebulav1alpha1.EndpointAnnotation] != dns {
		t.Fatalf("expected DNS endpoint on the annotation, got %q", got.Annotations[nebulav1alpha1.EndpointAnnotation])
	}
}

func TestNotify_PersistsEndpointAnnotationOnce(t *testing.T) {
	// The endpoint must reach the API-server Pod metadata (VK writes only status),
	// so the notify wrapper issues a metadata patch. It must fire when the endpoint
	// first appears and then dedup: a steady Running pod re-emitted every tick must
	// not re-patch.
	const dns = "ec2-54-161-33-206.compute-1.amazonaws.com"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var patches int
	client.PrependReactor("patch", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		return false, nil, nil // fall through to the tracker so the object updates
	})

	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, client, nil, openCluster())
	provisionAndAdopt(t, h, pod)
	// Register the notify wrapper (this is where persistMetadata is injected).
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: dns,
	}}

	// First tick: endpoint appears -> one patch.
	h.reconcileOnce(context.Background())
	if patches != 1 {
		t.Fatalf("expected exactly one patch when the endpoint first appears, got %d", patches)
	}

	// The annotation landed on the API-server object.
	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get patched pod: %v", err)
	}
	if live.Annotations[nebulav1alpha1.EndpointAnnotation] != dns {
		t.Fatalf("expected endpoint persisted to API server, got %q", live.Annotations[nebulav1alpha1.EndpointAnnotation])
	}

	// Second tick with the same endpoint: deduped, no additional patch.
	h.reconcileOnce(context.Background())
	if patches != 1 {
		t.Fatalf("an unchanged endpoint must not re-patch; got %d patches", patches)
	}
}

func TestReconcileOnce_PersistsInstanceIDAlongsideEndpoint(t *testing.T) {
	// The id reaches the Pod for its readers (see InstanceIDAnnotation), on the SAME patch as
	// the create-time address: both are known once the Pod is adopted, and a second write would
	// be a second round trip per Pod.
	const url = "https://sb-1.modal.host"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var patches int
	client.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		return false, nil, nil // fall through to the tracker so the object updates
	})

	fp := &fakeProvider{provisionID: "inst-1", provisionURL: url, provisionToken: "tok-abc"}
	h := NewHandler(fp, client, nil, openCluster())
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})
	provisionAndAdopt(t, h, pod)
	h.reconcileOnce(context.Background())

	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get patched pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.InstanceIDAnnotation]; got != "inst-1" {
		t.Fatalf("instance id annotation = %q, want inst-1", got)
	}
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != url {
		t.Fatalf("endpoint annotation = %q, want %q", got, url)
	}
	if patches != 1 {
		t.Fatalf("endpoint and instance id must ride one patch, got %d patches", patches)
	}

	// A steady pod is re-emitted every tick with both values unchanged: no further write.
	h.reconcileOnce(context.Background())
	if patches != 1 {
		t.Fatalf("unchanged metadata must not re-patch; got %d patches", patches)
	}
}

// A pod re-adopted after a VK restart has its id stamped on the stub GetPod builds, which the
// real Pod from UpdatePod then replaces. Nothing re-derives it later either (see setInstanceID),
// so without persistMetadata's fallback the Pod never carries it.
func TestReadoptedPod_PersistsInstanceIDFromTracking(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var patches int
	client.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		return false, nil, nil // fall through to the tracker so the object updates
	})

	fp := &fakeProvider{list: []provider.Instance{
		{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning},
	}}
	h := NewHandler(fp, client, nil, recordedClaim(openCluster(), "default", "p1", "inst-1"))
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})

	if _, err := h.GetPod(context.Background(), "default", "p1"); err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if err := h.UpdatePod(context.Background(), pod); err != nil {
		t.Fatalf("UpdatePod: %v", err)
	}
	h.reconcileOnce(context.Background())

	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get patched pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.InstanceIDAnnotation]; got != "inst-1" {
		t.Fatalf("instance id annotation = %q, want inst-1 — a re-adopted pod's id never reaches "+
			"a reader otherwise", got)
	}

	// The fallback feeds the same dedup as a stamped value, or every tick re-patches the fleet.
	h.reconcileOnce(context.Background())
	if patches != 1 {
		t.Fatalf("an unchanged instance id must not re-patch; got %d patches", patches)
	}
}

// The dedup is only safe because the write is a MERGE patch: a body carrying one annotation
// leaves every other one alone. So once the endpoint has been patched, minus drops it from every
// later body and the id travels by itself without erasing the address. Sending "" for the omitted
// field instead — the obvious-looking alternative to podMeta.annotations omitting it — would
// overwrite a working address with an empty string.
func TestPersistMetadata_OneFieldPatchLeavesTheOtherAlone(t *testing.T) {
	const dns = "ec2-1-2-3-4.compute.amazonaws.com"
	pod := testPod("default", "p1")
	pod.Annotations = map[string]string{nebulav1alpha1.EndpointAnnotation: dns}
	client := fake.NewSimpleClientset(pod)

	h := NewHandler(&fakeProvider{}, client, nil, openCluster())
	// The endpoint is already durable, the id is not — the state after any tick that patched
	// the address before the id was known.
	h.tracked[key("default", "p1")] = &trackedPod{
		pod:         pod.DeepCopy(),
		claimName:   "default-p1",
		instance:    "inst-1",
		patchedMeta: podMeta{endpoint: dns},
	}

	h.persistMetadata(context.Background(), pod.DeepCopy())

	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get patched pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.InstanceIDAnnotation]; got != "inst-1" {
		t.Fatalf("instance id annotation = %q, want inst-1", got)
	}
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != dns {
		t.Fatalf("endpoint annotation = %q, want %q — a patch that omits a field must not clear it", got, dns)
	}
}

// connectSecret fetches the connect Secret for a pod, or nil when absent.
func connectSecret(t *testing.T, client *fake.Clientset, ns, podName string) *corev1.Secret {
	t.Helper()
	s, err := client.CoreV1().Secrets(ns).Get(context.Background(), ConnectSecretName(podName), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("get connect secret: %v", err)
	}
	return s
}

// secretValue reads a key from either half of a Secret. The API server folds
// StringData into Data on write, but the fake client stores it verbatim, so a test
// asserting on Data alone would only be exercising the fake.
func secretValue(s *corev1.Secret, key string) string {
	if v, ok := s.StringData[key]; ok {
		return v
	}
	return string(s.Data[key])
}

// The credential must land in a Secret and NOT on the Pod: an annotation is
// readable by anyone with `get pod` in the namespace and sits unencrypted in etcd.
// The URL rides along so the pair is usable from one object, and separately goes on
// the Pod's endpoint annotation, which is not secret.
func TestProvision_WritesConnectSecret(t *testing.T) {
	const url, token = "https://sb-1.modal.host", "tok-abc"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	fp := &fakeProvider{provisionID: "inst-1", provisionURL: url, provisionToken: token}
	h := NewHandler(fp, client, nil, openCluster())
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})
	provisionAndAdopt(t, h, pod)

	got := connectSecret(t, client, "default", "p1")
	if got == nil {
		t.Fatal("expected a connect Secret from the credential Provision returned")
	}
	if v := secretValue(got, "token"); v != token {
		t.Fatalf("secret token = %q, want %q", v, token)
	}
	if v := secretValue(got, "url"); v != url {
		t.Fatalf("secret url = %q, want %q", v, url)
	}
	// ownerReferenced to the Pod BY UID — a name alone is ignored by the GC — so
	// teardown of the Pod reclaims the Secret on every path, including a force delete.
	if len(got.OwnerReferences) != 1 {
		t.Fatalf("ownerReferences = %v, want exactly one (the Pod)", got.OwnerReferences)
	}
	if ref := got.OwnerReferences[0]; ref.Kind != "Pod" || ref.Name != "p1" || ref.UID != "uid-1" {
		t.Fatalf("ownerReference = %+v, want Pod/p1 with the Pod's UID", ref)
	}

	h.reconcileOnce(context.Background())
	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	// The address IS published on the Pod — that is how a consumer finds it, and how
	// the Sandbox controller reports Status.Endpoint.
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != url {
		t.Fatalf("endpoint annotation = %q, want the connect URL %q", got, url)
	}
	// The token must never reach the Pod itself.
	for k, v := range live.Annotations {
		if strings.Contains(v, token) {
			t.Fatalf("token leaked onto Pod annotation %q", k)
		}
	}
}

// The provider mints the token once and cannot re-read it, so the claim write must not be what
// loses it: the Secret is written first, and a failed claim write leaves it in place.
func TestProvision_PersistsCredentialBeforeTheClaimWrite(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true,
		provisionURL: "https://sb-1.modal.host", provisionToken: "tok-abc"}
	cluster := openCluster()
	cluster.patchErr = errors.New("conflict")
	var secretAtWrite bool
	cluster.patchHook = func() { secretAtWrite = connectSecret(t, client, "default", "p1") != nil }
	h := NewHandler(fp, client, nil, cluster)

	if _, err := provisionClaim(h, pod); err == nil {
		t.Fatal("expected the failed claim write to surface")
	}
	if !secretAtWrite {
		t.Fatal("the claim was written before the credential")
	}
	if connectSecret(t, client, "default", "p1") == nil {
		t.Fatal("a failed claim write lost the credential")
	}
}

// The Secret is written ONCE, by Provision — not per poll tick. This is the
// difference between one write per workload and one per workload per tick forever
// (at 10k pods on a 15s cadence, ~666 writes/sec that can only ever say
// AlreadyExists). It is also the only place it CAN be written: the token is minted
// once and cannot be re-read, so no later tick has anything to write.
func TestConnectSecret_WrittenOnceNotPerTick(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var creates int
	client.PrependReactor("create", "secrets", func(k8stesting.Action) (bool, runtime.Object, error) {
		creates++
		return false, nil, nil // fall through to the tracker
	})

	fp := &fakeProvider{
		provisionID:    "inst-1",
		provisionURL:   "https://sb-1.modal.host",
		provisionToken: "tok-abc",
	}
	h := NewHandler(fp, client, nil, openCluster())
	provisionAndAdopt(t, h, pod)
	if creates != 1 {
		t.Fatalf("Provision issued %d secret creates, want exactly 1", creates)
	}
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning,
	}}
	for i := 0; i < 3; i++ {
		h.reconcileOnce(context.Background())
	}
	if creates != 1 {
		t.Fatalf("the poll loop touched the Secret: %d creates after 3 ticks, want 1", creates)
	}
	if got := connectSecret(t, client, "default", "p1"); got == nil ||
		secretValue(got, "token") != "tok-abc" {
		t.Fatalf("secret = %v, want the original credential intact", got)
	}
}

// An endpoint-less workload (a training job, a batch script) gets no credential from
// the provider, and so must get no Secret: creating an empty one would imply a
// reachable surface that does not exist. This is also every AWS instance, whose
// address is observed later rather than minted here.
func TestProvision_NoSecretWithoutCredential(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true} // no URL, no token
	h := NewHandler(fp, client, nil, openCluster())
	if _, err := provisionClaim(h, pod); err != nil {
		t.Fatalf("Provision: %v", err)
	}

	if got := connectSecret(t, client, "default", "p1"); got != nil {
		t.Fatalf("expected no connect Secret for a credential-less instance, got %+v", got)
	}
}

// A URL with no token still publishes the address: the endpoint is how the workload
// is found, and a Secret holding only a URL would imply a credential that does not
// exist.
func TestProvision_URLWithoutTokenPublishesEndpointOnly(t *testing.T) {
	const url = "https://sb-1.modal.host"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	fp := &fakeProvider{provisionID: "inst-1", provisionURL: url}
	h := NewHandler(fp, client, nil, openCluster())
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})
	provisionAndAdopt(t, h, pod)
	h.reconcileOnce(context.Background())

	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != url {
		t.Fatalf("endpoint annotation = %q, want %q", got, url)
	}
	if got := connectSecret(t, client, "default", "p1"); got != nil {
		t.Fatalf("expected no Secret without a token, got %+v", got)
	}
}

// A UID-less Pod would get an ownerReference the GC cannot resolve, so the Secret
// would never be collected — leaking a live credential. Skip instead.
func TestCreateConnectSecret_SkipsUIDLessPod(t *testing.T) {
	client := fake.NewSimpleClientset()
	h := NewHandler(&fakeProvider{}, client, nil, openCluster())

	pod := testPod("default", "p1")
	pod.UID = "" // the one thing an ownerReference cannot be built without
	h.createConnectSecret(context.Background(), pod, "https://sb-9.modal.host", "tok-abc")

	if got := connectSecret(t, client, "default", "p1"); got != nil {
		t.Fatalf("expected no Secret for a UID-less Pod (it would never be GC'd), got %+v", got)
	}
}

// A failed Provision persists nothing: there is no credential to persist.
func TestProvision_NoCredentialPersistedOnFailure(t *testing.T) {
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	fp := &fakeProvider{provisionErr: errors.New("no capacity")}
	h := NewHandler(fp, client, nil, openCluster())
	if _, err := provisionClaim(h, pod); err == nil {
		t.Fatal("expected Provision to fail")
	}

	if got := connectSecret(t, client, "default", "p1"); got != nil {
		t.Fatalf("expected no Secret after a failed Provision, got %+v", got)
	}
}

// The endpoint annotation is where the address LIVES, so a restart does not lose it:
// nothing on the read path clears it, and a provider that reports no observed
// endpoint (Modal, which published at create) leaves the stored value alone.
func TestReconcileOnce_EmptyObservedEndpointDoesNotClearAnnotation(t *testing.T) {
	const url = "https://sb-1.modal.host"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	fp := &fakeProvider{provisionID: "inst-1", provisionURL: url, provisionToken: "tok-abc"}
	h := NewHandler(fp, client, nil, openCluster())
	provisionAndAdopt(t, h, pod)
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})

	// The instance is observed with NO endpoint, the way Modal reports it.
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning,
	}}
	h.reconcileOnce(context.Background())

	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != url {
		t.Fatalf("endpoint annotation = %q, want %q retained across a tick that observed none", got, url)
	}
}

// A create-time URL comes from the provider ONCE and is never re-observed (Modal
// reports no endpoint on the read path), so a failed patch cannot be recovered from the
// provider. It is recovered from the tracked Pod instead: adoption stamps the held address
// there, and every poll tick re-emits it, so persistMetadata keeps patching until one
// write lands — then dedups. Without that, one transient 500 leaves the workload
// permanently unreachable.
func TestReconcileOnce_FailedEndpointPatchIsRetried(t *testing.T) {
	const url = "https://sb-1.modal.host"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var patches int
	failing := true
	client.PrependReactor("patch", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
		patches++
		if failing {
			return true, nil, errors.New("boom")
		}
		return false, nil, nil // fall through to the tracker
	})

	fp := &fakeProvider{provisionID: "inst-1", provisionURL: url, provisionToken: "tok-abc"}
	h := NewHandler(fp, client, nil, openCluster())
	h.NotifyPods(context.Background(), func(*corev1.Pod) {})
	provisionAndAdopt(t, h, pod)
	// Modal's read path reports no endpoint, so the retry can only come from the Pod's copy.
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning,
	}}

	h.reconcileOnce(context.Background())
	h.reconcileOnce(context.Background())
	if patches != 2 {
		t.Fatalf("expected each failing tick to retry the patch, got %d patches", patches)
	}

	failing = false
	h.reconcileOnce(context.Background())
	if patches != 3 {
		t.Fatalf("expected a third patch attempt, got %d", patches)
	}
	live, err := client.CoreV1().Pods("default").Get(context.Background(), "p1", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if got := live.Annotations[nebulav1alpha1.EndpointAnnotation]; got != url {
		t.Fatalf("endpoint annotation = %q, want the create-time URL %q recovered", got, url)
	}

	// And once it lands, it dedups — the retry must not become a per-tick write.
	h.reconcileOnce(context.Background())
	if patches != 3 {
		t.Fatalf("a landed endpoint must not re-patch; got %d patches", patches)
	}
}

// ctxRecordingClient wraps a clientset to capture the ctx a Secret create receives.
// The fake clientset ignores ctx entirely, so asserting the Secret merely EXISTS would
// pass whether or not the provision deadline leaked; the ctx itself has to be inspected.
// Embedding keeps this to the one method under test.
type ctxRecordingClient struct {
	kubernetes.Interface
	seen *context.Context
}

func (c ctxRecordingClient) CoreV1() corev1client.CoreV1Interface {
	return ctxRecordingCoreV1{c.Interface.CoreV1(), c.seen}
}

type ctxRecordingCoreV1 struct {
	corev1client.CoreV1Interface
	seen *context.Context
}

func (c ctxRecordingCoreV1) Secrets(ns string) corev1client.SecretInterface {
	return ctxRecordingSecrets{c.CoreV1Interface.Secrets(ns), c.seen}
}

type ctxRecordingSecrets struct {
	corev1client.SecretInterface
	seen *context.Context
}

func (s ctxRecordingSecrets) Create(
	ctx context.Context, secret *corev1.Secret, opts metav1.CreateOptions,
) (*corev1.Secret, error) {
	*s.seen = ctx
	return s.SecretInterface.Create(ctx, secret, opts)
}

// The provision timeout bounds the Provision CALL, not the writes that follow it. A
// backend that answers just under the deadline would otherwise hand those writes a ctx
// with no budget left, so they would fail with DeadlineExceeded on the SUCCESS path —
// and the Secret is never retried, so the one-shot token would be lost for good.
func TestProvision_ProvisionDeadlineDoesNotLeakIntoLaterWrites(t *testing.T) {
	const url, token = "https://sb-1.modal.host", "tok-abc"
	pod := testPod("default", "p1")
	client := fake.NewSimpleClientset(pod)

	var secretCtx context.Context
	fp := &fakeProvider{
		provisionID:                  "inst-1",
		provisionReserved:            true,
		provisionURL:                 url,
		provisionToken:               token,
		provisionBlocksUntilDeadline: true,
		// A tiny budget the call is guaranteed to exhaust.
		capabilities: provider.Capabilities{ProvisionTimeout: time.Millisecond},
	}
	cluster := openCluster()
	h := NewHandler(fp, ctxRecordingClient{client, &secretCtx}, nil, cluster)
	if _, err := provisionClaim(h, pod); err != nil {
		t.Fatalf("Provision: %v", err)
	}

	if secretCtx == nil {
		t.Fatal("the Secret write never ran")
	}
	if err := secretCtx.Err(); err != nil {
		t.Fatalf("the Secret write got an already-expired ctx (%v): the provision deadline "+
			"leaked into it, and this token can never be re-minted", err)
	}
	if len(cluster.patched) != 1 || cluster.patchCtxErr != nil {
		t.Fatalf("claim writes = %d under ctx error %v, want 1 under a live ctx", len(cluster.patched), cluster.patchCtxErr)
	}
	if got := connectSecret(t, client, "default", "p1"); got == nil ||
		secretValue(got, "token") != token {
		t.Fatalf("connect Secret = %v, want the token %q", got, token)
	}
}

// setEndpoint ignores an empty endpoint rather than clearing it. That is what lets the
// create-time and observed paths coexist: Modal publishes its URL at create and then
// reports no endpoint at all, which must not erase the address.
func TestSetEndpoint_EmptyValueDoesNotClear(t *testing.T) {
	pod := testPod("default", "p1")
	pod.Annotations = map[string]string{nebulav1alpha1.EndpointAnnotation: "https://sb-1.modal.host"}

	setEndpoint(pod, "")

	if got := pod.Annotations[nebulav1alpha1.EndpointAnnotation]; got != "https://sb-1.modal.host" {
		t.Fatalf("endpoint = %q, want the previous value retained", got)
	}
}

func TestReconcileOnce_NotifiesOnProvisioningToInitializing(t *testing.T) {
	// The Pod starts at "Provisioning" (phase Pending), and the instance comes up
	// but has not yet passed its readiness checks => InstancePending, which maps to
	// the "Initializing" reason at the SAME phase (Pending). A phase-only change
	// check would swallow this and strand the Pod on the stale "Provisioning"
	// reason; the reason must move and a notification must fire.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	// Sanity: an unreserved instance is adopted at the Provisioning reason (still Pending).
	if got, _ := h.GetPod(context.Background(), "default", "p1"); got.Status.Reason != reasonProvisioning {
		t.Fatalf("precondition: expected %q, got %q", reasonProvisioning, got.Status.Reason)
	}

	var mu sync.Mutex
	var notified []*corev1.Pod
	h.NotifyPods(context.Background(), func(p *corev1.Pod) {
		mu.Lock()
		notified = append(notified, p)
		mu.Unlock()
	})

	// Instance is up but not yet reachable (2/2 checks pending) => InstancePending.
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstancePending,
	}}
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodPending {
		t.Fatalf("expected phase to stay Pending, got %q", got.Status.Phase)
	}
	if got.Status.Reason != reasonInitializing {
		t.Fatalf("expected reason to advance to %q, got %q", reasonInitializing, got.Status.Reason)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(notified) == 0 {
		t.Fatal("expected a notification on the Provisioning->Initializing reason change (same phase)")
	}
}

func TestReconcileOnce_AbsentInstanceIsTerminated(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	// Provider list is empty => the instance disappeared => reported Terminated.
	fp.list = nil
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodFailed {
		t.Fatalf("expected Failed when instance absent, got %q", got.Status.Phase)
	}
	if got.Status.Reason != "Terminated" {
		t.Fatalf("expected Terminated reason, got %q", got.Status.Reason)
	}
}

func TestReconcileOnce_PodStoredDuringListIsNotGone(t *testing.T) {
	// The race seen live: a pod adopted while List was in flight is missing from that
	// snapshot, yet alive. Only a List begun after it was stored is a verdict on it.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	fp.listHook = func() {
		fp.listHook = nil
		provisionAndAdopt(t, h, testPod("default", "p1"))
	}
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase == corev1.PodFailed {
		t.Fatalf("a pod stored during List was failed as gone: %q", got.Status.Reason)
	}

	fp.list = nil
	h.reconcileOnce(context.Background()) // begun after the store, and missing it
	got, _ = h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodFailed || got.Status.Reason != "Terminated" {
		t.Fatalf("phase/reason = %q/%q, want Failed/Terminated once a later List misses it",
			got.Status.Phase, got.Status.Reason)
	}
}

func TestReconcileOnce_ReadinessDeadlineFailsPod(t *testing.T) {
	// An instance the provider keeps reporting Pending forever — Modal's probe never
	// reporting pass. Past the deadline the Pod goes terminal, which is the whole action:
	// teardown is the reap's job, exactly as for every other terminal reason.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstancePending,
	}}
	// The first Pending tick only starts the clock, so the pod must survive it.
	h.reconcileOnce(context.Background())
	if got, _ := h.GetPod(context.Background(), "default", "p1"); got.Status.Reason != reasonInitializing {
		t.Fatalf("reason = %q on the first Initializing tick, want %q", got.Status.Reason, reasonInitializing)
	}
	rewindInitializing(t, h, "default", "p1", 11*time.Minute)
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodFailed {
		t.Fatalf("phase = %q, want Failed past the readiness deadline", got.Status.Phase)
	}
	// Must NOT be the generic Failed reason: the provider never reported a failure, and the
	// distinction is what tells an operator to look at the probe (see PodReasonReadinessTimeout).
	if got.Status.Reason != reasonReadinessTimeout {
		t.Fatalf("reason = %q, want %q", got.Status.Reason, reasonReadinessTimeout)
	}
	if isPodReadyStatus(got) {
		t.Fatal("expected Ready=False on a pod that never became ready")
	}

	// The next tick must not revisit it: the pod is terminal now, so the poll loop freezes it
	// and the deadline's verdict (not a later Terminated from the same still-listed instance)
	// is what survives.
	h.reconcileOnce(context.Background())
	again, _ := h.GetPod(context.Background(), "default", "p1")
	if again.Status.Reason != reasonReadinessTimeout {
		t.Fatalf("reason = %q after a second tick, want %q to stick", again.Status.Reason, reasonReadinessTimeout)
	}
}

func TestReconcileOnce_ReadinessDeadlineSparesRunningInstance(t *testing.T) {
	// The deadline applies to Initializing only. A long-lived Running pod is past it by
	// construction, and killing one would be the single worst failure this feature could have.
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning,
	}}
	h.reconcileOnce(context.Background())
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodRunning {
		t.Fatalf("phase = %q, want Running", got.Status.Phase)
	}
	if got.Status.Reason != reasonRunning {
		t.Fatalf("reason = %q, want %q — the deadline must not touch a ready pod", got.Status.Reason, reasonRunning)
	}
}

// Spending the ready observation must not drop the placement: DeletePod still needs its
// region. A pod with no placement (re-adopted) must be skipped, not dereferenced.
func TestObserveReady_SpendsStartButKeepsPlacement(t *testing.T) {
	h := NewHandler(&fakeProvider{}, nil, nil, openCluster())
	tp := &trackedPod{
		pod:       testPod("default", "p1"),
		placement: &placement{region: "us-east", provisioningAt: time.Now()},
	}
	h.observeReady(tp, provider.InstanceRunning)
	if !tp.placement.provisioningAt.IsZero() {
		t.Error("provisioningAt still armed after the first Running")
	}
	if tp.placement.region != "us-east" {
		t.Errorf("region = %q, want us-east kept for teardown", tp.placement.region)
	}

	h.observeReady(&trackedPod{pod: testPod("default", "p2")}, provider.InstanceRunning)
}

func TestReadyExpired_ClockStartsAtInitializingNotAtProvision(t *testing.T) {
	// The provision call has its own timeout, so its duration must not eat the readiness
	// budget: a Provision that took an hour still leaves the box a full budget to boot in.
	fp := &fakeProvider{}
	h := NewHandler(fp, nil, nil, openCluster())
	tp := &trackedPod{
		pod:       testPod("default", "p1"),
		placement: &placement{provisioningAt: time.Now().Add(-time.Hour)},
	}

	if _, over := h.readyExpired(tp, provider.InstancePending); over {
		t.Fatal("a long provision must not expire the readiness deadline")
	}
	if tp.initializingAt.IsZero() {
		t.Fatal("the first Initializing observation must start the clock")
	}

	// Now blow the Initializing clock alone: that IS the deadline.
	tp.initializingAt = tp.initializingAt.Add(-11 * time.Minute)
	if _, over := h.readyExpired(tp, provider.InstancePending); !over {
		t.Fatal("a pod initializing past the deadline must expire")
	}
}

func TestReadyExpired_RunningResetsTheClock(t *testing.T) {
	// The clock tracks the CURRENT Initializing spell. A pod that reported Running and is
	// later demoted to Pending must get a fresh budget, not be failed on its first tick back.
	fp := &fakeProvider{}
	h := NewHandler(fp, nil, nil, openCluster())
	tp := &trackedPod{pod: testPod("default", "p1"), initializingAt: time.Now().Add(-11 * time.Minute)}

	if _, over := h.readyExpired(tp, provider.InstanceRunning); over {
		t.Fatal("Running must never expire")
	}
	if !tp.initializingAt.IsZero() {
		t.Fatal("Running must reset the clock")
	}
	if _, over := h.readyExpired(tp, provider.InstancePending); over {
		t.Fatal("the first tick back at Initializing must start a fresh budget")
	}
}

// rewindInitializing backdates a tracked pod's Initializing clock so the deadline is already
// blown, keeping the test deterministic rather than sleeping past a shortened one.
func rewindInitializing(t *testing.T, h *Handler, namespace, name string, by time.Duration) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	tp, ok := h.tracked[key(namespace, name)]
	if !ok {
		t.Fatalf("pod %s is not tracked", key(namespace, name))
	}
	if tp.initializingAt.IsZero() {
		t.Fatal("precondition: an Initializing tick must have started the clock")
	}
	tp.initializingAt = tp.initializingAt.Add(-by)
}

func isPodReadyStatus(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func TestReconcileOnce_ListErrorLeavesStatusUntouched(t *testing.T) {
	// A List error must not advance anything. It means the fleet is half-known, and
	// the only unsafe reading is "absent" — which maps to Terminated, a terminal
	// phase the Pod can never leave.
	//
	// This is load-bearing beyond transport failures: the Modal adapter deliberately
	// FAILS List when a sandbox's tags are unreadable, because a sandbox with no
	// recoverable ClaimName cannot be reported at all (an empty claim and an omitted
	// sandbox both read as absent here). That choice is only safe because of this.
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))

	var mu sync.Mutex
	var emitted int
	h.NotifyPods(context.Background(), func(*corev1.Pod) {
		mu.Lock()
		emitted++
		mu.Unlock()
	})

	fp.list, fp.listErr = nil, errors.New("tags unreadable")
	h.reconcileOnce(context.Background())

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodPending || got.Status.Reason != reasonInitializing {
		t.Fatalf("status = %s/%s after a failed List, want the pre-tick Pending/%s",
			got.Status.Phase, got.Status.Reason, reasonInitializing)
	}
	mu.Lock()
	defer mu.Unlock()
	if emitted != 0 {
		t.Fatalf("emitted %d notifications on a failed List, want 0", emitted)
	}
}

func TestNewHandler_PollIntervalFromCapabilities(t *testing.T) {
	// A provider that declares a cadence overrides the default.
	custom := &fakeProvider{capabilities: provider.Capabilities{PollInterval: 5 * time.Second}}
	if got := NewHandler(custom, nil, nil, openCluster()).pollEvery; got != 5*time.Second {
		t.Fatalf("expected the provider's PollInterval, got %v", got)
	}
	// A provider that leaves it zero falls back to the vnode default.
	if got := NewHandler(&fakeProvider{}, nil, nil, openCluster()).pollEvery; got != defaultPollInterval {
		t.Fatalf("expected the default cadence, got %v", got)
	}
}

// A cold map adopts the instance the claim RECORDS, asked for in the claim's region. Another
// instance under the same claim name is not it.
func TestGetPod_AdoptsTheInstanceItsClaimRecords(t *testing.T) {
	fp := &fakeProvider{list: []provider.Instance{
		{ID: "inst-old", ClaimName: "default-p1", State: provider.InstanceFailed},
		{ID: "inst-9", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: "1.2.3.4"},
	}}
	cluster := recordedClaim(clusterWithPlacement(nebulav1alpha1.CapacitySpot, "ap-south-1"), "default", "p1", "inst-9")
	h := NewHandler(fp, nil, nil, cluster)
	h.startedAt = time.Now() // a restart: the claim predates this process

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if fp.getRegion != "ap-south-1" {
		t.Errorf("Get asked in region %q, want the claim's ap-south-1", fp.getRegion)
	}
	if got.Status.Phase != corev1.PodRunning || got.Status.PodIP != "1.2.3.4" {
		t.Fatalf("adopted %s with PodIP %q, want Running at 1.2.3.4", got.Status.Phase, got.Status.PodIP)
	}
	if id := got.Annotations[nebulav1alpha1.InstanceIDAnnotation]; id != "inst-9" {
		t.Fatalf("instance id annotation = %q, want inst-9", id)
	}
	tp := h.tracked[key("default", "p1")]
	if tp == nil || tp.instance != "inst-9" || tp.placement == nil ||
		tp.placement.region != "ap-south-1" || tp.placement.tier != nebulav1alpha1.CapacitySpot {
		t.Fatalf("tracked %+v, want inst-9 placed where its claim says", tp)
	}
	if !tp.placement.provisioningAt.IsZero() {
		t.Fatal("a claim older than this process armed the ready sample; its age would read as boot time")
	}

	// Tracked now, so the next call answers from the map.
	reads := cluster.claimCalls
	if _, err := h.GetPod(context.Background(), "default", "p1"); err != nil || cluster.claimCalls != reads {
		t.Fatalf("second GetPod: %v after %d more claim reads, want the tracked Pod", err, cluster.claimCalls-reads)
	}
}

// A claim made by this process arms the ready sample from the claim's creation, so it survives
// nothing being held between Provision and the bind.
func TestGetPod_ArmsTheReadySampleFromTheClaim(t *testing.T) {
	cluster := recordedClaim(clusterWithPlacement(nebulav1alpha1.CapacitySpot, "eu-west-1"), "default", "p1", "inst-1")
	created := time.Now().Add(-time.Minute).Truncate(time.Second)
	cluster.claim.CreationTimestamp = metav1.NewTime(created)
	fp := &fakeProvider{list: []provider.Instance{
		{ID: "inst-1", ClaimName: "default-p1", State: provider.InstancePending},
	}}
	h := NewHandler(fp, nil, nil, cluster)
	h.startedAt = created.Add(-time.Hour)

	if _, err := h.GetPod(context.Background(), "default", "p1"); err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	tp := h.tracked[key("default", "p1")]
	if tp.placement == nil || !tp.placement.provisioningAt.Equal(created) {
		t.Fatalf("tracked placement %+v, want the ready sample armed at the claim's creation %v", tp.placement, created)
	}
}

// Nothing to adopt is NotFound, so virtual-kubelet calls CreatePod, which fails the Pod.
func TestGetPod_NothingToAdoptIsNotFound(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster *fakeCluster
		list    []provider.Instance
	}{{
		name:    "no claim",
		cluster: &fakeCluster{},
	}, {
		// Claim names can collide across namespaces (see util.ClaimName).
		name:    "claim names another Pod",
		cluster: recordedClaim(openCluster(), "other", "p1", "inst-1"),
		list:    []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning}},
	}, {
		name:    "instance gone",
		cluster: recordedClaim(openCluster(), "default", "p1", "inst-1"),
	}, {
		name:    "instance serves another claim",
		cluster: recordedClaim(openCluster(), "default", "p1", "inst-1"),
		list:    []provider.Instance{{ID: "inst-1", ClaimName: "other-p1", State: provider.InstanceRunning}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHandler(&fakeProvider{list: tc.list}, nil, nil, tc.cluster)

			got, err := h.GetPod(context.Background(), "default", "p1")
			if got != nil || !errdefs.IsNotFound(err) {
				t.Fatalf("GetPod = %v, %v; want nil and NotFound", got, err)
			}
			if h.Tracks("default", "p1") {
				t.Fatal("tracked a Pod with nothing to adopt")
			}
		})
	}
}

// "Could not tell" must not read as NotFound: virtual-kubelet discards the error and branches
// on nil-ness, so a nil Pod would call CreatePod and fail a healthy Pod. The stub suppresses
// that, and the error makes the delete path requeue.
func TestGetPod_UnknownIsAStubWithAnError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cluster func() Cluster
		getErr  error
	}{{
		name:    "claim unreadable",
		cluster: func() Cluster { return &fakeCluster{err: errors.New("cache not synced")} },
	}, {
		name:    "no cluster reader",
		cluster: func() Cluster { return nil },
	}, {
		// Provision writes the id before the gate comes off, so only a lagging cache misses it.
		name:    "claim records no instance yet",
		cluster: func() Cluster { return recordedClaim(openCluster(), "default", "p1", "") },
	}, {
		name:    "provider unreachable",
		cluster: func() Cluster { return recordedClaim(openCluster(), "default", "p1", "inst-1") },
		getErr:  errors.New("rpc error: code = Unavailable"),
	}} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{getErr: tc.getErr, list: []provider.Instance{
				{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning},
			}}
			h := NewHandler(fp, nil, nil, tc.cluster())

			got, err := h.GetPod(context.Background(), "default", "p1")
			if err == nil || errdefs.IsNotFound(err) {
				t.Fatalf("err = %v, want a non-NotFound error", err)
			}
			if got == nil || got.Namespace != "default" || got.Name != "p1" {
				t.Fatalf("GetPod = %v, want a default/p1 stub", got)
			}
			if h.Tracks("default", "p1") {
				t.Fatal("tracked a Pod whose instance is unknown")
			}
		})
	}
}

func TestGetPods_ReturnsTracked(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))
	fp.provisionID = "inst-2"
	provisionAndAdopt(t, h, testPod("default", "p2"))

	pods, err := h.GetPods(context.Background())
	if err != nil {
		t.Fatalf("GetPods: %v", err)
	}
	if len(pods) != 2 {
		t.Fatalf("expected 2 tracked pods, got %d", len(pods))
	}
}

// An instance the provider later reports Failed for no capacity is the Provision error path
// arriving late: the candidate is blocklisted with the pool's TTL, the Pod fails with the
// provision-failed reason, and a second tick neither re-fails nor re-blocks it.
func TestReconcileOnce_FailedWithErrBlocksAndFailsPod(t *testing.T) {
	scope := provider.BlockScope{Deny: provider.DenyCandidate, Region: "eks-use1"}
	fp := &fakeProvider{provisionID: "inst-1", classifyScope: scope}
	bl := &recordingBlocklist{}
	cluster := clusterWithTTL(30 * time.Second)
	cluster.claim.Spec.CapacityType = nebulav1alpha1.CapacitySpot
	h := NewHandler(fp, nil, bl, cluster)
	h.jitterFn = func() time.Duration { return 0 }
	provisionAndAdopt(t, h, testPod("default", "p1"))

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", Region: "eks-use1",
		State: provider.InstanceFailed, Err: provider.ErrNoCapacity,
	}}
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodFailed || got.Status.Reason != reasonProvisionFailed {
		t.Fatalf("status = %s/%s, want Failed/%s", got.Status.Phase, got.Status.Reason, reasonProvisionFailed)
	}
	if bl.calls != 1 || bl.ttl != 30*time.Second || fp.classifyRegion != "eks-use1" {
		t.Fatalf("block = %d calls, ttl %v, region %q; want one, 30s, eks-use1", bl.calls, bl.ttl, fp.classifyRegion)
	}
	// The claim's tier rides on the error, so the provider blocks Spot alone, not every tier.
	if tier := provider.TierOf(fp.classifyErr); tier != nebulav1alpha1.CapacitySpot {
		t.Fatalf("classified a late failure with tier %q, want the claim's %q", tier, nebulav1alpha1.CapacitySpot)
	}

	h.reconcileOnce(context.Background())
	if bl.calls != 1 {
		t.Fatalf("Record calls = %d after a second tick, want 1", bl.calls)
	}
}

// A spec error blocks the candidate for the Pod's workload alone, for specErrorBlockTTL rather
// than the pool's, and the Pod carries the provider's reason.
func TestReconcileOnce_SpecErrorBlocksWorkload(t *testing.T) {
	scope := provider.BlockScope{Deny: provider.DenyWorkload, Region: "eks-use1"}
	fp := &fakeProvider{provisionID: "inst-1", classifyScope: scope}
	bl := &recordingBlocklist{}
	h := NewHandler(fp, nil, bl, clusterWithTTL(30*time.Second))
	h.jitterFn = func() time.Duration { return 0 }
	pod := testPod("default", "p1")
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "rs", UID: "rs-uid", Controller: ptr.To(true),
	}}
	provisionAndAdopt(t, h, pod)

	const taint = "did not tolerate taint (taint=team=a:NoSchedule)"
	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", Region: "eks-use1", State: provider.InstanceFailed,
		Err: fmt.Errorf("%w: %s", provider.ErrSpec, taint),
	}}
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodFailed || !strings.Contains(got.Status.Message, taint) {
		t.Fatalf("status = %s %q, want Failed with the provider's reason", got.Status.Phase, got.Status.Message)
	}
	if !errors.Is(fp.classifyErr, provider.ErrSpec) {
		t.Fatalf("classified %v, want a spec error", fp.classifyErr)
	}
	if bl.calls != 1 || bl.ttl != specErrorBlockTTL || bl.scope.Workload != "default/ReplicaSet/rs" {
		t.Fatalf("block = %d calls, ttl %v, workload %q; want one, %v, default/ReplicaSet/rs",
			bl.calls, bl.ttl, bl.scope.Workload, specErrorBlockTTL)
	}
}

// A Failed instance with no Err fails the Pod without blocking the candidate: the instance
// itself failed, which says nothing about the candidate for any other Pod.
func TestReconcileOnce_FailedFailsPodWithoutBlock(t *testing.T) {
	scope := provider.BlockScope{Deny: provider.DenyCandidate, Region: "eks-use1"}
	fp := &fakeProvider{provisionID: "inst-1", classifyScope: scope}
	bl := &recordingBlocklist{}
	h := NewHandler(fp, nil, bl, clusterWithTTL(30*time.Second))
	h.jitterFn = func() time.Duration { return 0 }
	provisionAndAdopt(t, h, testPod("default", "p1"))

	fp.list = []provider.Instance{{
		ID: "inst-1", ClaimName: "default-p1", Region: "eks-use1", State: provider.InstanceFailed,
	}}
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodFailed || got.Status.Reason != reasonFailed {
		t.Fatalf("status = %s/%s, want Failed/%s", got.Status.Phase, got.Status.Reason, reasonFailed)
	}
	if bl.calls != 0 {
		t.Fatalf("Record calls = %d, want none", bl.calls)
	}
}

// Provisioning is an instance with no capacity yet: the Pod stays at Provisioning, so its
// claim is not Allocated and nothing accrues, and the readiness clock does not start, since that
// wait is the provider's to bound.
func TestReconcileOnce_ProvisioningIsNotInitializing(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceProvisioning}}
	h.reconcileOnce(context.Background())

	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Status.Phase != corev1.PodPending || got.Status.Reason != reasonProvisioning {
		t.Fatalf("status = %s/%s, want Pending/%s", got.Status.Phase, got.Status.Reason, reasonProvisioning)
	}
	h.mu.Lock()
	clock := h.tracked[key("default", "p1")].initializingAt
	h.mu.Unlock()
	if !clock.IsZero() {
		t.Fatal("the readiness clock must not start while the instance has no capacity")
	}
}

// NotReady shows as it is, Running with Ready=False, and counts toward the readiness deadline
// like Pending: unusable for the whole deadline fails the Pod, before or after it was ready.
// Running in between resets the clock.
func TestReconcileOnce_NotReadyIsShownAndCounted(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	h := NewHandler(fp, nil, nil, openCluster())
	provisionAndAdopt(t, h, testPod("default", "p1"))
	tick := func(state provider.InstanceState) *corev1.Pod {
		fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: state}}
		h.reconcileOnce(context.Background())
		got, _ := h.GetPod(context.Background(), "default", "p1")
		return got
	}

	got := tick(provider.InstanceNotReady)
	if got.Status.Phase != corev1.PodRunning || isPodReadyStatus(got) {
		t.Fatalf("not-ready instance = %s, ready=%v; want Running, not ready", got.Status.Phase, isPodReadyStatus(got))
	}
	if got := tick(provider.InstanceRunning); !isPodReadyStatus(got) {
		t.Fatal("a ready instance must make the Pod ready")
	}

	tick(provider.InstanceNotReady) // the clock starts again, from zero
	rewindInitializing(t, h, "default", "p1", 11*time.Minute)
	got = tick(provider.InstanceNotReady)
	if got.Status.Phase != corev1.PodFailed || got.Status.Reason != reasonReadinessTimeout {
		t.Fatalf("unusable past the deadline = %s/%s, want Failed/%s",
			got.Status.Phase, got.Status.Reason, reasonReadinessTimeout)
	}
}

// The env resolveEnv hands Provision is literals, later entries winning; one it left
// unresolved is refused rather than dropped.
func TestLiteralEnv(t *testing.T) {
	pod := func(c corev1.Container) *corev1.Pod {
		return &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{c}}}
	}
	got, err := literalEnv(pod(corev1.Container{Env: []corev1.EnvVar{
		{Name: "A", Value: "1"}, {Name: "B", Value: "$(A)"}, {Name: "A", Value: "2"},
	}}))
	if err != nil || len(got) != 2 || got["A"] != "2" || got["B"] != "$(A)" {
		t.Fatalf("literalEnv = %v, %v; want A=2 and B verbatim", got, err)
	}
	if got, err := literalEnv(&corev1.Pod{}); err != nil || got != nil {
		t.Errorf("no container: %v, %v", got, err)
	}
	unresolved := map[string]corev1.Container{
		"valueFrom": {Env: []corev1.EnvVar{{Name: "S", ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{Key: "k"}}}}},
		"envFrom": {EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{}}}},
	}
	for name, c := range unresolved {
		if _, err := literalEnv(pod(c)); err == nil {
			t.Errorf("%s: an unresolved reference was accepted", name)
		}
	}
}

// An address observed after boot goes to the claim first, and onto the Pod only once the claim
// records it: a failed claim write leaves the Pod without it, and the next tick retries.
func TestPoll_ObservedEndpointGoesToTheClaimFirst(t *testing.T) {
	const dns = "ec2-1-2-3-4.compute-1.amazonaws.com"
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	provisionAndAdopt(t, h, testPod("default", "p1"))
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: dns}}
	annotated := func() string {
		got, _ := h.GetPod(context.Background(), "default", "p1")
		return got.Annotations[nebulav1alpha1.EndpointAnnotation]
	}

	cluster.patchErr = errors.New("conflict")
	h.reconcileOnce(context.Background())
	if ep := annotated(); ep != "" {
		t.Fatalf("the Pod shows %q, which its claim does not record", ep)
	}

	cluster.patchErr = nil
	h.reconcileOnce(context.Background())
	if nc, _ := cluster.Claim(context.Background(), "default-p1"); nc.Status.Endpoint != dns {
		t.Fatalf("claim endpoint = %q, want %q", nc.Status.Endpoint, dns)
	}
	if ep := annotated(); ep != dns {
		t.Fatalf("Pod endpoint = %q, want the claim's %q", ep, dns)
	}
}

// List is matched by claim name, so a stray instance under the same name must not hand the
// claim its address: the recorded instance's identity has to match.
func TestPoll_StrayInstanceEndpointIsNotRecorded(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	provisionAndAdopt(t, h, testPod("default", "p1"))
	fp.list = []provider.Instance{{
		ID: "inst-stray", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: "10.0.0.9",
	}}

	h.reconcileOnce(context.Background())
	if nc, _ := cluster.Claim(context.Background(), "default-p1"); nc.Status.Endpoint != "" {
		t.Fatalf("claim recorded the stray's endpoint %q", nc.Status.Endpoint)
	}
	got, _ := h.GetPod(context.Background(), "default", "p1")
	if got.Annotations[nebulav1alpha1.EndpointAnnotation] != "" {
		t.Fatal("the Pod shows the stray's endpoint")
	}
}

// A Pod from before the claim held endpoints already carries the address; the claim still
// gets it.
func TestPoll_RecordsTheEndpointAPodAlreadyCarries(t *testing.T) {
	const dns = "ec2-1-2-3-4.compute-1.amazonaws.com"
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	pod := testPod("default", "p1")
	provisionAndAdopt(t, h, pod)
	setEndpoint(pod, dns)
	if err := h.UpdatePod(context.Background(), pod); err != nil {
		t.Fatalf("UpdatePod: %v", err)
	}
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning, Endpoint: dns}}

	h.reconcileOnce(context.Background())
	if nc, _ := cluster.Claim(context.Background(), "default-p1"); nc.Status.Endpoint != dns {
		t.Fatalf("claim endpoint = %q, want %q", nc.Status.Endpoint, dns)
	}
}

// The instance's state goes to the claim first, and the Pod's status is derived from what the
// claim records: a failed claim write leaves the Pod where it was.
func TestPoll_InstanceStateGoesToTheClaimFirst(t *testing.T) {
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	provisionAndAdopt(t, h, testPod("default", "p1"))
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning}}
	phase := func() corev1.PodPhase {
		got, _ := h.GetPod(context.Background(), "default", "p1")
		return got.Status.Phase
	}

	cluster.patchErr = errors.New("conflict")
	h.reconcileOnce(context.Background())
	if p := phase(); p == corev1.PodRunning {
		t.Fatal("the Pod reports Running, which its claim does not record")
	}

	cluster.patchErr = nil
	h.reconcileOnce(context.Background())
	if nc, _ := cluster.Claim(context.Background(), "default-p1"); !meta.IsStatusConditionTrue(
		nc.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady) {
		t.Fatalf("claim conditions = %+v, want Ready", nc.Status.Conditions)
	}
	if p := phase(); p != corev1.PodRunning {
		t.Fatalf("Pod phase = %s, want the claim's Running", p)
	}
}

// How an instance ends is recorded on the claim, with Phase Terminated, and the Pod reports it
// as its own reason.
func TestPoll_EndingIsRecordedOnTheClaim(t *testing.T) {
	for _, tc := range []struct {
		name       string
		list       []provider.Instance
		deadline   time.Duration
		wantReason string
	}{
		{name: "gone", wantReason: nebulav1alpha1.PodReasonTerminated},
		{name: "failed", wantReason: nebulav1alpha1.PodReasonFailed,
			list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceFailed}}},
		{name: "failed with a cause", wantReason: nebulav1alpha1.PodReasonProvisionFailed,
			list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceFailed,
				Err: errors.New("no capacity")}}},
		{name: "never ready", wantReason: nebulav1alpha1.PodReasonReadinessTimeout, deadline: time.Nanosecond,
			list: []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstancePending}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fp := &fakeProvider{provisionID: "inst-1"}
			cluster := openCluster()
			h := NewHandler(fp, nil, &recordingBlocklist{}, cluster)
			h.readyDeadline = tc.deadline
			provisionAndAdopt(t, h, testPod("default", "p1"))
			fp.list = tc.list
			// Two ticks: the readiness clock starts on the first and expires on the second.
			h.reconcileOnce(context.Background())
			h.reconcileOnce(context.Background())

			nc, _ := cluster.Claim(context.Background(), "default-p1")
			ready := meta.FindStatusCondition(nc.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady)
			if nc.Status.Phase != nebulav1alpha1.NodeClaimTerminated || ready == nil ||
				ready.Status != metav1.ConditionFalse || ready.Reason != tc.wantReason {
				t.Fatalf("claim %s, Ready %+v; want Terminated, False/%q", nc.Status.Phase, ready, tc.wantReason)
			}
			got, _ := h.GetPod(context.Background(), "default", "p1")
			if got.Status.Phase != corev1.PodFailed || got.Status.Reason != tc.wantReason {
				t.Fatalf("Pod %s/%q, want Failed/%q", got.Status.Phase, got.Status.Reason, tc.wantReason)
			}
		})
	}
}

// After a restart the claim is the record: an adopted Pod reports what it holds.
func TestGetPod_AdoptsTheStateTheClaimRecords(t *testing.T) {
	fp := &fakeProvider{list: []provider.Instance{
		{ID: "inst-9", ClaimName: "default-p1", State: provider.InstancePending},
	}}
	cluster := recordedClaim(openCluster(), "default", "p1", "inst-9")
	meta.SetStatusCondition(&cluster.claim.Status.Conditions, metav1.Condition{
		Type: nebulav1alpha1.NodeClaimConditionReady, Status: metav1.ConditionTrue,
		Reason: nebulav1alpha1.PodReasonRunning,
	})
	cluster.claim.Status.Endpoint = "10.0.0.7"
	h := NewHandler(fp, nil, nil, cluster)

	got, err := h.GetPod(context.Background(), "default", "p1")
	if err != nil {
		t.Fatalf("GetPod: %v", err)
	}
	if got.Status.Phase != corev1.PodRunning || got.Annotations[nebulav1alpha1.EndpointAnnotation] != "10.0.0.7" {
		t.Fatalf("adopted %s at %q, want the claim's Running at 10.0.0.7",
			got.Status.Phase, got.Annotations[nebulav1alpha1.EndpointAnnotation])
	}
}
