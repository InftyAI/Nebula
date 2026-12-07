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
	"sync/atomic"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
)

func TestRecordInstance(t *testing.T) {
	cases := map[string]struct {
		phase     nebulav1alpha1.NodeClaimPhase
		haveID    string
		id        string
		allocated bool
		wantPhase nebulav1alpha1.NodeClaimPhase
		wantID    string
		changed   bool
	}{
		"reserved at create": {
			id: "i-1", allocated: true,
			wantPhase: nebulav1alpha1.NodeClaimAllocated, wantID: "i-1", changed: true,
		},
		"exists, no capacity yet": {
			phase: nebulav1alpha1.NodeClaimProvisioning, id: "i-1",
			wantPhase: nebulav1alpha1.NodeClaimProvisioning, wantID: "i-1", changed: true,
		},
		"capacity arrives later": {
			phase: nebulav1alpha1.NodeClaimProvisioning, haveID: "i-1", id: "i-1", allocated: true,
			wantPhase: nebulav1alpha1.NodeClaimAllocated, wantID: "i-1", changed: true,
		},
		"already recorded": {
			phase: nebulav1alpha1.NodeClaimAllocated, haveID: "i-1", id: "i-1", allocated: true,
			wantPhase: nebulav1alpha1.NodeClaimAllocated, wantID: "i-1",
		},
		"never moves a deleting claim back": {
			phase: nebulav1alpha1.NodeClaimTerminating, haveID: "i-1", id: "i-1", allocated: true,
			wantPhase: nebulav1alpha1.NodeClaimTerminating, wantID: "i-1",
		},
		"a stray under the same name is not this claim's": {
			phase: nebulav1alpha1.NodeClaimProvisioning, haveID: "i-1", id: "i-old", allocated: true,
			wantPhase: nebulav1alpha1.NodeClaimProvisioning, wantID: "i-1",
		},
		"no id, nothing to record": {
			allocated: true,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			nc := &nebulav1alpha1.NodeClaim{Status: nebulav1alpha1.NodeClaimStatus{Phase: tc.phase, InstanceID: tc.haveID}}
			if got := recordInstance(nc, tc.id, tc.allocated); got != tc.changed {
				t.Fatalf("changed = %v, want %v", got, tc.changed)
			}
			if nc.Status.Phase != tc.wantPhase || nc.Status.InstanceID != tc.wantID {
				t.Fatalf("phase %q id %q, want %q %q", nc.Status.Phase, nc.Status.InstanceID, tc.wantPhase, tc.wantID)
			}
		})
	}
}

func TestCreatePod_RecordsTheInstanceOnItsClaim(t *testing.T) {
	for _, reserved := range []bool{true, false} {
		fp := &fakeProvider{provisionID: "inst-1", provisionReserved: reserved}
		cluster := openCluster()
		h := NewHandler(fp, nil, nil, cluster)

		if err := h.CreatePod(context.Background(), testPod("default", "p1")); err != nil {
			t.Fatalf("CreatePod: %v", err)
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
	}
}

func TestCreatePod_AFailedClaimWriteStillProvisions(t *testing.T) {
	// The poll tick records the same facts from List, so the write is a fast path, not a gate.
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
	cluster := openCluster()
	cluster.patchErr = errors.New("conflict")
	h := NewHandler(fp, nil, nil, cluster)

	if err := h.CreatePod(context.Background(), testPod("default", "p1")); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}
	if !h.Tracks("default", "p1") {
		t.Fatal("a failed claim write must not drop a provisioned instance")
	}
}

func TestReconcileOnce_RecordsTrackedClaimsByTheirInstance(t *testing.T) {
	claim := func(name string, phase nebulav1alpha1.NodeClaimPhase, id string) nebulav1alpha1.NodeClaim {
		return nebulav1alpha1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{UID: testPodUID}},
			Status:     nebulav1alpha1.NodeClaimStatus{Phase: phase, InstanceID: id},
		}
	}
	cluster := openCluster()
	fp := &fakeProvider{}
	h := NewHandler(fp, nil, nil, cluster)
	for pod, id := range map[string]string{"booting": "i-b", "queued": "i-q", "steady": "i-s", "unlisted": "i-u"} {
		h.store(testPod("ns", pod), "ns-"+pod, id, nil)
	}
	cluster.claims = []nebulav1alpha1.NodeClaim{
		claim("ns-booting", nebulav1alpha1.NodeClaimProvisioning, ""),
		claim("ns-queued", nebulav1alpha1.NodeClaimProvisioning, "i-q"),
		claim("ns-steady", nebulav1alpha1.NodeClaimAllocated, "i-s"),
		claim("ns-unlisted", nebulav1alpha1.NodeClaimProvisioning, "i-u"),
		claim("ns-untracked", nebulav1alpha1.NodeClaimProvisioning, ""),
	}
	fp.list = []provider.Instance{
		{ID: "i-b", ClaimName: "ns-booting", State: provider.InstancePending},
		{ID: "i-q", ClaimName: "ns-queued", State: provider.InstanceProvisioning},
		{ID: "i-s", ClaimName: "ns-steady", State: provider.InstanceRunning},
		{ID: "i-x", ClaimName: "ns-untracked", State: provider.InstanceRunning},
	}

	h.reconcileOnce(context.Background())

	got := map[string]nebulav1alpha1.NodeClaimStatus{}
	for _, nc := range cluster.patched {
		got[nc.Name] = nc.Status
	}
	if len(got) != 1 {
		t.Fatalf("patched %v, want only ns-booting: a queued instance holds no capacity, a steady "+
			"claim has nothing new, an unlisted one is not confirmed, an untracked one has no id", got)
	}
	if b := got["ns-booting"]; b.Phase != nebulav1alpha1.NodeClaimAllocated || b.InstanceID != "i-b" {
		t.Fatalf("ns-booting recorded %+v, want Allocated with i-b", b)
	}
}

func TestReconcileOnce_ReadsClaimsBeforeList(t *testing.T) {
	// A claim recreated while List is in flight must be patched from the copy read before List,
	// whose resourceVersion then conflicts, never written the old incarnation's instance.
	cluster := openCluster()
	fp := &fakeProvider{}
	fp.listHook = func() {
		if cluster.claimsReads == 0 {
			t.Error("List ran before the claims were read")
		}
	}
	NewHandler(fp, nil, nil, cluster).reconcileOnce(context.Background())
	if cluster.claimsReads != 1 {
		t.Fatalf("%d claim reads per tick, want 1", cluster.claimsReads)
	}
}

func TestReconcileOnce_IgnoresAnotherInstanceUnderTheClaimName(t *testing.T) {
	// A claim name outlives its instances: RunPod lists an EXITED pod until it is deleted, and a
	// deleted kubernetes Pod lists NotReady while it drains. Recording that id would lock the
	// claim out of its own instance, since an id is never replaced.
	claim := nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "ns-p"},
		Spec:       nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{UID: testPodUID}},
		Status:     nebulav1alpha1.NodeClaimStatus{Phase: nebulav1alpha1.NodeClaimProvisioning},
	}
	cluster := openCluster()
	cluster.claims = []nebulav1alpha1.NodeClaim{claim}
	fp := &fakeProvider{list: []provider.Instance{
		{ID: "i-new", ClaimName: "ns-p", State: provider.InstancePending},
		{ID: "i-old", ClaimName: "ns-p", State: provider.InstanceNotReady},
	}}
	h := NewHandler(fp, nil, nil, cluster)
	h.store(testPod("ns", "p"), "ns-p", "i-new", nil)

	h.reconcileOnce(context.Background())
	if len(cluster.patched) != 1 || cluster.patched[0].Status.InstanceID != "i-new" {
		t.Fatalf("patched %v, want the tracked instance i-new", cluster.patched)
	}
}

func TestReconcileOnce_IgnoresAClaimOfARecreatedPod(t *testing.T) {
	// DeletePod failed, so the old Pod's entry is still tracked when a recreated Pod's claim
	// takes the same name. The old instance must not be recorded on it.
	claim := nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "ns-p"},
		Spec:       nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{UID: "uid-new"}},
		Status:     nebulav1alpha1.NodeClaimStatus{Phase: nebulav1alpha1.NodeClaimProvisioning},
	}
	cluster := openCluster()
	cluster.claims = []nebulav1alpha1.NodeClaim{claim}
	fp := &fakeProvider{list: []provider.Instance{{ID: "i-old", ClaimName: "ns-p", State: provider.InstanceRunning}}}
	h := NewHandler(fp, nil, nil, cluster)
	h.store(testPod("ns", "p"), "ns-p", "i-old", nil)

	h.reconcileOnce(context.Background())
	if len(cluster.patched) != 0 {
		t.Fatalf("recorded %+v from the previous Pod's instance", cluster.patched[0].Status)
	}
}

func TestReconcileOnce_NotifiesPodsBeforeWritingClaims(t *testing.T) {
	// A slow or conflicting claim write must not hold up any Pod's status.
	fp := &fakeProvider{provisionID: "inst-1"}
	cluster := openCluster()
	h := NewHandler(fp, nil, nil, cluster)
	if err := h.CreatePod(context.Background(), testPod("default", "p1")); err != nil {
		t.Fatalf("CreatePod: %v", err)
	}
	var notified atomic.Bool
	h.NotifyPods(context.Background(), func(*corev1.Pod) { notified.Store(true) })
	cluster.claims = []nebulav1alpha1.NodeClaim{{
		ObjectMeta: metav1.ObjectMeta{Name: "default-p1"},
		Spec:       nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{UID: testPodUID}},
	}}
	cluster.patchHook = func() {
		if !notified.Load() {
			t.Error("a claim was written before the tracked Pods were notified")
		}
	}
	fp.list = []provider.Instance{{ID: "inst-1", ClaimName: "default-p1", State: provider.InstanceRunning}}

	h.reconcileOnce(context.Background())
	if len(cluster.patched) == 0 {
		t.Fatal("the claim was never recorded")
	}
}
