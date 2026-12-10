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
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
)

// unallocated serves one gated Pod's claim recording inst-1 without capacity since recorded,
// as Provision leaves it, with the provider listing list.
func unallocated(
	recorded time.Time, list ...provider.Instance,
) (*Handler, *fakeCluster, *recordingBlocklist, *fakeProvider) {
	pod := testPod("default", "p1")
	c := openCluster()
	c.pods = map[string]*corev1.Pod{key("default", "p1"): pod}
	c.stored = map[string]*nebulav1alpha1.NodeClaim{"default-p1": {
		ObjectMeta: metav1.ObjectMeta{Name: "default-p1", CreationTimestamp: metav1.NewTime(recorded)},
		Spec: nebulav1alpha1.NodeClaimSpec{
			Provider: "fake", CapacityType: nebulav1alpha1.CapacitySpot, Region: "us-east-1",
			PodRef: nebulav1alpha1.PodReference{Namespace: "default", Name: "p1", UID: testPodUID},
		},
		Status: nebulav1alpha1.NodeClaimStatus{
			InstanceID: "inst-1", Phase: nebulav1alpha1.NodeClaimProvisioning,
			Conditions: []metav1.Condition{{
				Type: nebulav1alpha1.NodeClaimConditionReady, Status: metav1.ConditionFalse,
				Reason: reasonProvisioning, LastTransitionTime: metav1.NewTime(recorded),
			}},
		},
	}}
	fp := &fakeProvider{list: list}
	bl := &recordingBlocklist{}
	return NewHandler(fp, nil, bl, c), c, bl, fp
}

func instance(state provider.InstanceState) provider.Instance {
	return provider.Instance{ID: "inst-1", ClaimName: "default-p1", State: state, Region: "us-east-1"}
}

// The gated Pod is untracked, so the poll loop settles its claim from List: capacity
// committed allocates it, a refusal or a lost instance ends it, and waiting changes nothing.
func TestPoll_SettlesUnallocatedClaims(t *testing.T) {
	longAgo := time.Now().Add(-time.Hour)
	refused := instance(provider.InstanceFailed)
	refused.Err = fmt.Errorf("%w: karpenter could not launch a node", provider.ErrNoCapacity)
	stray := instance(provider.InstancePending)
	stray.ID = "inst-2"

	for name, tc := range map[string]struct {
		recorded  time.Time
		list      []provider.Instance
		phase     nebulav1alpha1.NodeClaimPhase
		reason    string
		blocked   bool
		unwritten bool
	}{
		"capacity committed": {
			recorded: longAgo, list: []provider.Instance{instance(provider.InstancePending)},
			phase: nebulav1alpha1.NodeClaimAllocated, reason: reasonInitializing,
		},
		"still waiting for capacity": {
			recorded: longAgo, list: []provider.Instance{instance(provider.InstanceProvisioning)}, unwritten: true,
		},
		"refused": {
			recorded: longAgo, list: []provider.Instance{refused},
			phase: nebulav1alpha1.NodeClaimTerminated, reason: reasonProvisionFailed, blocked: true,
		},
		"ended": {
			recorded: longAgo, list: []provider.Instance{instance(provider.InstanceTerminated)},
			phase: nebulav1alpha1.NodeClaimTerminated, reason: reasonTerminated,
		},
		"gone": {
			recorded: longAgo, phase: nebulav1alpha1.NodeClaimTerminated, reason: reasonTerminated,
		},
		"a stray under the claim's name is not its instance": {
			recorded: longAgo, list: []provider.Instance{stray},
			phase: nebulav1alpha1.NodeClaimTerminated, reason: reasonTerminated,
		},
		"missing from a List that may not have caught up": {
			recorded: time.Now(), unwritten: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, c, bl, fp := unallocated(tc.recorded, tc.list...)
			fp.classifyScope = provider.BlockScope{Deny: provider.DenyRegion, Region: "us-east-1"}

			h.reconcileOnce(context.Background())

			if tc.unwritten {
				if len(c.patched) != 0 {
					t.Fatalf("patched %+v, want the claim left as it was", c.patched[0].Status)
				}
				return
			}
			got := c.stored["default-p1"]
			ready := meta.FindStatusCondition(got.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady)
			if got.Status.Phase != tc.phase || ready == nil || ready.Reason != tc.reason {
				t.Fatalf("phase %q, Ready %+v; want %q with reason %s", got.Status.Phase, ready, tc.phase, tc.reason)
			}
			if blocked := bl.calls > 0; blocked != tc.blocked {
				t.Fatalf("blocked = %v, want %v", blocked, tc.blocked)
			}
			if tc.blocked && provider.TierOf(fp.classifyErr) != nebulav1alpha1.CapacitySpot {
				t.Fatalf("classified %v without the claim's Spot tier", fp.classifyErr)
			}
		})
	}
}

// A refusal needs the Pod for its block. Ending the claim without one would send the next
// attempt straight back to the candidate that refused, so the claim waits for a readable Pod.
func TestPoll_RefusalWaitsForTheBlock(t *testing.T) {
	refused := instance(provider.InstanceFailed)
	refused.Err = errors.New("no capacity")
	h, c, bl, _ := unallocated(time.Now().Add(-time.Hour), refused)
	c.pods = nil

	h.reconcileOnce(context.Background())

	if len(c.patched) != 0 || bl.calls != 0 {
		t.Fatalf("patched %d, blocked %d; want the claim left for the next tick", len(c.patched), bl.calls)
	}
}

// Provision marks an instance without capacity as Provisioning, which dates it for
// TestPoll_SettlesUnallocatedClaims's "missing" cases.
func TestProvision_MarksAnUnreservedInstanceProvisioning(t *testing.T) {
	pod := testPod("default", "p1")
	h := NewHandler(&fakeProvider{provisionID: "inst-1"}, nil, nil, openCluster())

	if _, err := provisionClaim(h, pod); !errors.Is(err, ErrNotAllocated) {
		t.Fatalf("Provision = %v, want ErrNotAllocated", err)
	}
	got := h.cluster.(*fakeCluster).stored["default-p1"]
	ready := meta.FindStatusCondition(got.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady)
	if ready == nil || ready.Reason != reasonProvisioning || ready.LastTransitionTime.IsZero() {
		t.Fatalf("Ready = %+v, want Provisioning with the time it was recorded", ready)
	}
}
