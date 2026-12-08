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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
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

// Only the instance the claim records gets an address, and an empty one never clears it.
func TestRecordEndpoint(t *testing.T) {
	for _, tc := range []struct {
		name, recorded, had, id, url, want string
		changed                            bool
	}{
		{name: "records", recorded: "i-1", id: "i-1", url: "https://a", want: "https://a", changed: true},
		{name: "no address", recorded: "i-1", id: "i-1", want: ""},
		{name: "another instance", recorded: "i-1", id: "i-2", url: "https://a", want: ""},
		{name: "kept", recorded: "i-1", had: "https://a", id: "i-1", want: "https://a"},
		{name: "unchanged", recorded: "i-1", had: "https://a", id: "i-1", url: "https://a", want: "https://a"},
		{name: "moved", recorded: "i-1", had: "https://a", id: "i-1", url: "https://b", want: "https://b", changed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nc := &nebulav1alpha1.NodeClaim{}
			nc.Status.InstanceID, nc.Status.Endpoint = tc.recorded, tc.had
			if got := recordEndpoint(nc, tc.id, tc.url); got != tc.changed || nc.Status.Endpoint != tc.want {
				t.Fatalf("recordEndpoint = %v, endpoint %q; want %v, %q", got, nc.Status.Endpoint, tc.changed, tc.want)
			}
		})
	}
}

// Ready follows the instance, an ending is written once and freezes the record, and another
// instance's report changes nothing.
func TestApplyObservation(t *testing.T) {
	nc := &nebulav1alpha1.NodeClaim{}
	nc.Status.InstanceID = "i-1"
	cond := func(typ string) *metav1.Condition { return meta.FindStatusCondition(nc.Status.Conditions, typ) }

	if applyObservation(nc, observation{instance: "i-2", state: provider.InstanceRunning}) {
		t.Fatal("another instance's report changed the claim")
	}
	if !applyObservation(nc, observation{instance: "i-1", state: provider.InstancePending}) ||
		cond(nebulav1alpha1.NodeClaimConditionReady).Reason != nebulav1alpha1.PodReasonInitializing {
		t.Fatalf("Ready = %+v, want False/Initializing", cond(nebulav1alpha1.NodeClaimConditionReady))
	}
	if !applyObservation(nc, observation{instance: "i-1", state: provider.InstanceRunning}) ||
		!meta.IsStatusConditionTrue(nc.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady) {
		t.Fatalf("Ready = %+v, want True", cond(nebulav1alpha1.NodeClaimConditionReady))
	}
	if applyObservation(nc, observation{instance: "i-1", state: provider.InstanceRunning}) {
		t.Fatal("an unchanged report changed the claim")
	}
	ended := observation{instance: "i-1", state: provider.InstanceTerminated,
		reason: nebulav1alpha1.PodReasonTerminated, message: "gone"}
	if !applyObservation(nc, ended) || nc.Status.Phase != nebulav1alpha1.NodeClaimTerminated ||
		cond(nebulav1alpha1.NodeClaimConditionReady).Reason != nebulav1alpha1.PodReasonTerminated {
		t.Fatalf("phase %q, Ready %+v; want Terminated, False/Terminated",
			nc.Status.Phase, cond(nebulav1alpha1.NodeClaimConditionReady))
	}
	if applyObservation(nc, observation{instance: "i-1", state: provider.InstanceRunning}) ||
		meta.IsStatusConditionTrue(nc.Status.Conditions, nebulav1alpha1.NodeClaimConditionReady) {
		t.Fatal("a later report revived an ended instance")
	}
}

// A claim ended from the Pod (CreatePod, DeletePod) keeps a live Ready reason; the Pod already
// reports the ending, so the claim must not rewrite it as that live state.
func TestApplyClaim_PodEndedClaimLeavesThePodAlone(t *testing.T) {
	st := &nebulav1alpha1.NodeClaimStatus{Phase: nebulav1alpha1.NodeClaimTerminated}
	meta.SetStatusCondition(&st.Conditions, metav1.Condition{
		Type: nebulav1alpha1.NodeClaimConditionReady, Status: metav1.ConditionFalse,
		Reason: nebulav1alpha1.PodReasonInitializing,
	})
	pod := &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodSucceeded, Reason: nebulav1alpha1.PodReasonTerminated}}

	applyClaim(pod, st, metav1.Now())
	if pod.Status.Phase != corev1.PodSucceeded || pod.Status.Reason != nebulav1alpha1.PodReasonTerminated {
		t.Fatalf("Pod became %s/%s, want it left Succeeded/Terminated", pod.Status.Phase, pod.Status.Reason)
	}
}
