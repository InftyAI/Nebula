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
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
)

func TestCountNodeClaims(t *testing.T) {
	claim := func(name string, phase nebulav1alpha1.NodeClaimPhase) *nebulav1alpha1.NodeClaim {
		nc := newClaim(name, name, "default", "uid-"+name, "fake")
		nc.Spec.Accelerator, nc.Spec.Region = "L4:1", "eu-north-1"
		nc.Status.Phase = phase
		return nc
	}
	_, c := newClaimReconciler(t, []client.Object{
		claim("a", nebulav1alpha1.NodeClaimRunning), claim("b", nebulav1alpha1.NodeClaimRunning), claim("c", nebulav1alpha1.NodeClaimPending),
		// Not rewritten yet: counted under its current name, not as a series of its own.
		claim("d", nebulav1alpha1.NodeClaimAllocatedDeprecated),
	})

	got, err := CountNodeClaims(c)(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	l4 := metrics.Labels{Provider: "fake", Region: "eu-north-1", Accelerator: "L4", AcceleratorCount: 1}
	want := map[string]int{"Running": 3, "Pending": 1}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want one count per phase %v", got, want)
	}
	for _, s := range got {
		if s.Labels != l4 || s.N != want[s.Phase] {
			t.Errorf("got %+v, want %d %s claims of %+v", s, want[s.Phase], s.Phase, l4)
		}
	}
}
