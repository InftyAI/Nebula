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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
)

// teardownLabels is the candidate label set of a claim built by newClaim with provider "fake":
// nothing else is set, so every other label renders as the placeholder.
var teardownLabels = prometheus.Labels{
	"provider": "fake", "region": "none", "capacity_type": "none", "accelerator": "none", "accelerator_count": "none",
}

// Teardown is timed from the Pod's deletion request, which goes with the Pod, so the claim must
// record it the first time it sees the Pod deleting, and never move it after. The Pod's
// deletionTimestamp is the graceful deadline, so the request is that minus the grace period.
func TestMarkPhase_RecordsWhenTeardownBegan(t *testing.T) {
	deleted := metav1.NewTime(time.Now().Add(-time.Minute).Truncate(time.Second))
	deadline := metav1.NewTime(deleted.Add(30 * time.Second))
	pod := newPod("p1", "default", "uid-1", corev1.PodRunning)
	pod.Finalizers = []string{"test.nebula.inftyai.com/hold"} // lets the fake client hold a deleting Pod
	pod.DeletionTimestamp = &deadline
	pod.DeletionGracePeriodSeconds = ptr.To[int64](30)
	nc := newClaim("c1", "p1", "default", "uid-1", "fake")
	nc.Status.Phase = nebulav1alpha1.NodeClaimRunning
	r, c := newClaimReconciler(t, []client.Object{pod, nc})

	reconcileClaim(t, r, "c1")
	got := getClaim(t, c, "c1")
	if got.Status.Phase != nebulav1alpha1.NodeClaimRunning || got.Status.Reason != nebulav1alpha1.NodeClaimReasonTerminating ||
		got.Status.TerminatingAt == nil || !got.Status.TerminatingAt.Equal(&deleted) {
		t.Fatalf("phase %q, reason %q, terminatingAt %v; want Running, Terminating since %v",
			got.Status.Phase, got.Status.Reason, got.Status.TerminatingAt, deleted)
	}

	earlier := metav1.NewTime(deleted.Add(-time.Hour))
	got.Status.TerminatingAt = &earlier
	if err := c.Status().Update(t.Context(), got); err != nil {
		t.Fatal(err)
	}
	reconcileClaim(t, r, "c1")
	if again := getClaim(t, c, "c1"); !again.Status.TerminatingAt.Equal(&earlier) {
		t.Errorf("terminatingAt rewritten to %v; it must keep the first value", again.Status.TerminatingAt)
	}
}

// The finalizer's release ends the teardown, observed once; a claim that never saw its Pod
// deleting (an instance that ended on its own) has no start and is not timed.
func TestReleaseFinalizer_ObservesTeardown(t *testing.T) {
	metrics.TeardownDuration.Reset()

	timed := newClaim("c1", "p1", "default", "uid-1", "fake")
	began := metav1.NewTime(time.Now().Add(-90 * time.Second))
	timed.Status.TerminatingAt = &began
	deleteClaim(t, timed)
	untimed := newClaim("c2", "p2", "default", "uid-2", "fake")
	deleteClaim(t, untimed)
	r, _ := newClaimReconciler(t, []client.Object{timed, untimed}, &fakeProvider{name: "fake"})

	reconcileClaim(t, r, "c1")
	reconcileClaim(t, r, "c2")

	n, sum := histStats(t, metrics.TeardownDuration, teardownLabels)
	if n != 1 || sum < 90 || sum > 120 {
		t.Fatalf("teardown samples = %d, sum = %.1fs; want one sample of about 90s", n, sum)
	}
}
