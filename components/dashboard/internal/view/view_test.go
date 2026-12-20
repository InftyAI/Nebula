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

package view

import (
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
	"github.com/InftyAI/Nebula/pkg/provider"
)

func claim(name, prov, region, accel, pool string, phase nebulav1alpha1.NodeClaimPhase, price, cost string) nebulav1alpha1.NodeClaim {
	return nebulav1alpha1.NodeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: name, CreationTimestamp: metav1.NewTime(time.Unix(1000, 0))},
		Spec: nebulav1alpha1.NodeClaimSpec{
			PodRef:   nebulav1alpha1.PodReference{Namespace: "ns", Name: name},
			Provider: prov, Region: region, Accelerator: accel, PoolRef: pool,
		},
		Status: nebulav1alpha1.NodeClaimStatus{Phase: phase, PriceUSDPerHour: price, EstimatedCostUSD: cost},
	}
}

func TestBuildCountsOnlyWhatAccrues(t *testing.T) {
	// Running while its Pod is deleted: still burning, shown as Terminating.
	b := claim("b", "aws", "us-east-1", "H100:8", "gpu", nebulav1alpha1.NodeClaimRunning, "2.0", "1")
	b.Status.Reason = nebulav1alpha1.NodeClaimReasonTerminating
	in := Inputs{Claims: []nebulav1alpha1.NodeClaim{
		claim("a", "aws", "us-east-1", "H100:8", "gpu", nebulav1alpha1.NodeClaimRunning, "98.0", "10"),
		b,
		// Pending holds no instance yet: live, but not burning.
		claim("c", "modal", "us", "H100:1", "gpu", nebulav1alpha1.NodeClaimPending, "3.9", ""),
		// Failed is history: listed, but neither counted live nor summed into spend.
		claim("d", "modal", "us", "H100:1", "gpu", nebulav1alpha1.NodeClaimFailed, "3.9", "5"),
		// Unpriced must not burn as free.
		claim("e", "runpod", "US-TX-3", "A100:1", "gpu", nebulav1alpha1.NodeClaimRunning, "", ""),
	}}
	s := Build(time.Unix(2000, 0), in)
	o := s.Overview
	if o.Instances != 4 || o.ByStatus["Failed"] != 0 || o.ByStatus["Allocated"] != 2 || o.ByStatus["Terminating"] != 1 {
		t.Errorf("instances = %d, byPhase = %v", o.Instances, o.ByStatus)
	}
	if o.BurnUSDPerHour != 100 {
		t.Errorf("burn = %v, want 100", o.BurnUSDPerHour)
	}
	if o.EstimatedUSD != 11 {
		t.Errorf("estimated = %v, want 11: Failed claim d must not count", o.EstimatedUSD)
	}
	if o.Unpriced != 1 {
		t.Errorf("unpriced = %d, want 1", o.Unpriced)
	}
	if len(s.Instances) != 5 {
		t.Errorf("listed %d instances, want all 5", len(s.Instances))
	}
	for _, inst := range s.Instances {
		if inst.Name == "e" && inst.PriceUSDPerHour != nil {
			t.Errorf("unpriced claim rendered price %v", *inst.PriceUSDPerHour)
		}
	}
	if got := o.ByProvider[0]; got.Key != "aws" || got.Instances != 2 || got.BurnUSDPerHour != 100 {
		t.Errorf("top provider = %+v", got)
	}
	for _, b := range o.ByProvider {
		if b.Key == "runpod" && (b.BurnUSDPerHour != 0 || b.Unpriced != 1) {
			t.Errorf("runpod = %+v, want $0 with 1 unpriced", b)
		}
	}
}

func TestBuildProvidersMergeSources(t *testing.T) {
	ready := corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "nebula-aws", Labels: map[string]string{names.ProviderLabel: "aws"}},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	pool := nebulav1alpha1.NodePool{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu"},
		Spec:       nebulav1alpha1.NodePoolSpec{Providers: []nebulav1alpha1.ProviderSpec{{Name: "aws"}, {Name: "runpod"}}},
		Status: nebulav1alpha1.NodePoolStatus{Conditions: []metav1.Condition{{
			Type: nebulav1alpha1.NodePoolConditionReady, Status: metav1.ConditionFalse, Reason: nebulav1alpha1.ReasonUnknownProvider,
		}}},
	}
	s := Build(time.Now(), Inputs{
		Nodes:     []corev1.Node{ready},
		Pools:     []nebulav1alpha1.NodePool{pool},
		Auth:      map[string]string{"aws": AuthFailing},
		Offerings: map[string][]provider.Offering{"aws": {{AcceleratorType: "H100", GPUCount: 8, PricePerHour: 98}}},
	})
	if len(s.Providers) != 2 {
		t.Fatalf("providers = %+v", s.Providers)
	}
	aws, runpod := s.Providers[0], s.Providers[1]
	if !aws.Registered || !aws.NodeReady || aws.Auth != AuthFailing || len(aws.Offerings) != 1 {
		t.Errorf("aws = %+v", aws)
	}
	// Named by a pool but with no virtual node: the misconfiguration the page exists to show.
	if runpod.Registered || runpod.Auth != AuthUnknown || len(runpod.Pools) != 1 {
		t.Errorf("runpod = %+v", runpod)
	}
	if s.Overview.ProvidersReady != 1 || s.Overview.PoolsReady != 0 || s.Pools[0].ReadyReason != nebulav1alpha1.ReasonUnknownProvider {
		t.Errorf("overview = %+v, pool = %+v", s.Overview, s.Pools[0])
	}
}

func TestBuildClustersAndWaiting(t *testing.T) {
	gated := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "w", Namespace: "ns", Labels: map[string]string{names.PoolLabel: "gpu"}},
		Spec:       corev1.PodSpec{SchedulingGates: []corev1.PodSchedulingGate{{Name: names.ProviderSelectionGate}}},
	}
	placed := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "ns"}}
	s := Build(time.Now(), Inputs{
		Claims: []nebulav1alpha1.NodeClaim{
			// The kubernetes provider never prices a claim: that is untracked, not unpriced.
			claim("k", provider.ProviderKubernetes, "us-west-2", "H100:1", "gpu", nebulav1alpha1.NodeClaimRunning, "", ""),
			// A final claim still belongs to the cluster: it is counted.
			claim("t", provider.ProviderKubernetes, "us-west-2", "H100:1", "gpu", nebulav1alpha1.NodeClaimFailed, "", ""),
			// Same region on another provider must not count toward the cluster.
			claim("a", "aws", "us-west-2", "H100:1", "gpu", nebulav1alpha1.NodeClaimRunning, "4", ""),
		},
		Clusters: []Cluster{{Name: "usw2", Region: "us-west-2"}, {Name: "use1", Region: "us-east-1"}},
		Pods:     []corev1.Pod{gated, placed},
	})
	if s.Clusters[0].Instances != 2 || s.Clusters[1].Instances != 0 {
		t.Errorf("clusters = %+v", s.Clusters)
	}
	if o := s.Overview; o.Unpriced != 0 || o.Untracked != 1 || o.BurnUSDPerHour != 4 {
		t.Errorf("overview unpriced = %d, untracked = %d, burn = %v; want 0, 1, 4 (the aws claim)", o.Unpriced, o.Untracked, o.BurnUSDPerHour)
	}
	if len(s.Waiting) != 1 || s.Waiting[0].Name != "w" || s.Waiting[0].Pool != "gpu" {
		t.Errorf("waiting = %+v", s.Waiting)
	}
}

func TestBuildReadsADeprecatedBoundClaimAsAllocated(t *testing.T) {
	// Written before both renames and not yet migrated by the manager: Running, shown as Allocated.
	at := metav1.NewTime(time.Unix(1500, 0))
	old := claim("a", "aws", "us-east-1", "H100:1", "gpu", nebulav1alpha1.NodeClaimBoundDeprecated, "4", "")
	old.Status.ProvisionedAt = &at
	s := Build(time.Unix(2000, 0), Inputs{Claims: []nebulav1alpha1.NodeClaim{old}})
	if s.Overview.ByStatus["Allocated"] != 1 || s.Overview.BurnUSDPerHour != 4 {
		t.Errorf("byPhase = %v, burn = %v", s.Overview.ByStatus, s.Overview.BurnUSDPerHour)
	}
	if got := s.Instances[0].AllocatedAt; got == nil || !got.Equal(at.Time) {
		t.Errorf("allocatedAt = %v, want %v", got, at.Time)
	}
}

func TestBuildPricesKubernetesFromOpenCost(t *testing.T) {
	now := time.Unix(100_000, 0)
	provisioned := metav1.NewTime(now.Add(-2 * time.Hour))
	k := claim("org-a-train-0", provider.ProviderKubernetes, "us-east-1", "L4:1", "gpu", nebulav1alpha1.NodeClaimRunning, "", "")
	k.Spec.PodRef.Namespace = "org-a"
	k.Status.AllocatedAt = &provisioned
	missing := claim("org-a-other", provider.ProviderKubernetes, "us-east-1", "L4:1", "gpu", nebulav1alpha1.NodeClaimRunning, "", "")
	missing.Spec.PodRef.Namespace = "org-a"
	// Final: no end time to stop the clock at, so it is never priced.
	done := claim("org-a-done", provider.ProviderKubernetes, "us-east-1", "L4:1", "gpu", nebulav1alpha1.NodeClaimFailed, "", "")
	done.Spec.PodRef.Namespace = "org-a"
	fresh := claim("org-a-new", provider.ProviderKubernetes, "us-east-1", "L4:1", "gpu", nebulav1alpha1.NodeClaimRunning, "", "")
	fresh.Spec.PodRef.Namespace = "org-a"
	fresh.CreationTimestamp = metav1.NewTime(now.Add(-30 * time.Minute))
	var asked []string
	s := Build(now, Inputs{
		Claims:   []nebulav1alpha1.NodeClaim{k, missing, done, fresh},
		Clusters: []Cluster{{Name: "use1", Region: "us-east-1"}},
		ExternalCost: func(cluster, ns, pod string) (float64, bool) {
			asked = append(asked, cluster+"/"+ns+"/"+pod)
			return 0.6, pod != "org-a-other"
		},
	})
	if asked[0] != "use1/org-a/org-a-train-0" {
		t.Errorf("looked up %v; want the claim's cluster, namespace and name", asked)
	}
	for _, i := range s.Instances {
		switch i.Name {
		case "org-a-train-0":
			// $0.60/h for the two hours since it was provisioned.
			if !i.CostTracked || i.CostSource != CostSourceOpenCost || *i.PriceUSDPerHour != 0.6 || i.EstimatedCostUSD < 1.199 || i.EstimatedCostUSD > 1.201 {
				t.Errorf("priced claim = %+v", i)
			}
		case "org-a-new":
			// No allocatedAt (the manager does not set it on claims it does not price): from creation.
			if i.EstimatedCostUSD < 0.299 || i.EstimatedCostUSD > 0.301 {
				t.Errorf("unprovisioned claim accrued %v, want $0.30 (30m at $0.60/h)", i.EstimatedCostUSD)
			}
		case "org-a-other", "org-a-done":
			if i.CostTracked || i.PriceUSDPerHour != nil {
				t.Errorf("%s must stay untracked: %+v", i.Name, i)
			}
		}
	}
	if o := s.Overview; o.BurnUSDPerHour < 1.199 || o.BurnUSDPerHour > 1.201 || o.Untracked != 1 {
		t.Errorf("overview = burn %v, opencost %v, untracked %d", o.BurnUSDPerHour, o.OpenCostUSDPerHour, o.Untracked)
	}
}

func TestPoolCountsItsWaitingPods(t *testing.T) {
	gate := []corev1.PodSchedulingGate{{Name: names.ProviderSelectionGate}}
	pod := func(name, pool string) corev1.Pod {
		return corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Labels: map[string]string{names.PoolLabel: pool}},
			Spec: corev1.PodSpec{SchedulingGates: gate}}
	}
	s := Build(time.Now(), Inputs{
		Pools: []nebulav1alpha1.NodePool{{ObjectMeta: metav1.ObjectMeta{Name: "gpu"}}, {ObjectMeta: metav1.ObjectMeta{Name: "cpu"}}},
		Claims: []nebulav1alpha1.NodeClaim{
			claim("a", "aws", "us-east-1", "H100:1", "gpu", nebulav1alpha1.NodeClaimRunning, "1", ""),
			// Placed but not up yet: an instance, but not yet running.
			claim("b", "aws", "us-east-1", "H100:1", "gpu", nebulav1alpha1.NodeClaimPending, "1", ""),
		},
		Pods: []corev1.Pod{pod("w1", "gpu"), pod("w2", "gpu"), pod("w3", "other")},
	})
	got := map[string][3]int{}
	for _, p := range s.Pools {
		got[p.Name] = [3]int{p.Allocated, p.Instances, p.Waiting}
	}
	if got["gpu"] != [3]int{1, 2, 2} || got["cpu"] != [3]int{0, 0, 0} {
		t.Errorf("pools (bound, instances, waiting) = %v; want gpu (1, 2, 2), cpu (0, 0, 0)", got)
	}
}
