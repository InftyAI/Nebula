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

package watch

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	"github.com/InftyAI/Nebula/pkg/util"
)

const testNamespace = "org-00000000-0000-4000-8000-000000000001"

// sandboxPod is a Nebula sandbox Pod, copied from a real one including the two label domains: the
// nebula.inftyai.com markers this package reads by name, and the consumer's own tenant labels.
func sandboxPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: testNamespace,
			UID:       types.UID("uid-" + name),
			Labels: map[string]string{
				nebulav1alpha1.EnabledLabel:           nebulav1alpha1.EnabledValue,
				"nebula.inftyai.com/nodepool":         "modal",
				"nebula.inftyai.com/accelerator-type": "l4",
				"app":                                 "sandbox",
				"example.com/org-id":                  "o1",
				"example.com/team-id":                 "t1",
				"example.com/experiment-id":           "e1",
			},
		},
		Spec: corev1.PodSpec{NodeSelector: map[string]string{nebulav1alpha1.ProviderLabel: "modal"}},
	}
}

// claimFor is the NodeClaim serving pod, with the instance id the virtual kubelet recorded; "" is a
// claim Provision has not answered yet.
func claimFor(pod *corev1.Pod, id string) *nebulav1alpha1.NodeClaim {
	return &nebulav1alpha1.NodeClaim{
		TypeMeta:   metav1.TypeMeta{APIVersion: nebulav1alpha1.GroupVersion.String(), Kind: "NodeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: util.ClaimName(pod.Namespace, pod.Name)},
		Spec: nebulav1alpha1.NodeClaimSpec{
			Provider: "modal",
			PodRef:   nebulav1alpha1.PodReference{Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID)},
		},
		Status: nebulav1alpha1.NodeClaimStatus{InstanceID: id},
	}
}

func TestInstanceFor(t *testing.T) {
	t.Run("a provisioned pod ships", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		inst, ok := instanceFor(pod, claimFor(pod, "sb-abc123"))
		if !ok {
			t.Fatal("expected a shippable instance")
		}
		if inst.ID != "sb-abc123" || inst.Provider != "modal" || inst.Pod != "exp-1-sandbox-0" {
			t.Errorf("got %+v, want the claim's provider and id, and the pod's own name", inst)
		}
		if inst.Labels["app"] != "sandbox" || inst.Labels["example.com/org-id"] != "o1" {
			t.Errorf("labels = %v, want the tenancy the consumer filters on", inst.Labels)
		}
	})

	// The id is the provider's own, so it must reach the fleet under the provider that minted it, which
	// the claim names. Nothing on the Pod does.
	t.Run("the provider comes from the claim", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] = "modal"
		claim := claimFor(pod, "i-0abc123def456")
		claim.Spec.Provider = "aws"
		inst, ok := instanceFor(pod, claim)
		if !ok || inst.Provider != "aws" {
			t.Errorf("got %+v (ok=%t), want the claim's provider", inst, ok)
		}
	})

	t.Run("not shippable yet or not ours", func(t *testing.T) {
		for name, mangle := range map[string]func(*corev1.Pod, *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim{
			"no claim": func(*corev1.Pod, *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim { return nil },
			"id not recorded yet": func(_ *corev1.Pod, c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
				c.Status.InstanceID = ""
				return c
			},
			"claim of an earlier pod": func(_ *corev1.Pod, c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
				c.Spec.PodRef.UID = "uid-earlier"
				return c
			},
			"claim without a provider": func(_ *corev1.Pod, c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
				c.Spec.Provider = ""
				return c
			},
			"not opted into nebula": func(p *corev1.Pod, c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
				delete(p.Labels, nebulav1alpha1.EnabledLabel)
				return c
			},
			"opted in with a typo": func(p *corev1.Pod, c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
				p.Labels[nebulav1alpha1.EnabledLabel] = "True"
				return c
			},
		} {
			t.Run(name, func(t *testing.T) {
				pod := sandboxPod("exp-1-sandbox-0")
				claim := mangle(pod, claimFor(pod, "sb-abc123"))
				if _, ok := instanceFor(pod, claim); ok {
					t.Error("expected the Pod to be skipped")
				}
			})
		}
	})

	// The handler must not hold a piece of the informer's object: the cache is shared, and its copies
	// are not the watch's to keep.
	t.Run("labels are copied out of the cache", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		inst, _ := instanceFor(pod, claimFor(pod, "sb-abc123"))
		inst.Labels["app"] = "mutated"
		if pod.Labels["app"] != "sandbox" {
			t.Error("instanceFor aliased the Pod's label map")
		}
	})

	// A terminal Pod keeps shipping on purpose: the stream ends by itself, and dropping it here would
	// cut off the tail that says why the run ended.
	t.Run("a terminal pod still ships", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		pod.Status.Phase = corev1.PodFailed
		if _, ok := instanceFor(pod, claimFor(pod, "sb-abc123")); !ok {
			t.Error("expected a failed Pod's tail to still be shipped")
		}
	})
}

// modalRef is what a sandboxPod's instance is tracked under: the provider travels with the id, so a
// Forget names both — see supervise.Ref.
func modalRef(id string) supervise.Ref {
	return supervise.Ref{Provider: "modal", ID: id}
}

// recorder stands in for the Supervisor: the watch's contract is which calls it makes, not what the
// pipelines then do.
type recorder struct {
	mu      sync.Mutex
	ensured []string
	forgot  []supervise.Ref
}

func (r *recorder) Ensure(inst supervise.Instance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensured = append(r.ensured, inst.ID)
}

func (r *recorder) Forget(ref supervise.Ref) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.forgot = append(r.forgot, ref)
}

func (r *recorder) waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r.mu.Lock()
		ok := cond()
		r.mu.Unlock()
		if ok {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	t.Fatalf("timed out waiting for %s (ensured=%v forgot=%v)", what, r.ensured, r.forgot)
}

// cluster is a fake API server holding Pods and NodeClaims, with a watcher running against it.
type cluster struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	kube   *fake.Clientset
	claims *dynamicfake.FakeDynamicClient
	rec    *recorder
	done   chan error
}

func runWatcher(t *testing.T, pods []*corev1.Pod, claims []*nebulav1alpha1.NodeClaim) *cluster {
	t.Helper()
	objs := make([]runtime.Object, 0, len(pods))
	for _, p := range pods {
		objs = append(objs, p)
	}
	claimObjs := make([]runtime.Object, 0, len(claims))
	for _, c := range claims {
		claimObjs = append(claimObjs, toUnstructured(t, c))
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c := &cluster{
		t: t, ctx: ctx, cancel: cancel, rec: &recorder{}, done: make(chan error, 1),
		kube: fake.NewSimpleClientset(objs...),
		claims: dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{nodeClaims: "NodeClaimList"}, claimObjs...),
	}
	w := &Watcher{Client: c.kube, Claims: c.claims, Fleet: c.rec, Resync: time.Hour}
	go func() { c.done <- w.Run(ctx) }()
	return c
}

func toUnstructured(t *testing.T, claim *nebulav1alpha1.NodeClaim) *unstructured.Unstructured {
	t.Helper()
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(claim)
	if err != nil {
		t.Fatal(err)
	}
	return &unstructured.Unstructured{Object: obj}
}

func (c *cluster) createPod(pod *corev1.Pod) {
	if _, err := c.kube.CoreV1().Pods(pod.Namespace).Create(c.ctx, pod, metav1.CreateOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) deletePod(pod *corev1.Pod) {
	if err := c.kube.CoreV1().Pods(pod.Namespace).Delete(c.ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) createClaim(claim *nebulav1alpha1.NodeClaim) {
	if _, err := c.claims.Resource(nodeClaims).Create(c.ctx, toUnstructured(c.t, claim), metav1.CreateOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func (c *cluster) updateClaim(claim *nebulav1alpha1.NodeClaim) {
	if _, err := c.claims.Resource(nodeClaims).Update(c.ctx, toUnstructured(c.t, claim), metav1.UpdateOptions{}); err != nil {
		c.t.Fatal(err)
	}
}

func TestWatcherDrivesTheFleet(t *testing.T) {
	// Present before the watch starts, so they arrive through the initial lists rather than events.
	existing := sandboxPod("exp-1-sandbox-0")
	c := runWatcher(t, []*corev1.Pod{existing}, []*nebulav1alpha1.NodeClaim{claimFor(existing, "sb-existing")})
	c.rec.waitFor(t, "the existing pod to be ensured", func() bool {
		return slices.Contains(c.rec.ensured, "sb-existing")
	})

	// The ordinary path: the Pod and its claim exist before Provision answers, and the claim gains the
	// id when it does.
	pending := sandboxPod("exp-1-sandbox-1")
	c.createPod(pending)
	c.createClaim(claimFor(pending, ""))
	c.updateClaim(claimFor(pending, "sb-new"))
	c.rec.waitFor(t, "the claim update that carries the new id", func() bool {
		return slices.Contains(c.rec.ensured, "sb-new")
	})

	c.deletePod(pending)
	c.rec.waitFor(t, "the delete to forget it", func() bool {
		return len(c.rec.forgot) == 1 && c.rec.forgot[0] == modalRef("sb-new")
	})

	c.cancel()
	if err := <-c.done; err != nil {
		t.Errorf("Run returned %v, want nil on cancellation", err)
	}
}

// Re-provisioning records a new id on the SAME claim, so the instance it displaced never gets a delete
// event. Nothing else would take it out.
func TestAReplacedInstanceIsForgotten(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	c := runWatcher(t, []*corev1.Pod{pod}, []*nebulav1alpha1.NodeClaim{claimFor(pod, "sb-old")})
	c.rec.waitFor(t, "the first instance", func() bool {
		return slices.Contains(c.rec.ensured, "sb-old")
	})

	c.updateClaim(claimFor(pod, "sb-new"))
	c.rec.waitFor(t, "the replaced instance to be forgotten", func() bool {
		return len(c.rec.forgot) == 1 && c.rec.forgot[0] == modalRef("sb-old")
	})
	c.rec.waitFor(t, "the replacement to ship", func() bool {
		return slices.Contains(c.rec.ensured, "sb-new")
	})

	// And only the replacement is left to stop: forgetting sb-old twice would be harmless, but it would
	// mean the watch still believes the Pod owns it.
	c.deletePod(pod)
	c.rec.waitFor(t, "the delete", func() bool {
		return len(c.rec.forgot) == 2 && c.rec.forgot[1] == modalRef("sb-new")
	})
}

// A claim deleted under a live Pod takes its instance down with it, so the instance stops shipping.
func TestADeletedClaimIsForgotten(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	c := runWatcher(t, []*corev1.Pod{pod}, []*nebulav1alpha1.NodeClaim{claimFor(pod, "sb-1")})
	c.rec.waitFor(t, "the instance", func() bool { return slices.Contains(c.rec.ensured, "sb-1") })

	if err := c.claims.Resource(nodeClaims).Delete(c.ctx, claimFor(pod, "").Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	c.rec.waitFor(t, "the claim's delete to forget it", func() bool {
		return len(c.rec.forgot) == 1 && c.rec.forgot[0] == modalRef("sb-1")
	})
	// Nothing is left for the Pod's own delete to stop.
	c.deletePod(pod)
	time.Sleep(200 * time.Millisecond)
	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()
	if len(c.rec.forgot) != 1 {
		t.Errorf("forgot %v, want sb-1 once", c.rec.forgot)
	}
}

// A claim event after its Pod's delete starts nothing: nothing would ever stop it.
func TestAClaimEventAfterThePodsDeleteStartsNothing(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	c := runWatcher(t, []*corev1.Pod{pod}, []*nebulav1alpha1.NodeClaim{claimFor(pod, "sb-1")})
	c.rec.waitFor(t, "the instance", func() bool { return slices.Contains(c.rec.ensured, "sb-1") })

	c.deletePod(pod)
	c.rec.waitFor(t, "the delete", func() bool { return len(c.rec.forgot) == 1 })
	c.updateClaim(claimFor(pod, "sb-2"))
	time.Sleep(200 * time.Millisecond) // the claim event's handler, which must find no Pod
	c.rec.mu.Lock()
	defer c.rec.mu.Unlock()
	if slices.Contains(c.rec.ensured, "sb-2") {
		t.Errorf("ensured %v: a deleted Pod's claim started an instance", c.rec.ensured)
	}
}

// An unchanged id must not be read as a replacement: the informers re-deliver the same objects on every
// unrelated update and on every resync, and forgetting there would stop a healthy instance and then
// restart it from the beginning of its history.
func TestAnUnchangedIdIsNotAReplacement(t *testing.T) {
	w := &Watcher{Fleet: &recorder{}}
	first := modalRef("sb-1")

	if old, ok := w.replace("ns/pod", first); ok {
		t.Errorf("first sighting displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", first); ok {
		t.Errorf("re-delivery displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", modalRef("sb-2")); !ok || old != first {
		t.Errorf("replacement displaced %v (ok=%t), want %v", old, ok, first)
	}
	// Asserted because the comparison is on the whole Ref: an unchanged id is not by itself what makes
	// this a re-delivery.
	if old, ok := w.replace("ns/pod", supervise.Ref{Provider: "aws", ID: "sb-2"}); !ok || old.Provider != "modal" {
		t.Errorf("a second provider on the same id displaced %v (ok=%t), want the modal one", old, ok)
	}
}

// Instance Pod names are unique per org namespace, not per cluster: two orgs running the same
// experiment name would otherwise evict each other's instances.
func TestTwoOrgsCanRunTheSamePodName(t *testing.T) {
	w := &Watcher{Fleet: &recorder{}}
	a := sandboxPod("exp-1-sandbox-0")
	b := sandboxPod("exp-1-sandbox-0")
	b.Namespace = "org-00000000-0000-4000-8000-000000000002"

	w.ensure(a, claimFor(a, "sb-a"))
	w.ensure(b, claimFor(b, "sb-b"))
	if got := w.Fleet.(*recorder).forgot; len(got) != 0 {
		t.Errorf("forgot %v, want nothing: these are different Pods", got)
	}
}
