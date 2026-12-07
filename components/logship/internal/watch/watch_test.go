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
	"k8s.io/client-go/tools/cache"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	"github.com/InftyAI/Nebula/pkg/util"
)

// sandboxPod is a Nebula sandbox Pod as it looks once the virtual kubelet has written the id back.
// Copied from a real one, including the two label domains: the nebula.inftyai.com markers this package
// reads by name, and the consumer's own tenant labels on a separate domain.
func sandboxPod(name, id string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "org-00000000-0000-4000-8000-000000000001",
			Labels: map[string]string{
				nebulav1alpha1.EnabledLabel:           nebulav1alpha1.EnabledValue,
				"nebula.inftyai.com/nodepool":         "modal",
				"nebula.inftyai.com/accelerator-type": "l4",
				"app":                                 "sandbox",
				"example.com/org-id":                  "o1",
				"example.com/team-id":                 "t1",
				"example.com/experiment-id":           "e1",
			},
			UID:         types.UID("uid-" + name),
			Annotations: map[string]string{nebulav1alpha1.InstanceIDAnnotation: id},
		},
		Spec: corev1.PodSpec{NodeSelector: map[string]string{nebulav1alpha1.ProviderLabel: "modal"}},
	}
}

func TestInstanceFor(t *testing.T) {
	t.Run("a provisioned pod ships", func(t *testing.T) {
		inst, ok := instanceFor(sandboxPod("exp-1-sandbox-0", "sb-abc123"))
		if !ok {
			t.Fatal("expected a shippable instance")
		}
		if inst.ID != "sb-abc123" || inst.Pod != "exp-1-sandbox-0" {
			t.Errorf("got %+v, want the instance id and the pod's own name", inst)
		}
		if inst.Labels["app"] != "sandbox" || inst.Labels["example.com/org-id"] != "o1" {
			t.Errorf("labels = %v, want the tenancy the consumer filters on", inst.Labels)
		}
	})

	// The one that matters: the annotation holds the PROVIDER's id, so this Pod offers an EC2 instance
	// id, and it must reach the fleet labelled as such. Handing it to another provider's reader would
	// fail every attempt and burn the restart budget doing it.
	t.Run("the provider travels with the id", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0", "i-0abc123def456")
		pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] = "aws"
		inst, ok := instanceFor(pod)
		if !ok {
			t.Fatal("expected a Pod on another provider to still be an instance")
		}
		if inst.Provider != "aws" {
			t.Errorf("Provider = %q, want the nodeSelector's value", inst.Provider)
		}
	})

	t.Run("not shippable yet or not ours", func(t *testing.T) {
		for name, mangle := range map[string]func(*corev1.Pod){
			"id not written back yet": func(p *corev1.Pod) { delete(p.Annotations, nebulav1alpha1.InstanceIDAnnotation) },
			"empty id":                func(p *corev1.Pod) { p.Annotations[nebulav1alpha1.InstanceIDAnnotation] = "" },
			"not placed yet":          func(p *corev1.Pod) { p.Spec.NodeSelector = nil },
			"not opted into nebula":   func(p *corev1.Pod) { delete(p.Labels, nebulav1alpha1.EnabledLabel) },
			"opted in with a typo":    func(p *corev1.Pod) { p.Labels[nebulav1alpha1.EnabledLabel] = "True" },
		} {
			t.Run(name, func(t *testing.T) {
				pod := sandboxPod("exp-1-sandbox-0", "sb-abc123")
				mangle(pod)
				if _, ok := instanceFor(pod); ok {
					t.Error("expected the Pod to be skipped")
				}
			})
		}
	})

	// The handler must not hold a piece of the informer's object: the cache is shared, and its copies
	// are not the watch's to keep.
	t.Run("labels are copied out of the cache", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0", "sb-abc123")
		inst, _ := instanceFor(pod)
		inst.Labels["app"] = "mutated"
		if pod.Labels["app"] != "sandbox" {
			t.Error("instanceFor aliased the Pod's label map")
		}
	})

	// A terminal Pod keeps shipping on purpose: the stream ends by itself, and dropping it here would
	// cut off the tail that says why the run ended.
	t.Run("a terminal pod still ships", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0", "sb-abc123")
		pod.Status.Phase = corev1.PodFailed
		if _, ok := instanceFor(pod); !ok {
			t.Error("expected a failed Pod's tail to still be shipped")
		}
	})
}

// modalRef is what a sandboxPod's instance is tracked under: the provider and the claim travel with
// the id, so a Forget names all three — see supervise.Ref.
func modalRef(pod *corev1.Pod, id string) supervise.Ref {
	return supervise.Ref{Provider: "modal", ID: id, Claim: util.ClaimName(pod.Namespace, pod.Name)}
}

// claimFor is the NodeClaim the placement controller creates for pod, as the dynamic client
// serves it.
func claimFor(pod *corev1.Pod) *unstructured.Unstructured {
	nc := &nebulav1alpha1.NodeClaim{
		TypeMeta:   metav1.TypeMeta{APIVersion: nebulav1alpha1.GroupVersion.String(), Kind: "NodeClaim"},
		ObjectMeta: metav1.ObjectMeta{Name: util.ClaimName(pod.Namespace, pod.Name)},
		Spec: nebulav1alpha1.NodeClaimSpec{PodRef: nebulav1alpha1.PodReference{
			Namespace: pod.Namespace, Name: pod.Name, UID: string(pod.UID),
		}},
	}
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(nc)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: obj}
}

func newDynamic(claims ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nodeClaims: "NodeClaimList"}, claims...)
}

// claimStore is the claim cache a Watcher reads when a test calls ensure without Run.
func claimStore(claims ...*unstructured.Unstructured) cache.Store {
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	for _, c := range claims {
		_ = store.Add(c)
	}
	return store
}

// recorder stands in for the Supervisor: the watch's contract is which calls it makes, not what the
// pipelines then do.
type recorder struct {
	mu      sync.Mutex
	ensured []string
	claims  []string
	forgot  []supervise.Ref
}

func (r *recorder) Ensure(inst supervise.Instance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ensured = append(r.ensured, inst.ID)
	r.claims = append(r.claims, inst.Claim)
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

func TestWatcherDrivesTheFleet(t *testing.T) {
	// Present before the watch starts, so it arrives through the initial list rather than an event.
	existing := sandboxPod("exp-1-sandbox-0", "sb-existing")
	client := fake.NewSimpleClientset(existing)
	pending := sandboxPod("exp-1-sandbox-1", "")
	dyn := newDynamic(claimFor(existing), claimFor(pending))
	rec := &recorder{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &Watcher{Client: client, Dynamic: dyn, Fleet: rec, Resync: time.Hour}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	// Possibly twice, once per informer: Ensure is idempotent, so a repeat is harmless.
	rec.waitFor(t, "the existing pod to be ensured", func() bool {
		return len(rec.ensured) > 0 && rec.ensured[0] == "sb-existing"
	})
	// The ordinary path: a Pod is created before it has an id, and gains one when Provision returns.
	delete(pending.Annotations, nebulav1alpha1.InstanceIDAnnotation)
	pods := client.CoreV1().Pods(pending.Namespace)
	if _, err := pods.Create(ctx, pending, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	provisioned := sandboxPod("exp-1-sandbox-1", "sb-new")
	if _, err := pods.Update(ctx, provisioned, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the update that carries the new id", func() bool {
		for _, id := range rec.ensured {
			if id == "sb-new" {
				return true
			}
		}
		return false
	})

	if err := pods.Delete(ctx, provisioned.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the delete to forget it", func() bool {
		return len(rec.forgot) == 1 && rec.forgot[0] == modalRef(provisioned, "sb-new")
	})

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run returned %v, want nil on cancellation", err)
	}
}

// Re-provisioning rewrites the annotation on the SAME Pod, so the instance it displaced never gets a
// delete event. Nothing else takes it out: an instance is forgotten by id, and every delete names the
// id the Pod carries now.
func TestAReplacedInstanceIsForgotten(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0", "sb-old")
	client := fake.NewSimpleClientset(pod)
	rec := &recorder{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &Watcher{Client: client, Dynamic: newDynamic(claimFor(pod)), Fleet: rec, Resync: time.Hour}
	go func() { _ = w.Run(ctx) }()
	rec.waitFor(t, "the first instance", func() bool {
		return len(rec.ensured) > 0 && rec.ensured[0] == "sb-old"
	})

	pods := client.CoreV1().Pods(pod.Namespace)
	if _, err := pods.Update(ctx, sandboxPod("exp-1-sandbox-0", "sb-new"), metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the replaced instance to be forgotten", func() bool {
		return len(rec.forgot) == 1 && rec.forgot[0] == modalRef(pod, "sb-old")
	})
	rec.waitFor(t, "the replacement to ship", func() bool {
		for _, id := range rec.ensured {
			if id == "sb-new" {
				return true
			}
		}
		return false
	})

	// And only the replacement is left to stop: forgetting sb-old twice would be harmless, but it would
	// mean the watch still believes the Pod owns it.
	if err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the delete", func() bool {
		return len(rec.forgot) == 2 && rec.forgot[1] == modalRef(pod, "sb-new")
	})
}

// An unchanged id must not be read as a replacement: the informer re-delivers the same Pod on every
// unrelated update and on every resync, and forgetting there would stop a healthy instance and then
// restart it from the beginning of its history.
func TestAnUnchangedIdIsNotAReplacement(t *testing.T) {
	w := &Watcher{Fleet: &recorder{}}
	pod := sandboxPod("pod", "")
	first := modalRef(pod, "sb-1")

	if old, ok := w.replace("ns/pod", first); ok {
		t.Errorf("first sighting displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", first); ok {
		t.Errorf("re-delivery displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", modalRef(pod, "sb-2")); !ok || old != first {
		t.Errorf("replacement displaced %v (ok=%t), want %v", old, ok, first)
	}
	// Not reachable through a Pod, whose nodeSelector cannot change. Asserted because the comparison is
	// on the whole Ref: an unchanged id is not by itself what makes this a re-delivery.
	if old, ok := w.replace("ns/pod", supervise.Ref{Provider: "aws", ID: "sb-2", Claim: first.Claim}); !ok || old.Provider != "modal" {
		t.Errorf("a second provider on the same id displaced %v (ok=%t), want the modal one", old, ok)
	}
}

// Instance Pod names are unique per org namespace, not per cluster: two orgs running the same
// experiment name would otherwise evict each other's instances.
func TestTwoOrgsCanRunTheSamePodName(t *testing.T) {
	a := sandboxPod("exp-1-sandbox-0", "sb-a")
	b := sandboxPod("exp-1-sandbox-0", "sb-b")
	b.Namespace = "org-00000000-0000-4000-8000-000000000002"
	w := &Watcher{Fleet: &recorder{}, claims: claimStore(claimFor(a), claimFor(b))}

	w.ensure(a)
	w.ensure(b)
	if got := w.Fleet.(*recorder).forgot; len(got) != 0 {
		t.Errorf("forgot %v, want nothing: these are different Pods", got)
	}
}

// The annotation is the Pod owner's to write, so a Pod is only shipped once the NodeClaim of its
// name serves exactly it. The name alone would not do: team/x-job and team-x/job derive one claim.
func TestAPodIsShippedOnlyForTheClaimThatServesIt(t *testing.T) {
	victim := sandboxPod("job", "sb-victim")
	victim.Namespace = "team-x"
	attacker := sandboxPod("x-job", "sb-victim")
	attacker.Namespace = "team"
	if util.ClaimName(victim.Namespace, victim.Name) != util.ClaimName(attacker.Namespace, attacker.Name) {
		t.Fatal("the two Pods must collide on the claim name for this test to mean anything")
	}

	for name, tc := range map[string]struct {
		pod    *corev1.Pod
		claims cache.Store
	}{
		"no claim yet":                         {pod: victim, claims: claimStore()},
		"another Pod's claim of the same name": {pod: attacker, claims: claimStore(claimFor(victim))},
		"a recreated Pod, old claim still there": {
			pod:    func() *corev1.Pod { p := victim.DeepCopy(); p.UID = "uid-recreated"; return p }(),
			claims: claimStore(claimFor(victim)),
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := &recorder{}
			w := &Watcher{Fleet: rec, claims: tc.claims}
			w.ensure(tc.pod)
			if len(rec.ensured) != 0 {
				t.Fatalf("shipped %v", rec.ensured)
			}
		})
	}

	t.Run("its own claim", func(t *testing.T) {
		rec := &recorder{}
		w := &Watcher{Fleet: rec, claims: claimStore(claimFor(victim))}
		w.ensure(victim)
		if len(rec.ensured) != 1 || rec.claims[0] != "team-x-job" {
			t.Fatalf("ensured %v for claims %v, want sb-victim for team-x-job", rec.ensured, rec.claims)
		}
	})
}

// A Pod seen before its claim is skipped, so the claim arriving must start it: nothing else would
// until the next resync, ten minutes later.
func TestAClaimArrivingLateStartsItsPod(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0", "sb-1")
	dyn := newDynamic()
	rec := &recorder{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &Watcher{Client: fake.NewSimpleClientset(pod), Dynamic: dyn, Fleet: rec, Resync: time.Hour}
	go func() { _ = w.Run(ctx) }()

	time.Sleep(50 * time.Millisecond)
	rec.mu.Lock()
	early := len(rec.ensured)
	rec.mu.Unlock()
	if early != 0 {
		t.Fatalf("shipped %d instances before the claim existed", early)
	}

	if _, err := dyn.Resource(nodeClaims).Create(ctx, claimFor(pod), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the claim to start its Pod", func() bool { return len(rec.ensured) > 0 })
}
