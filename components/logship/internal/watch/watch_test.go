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

// sandboxPod is a Nebula sandbox Pod, copied from a real one, including the two label domains: the
// nebula.inftyai.com markers this package reads by name, and the consumer's own tenant labels.
func sandboxPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "org-00000000-0000-4000-8000-000000000001",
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

// claimOf is the NodeClaim the placement controller creates for pod, with the instance id the
// virtual kubelet records once the provider reports it ("" for none yet).
func claimOf(pod *corev1.Pod, id string) *nebulav1alpha1.NodeClaim {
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

func unstructuredOf(nc *nebulav1alpha1.NodeClaim) *unstructured.Unstructured {
	obj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(nc)
	if err != nil {
		panic(err)
	}
	return &unstructured.Unstructured{Object: obj}
}

func newDynamic(claims ...*nebulav1alpha1.NodeClaim) *dynamicfake.FakeDynamicClient {
	objs := make([]runtime.Object, 0, len(claims))
	for _, nc := range claims {
		objs = append(objs, unstructuredOf(nc))
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{nodeClaims: "NodeClaimList"}, objs...)
}

// claimStore is the claim cache a Watcher reads when a test calls ensure without Run.
func claimStore(claims ...*nebulav1alpha1.NodeClaim) cache.Store {
	store := cache.NewStore(cache.MetaNamespaceKeyFunc)
	for _, nc := range claims {
		_ = store.Add(unstructuredOf(nc))
	}
	return store
}

func TestInstanceFor(t *testing.T) {
	t.Run("a provisioned pod ships", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		inst, ok := instanceFor(pod, claimOf(pod, "sb-abc123"))
		if !ok {
			t.Fatal("expected a shippable instance")
		}
		if inst.ID != "sb-abc123" || inst.Provider != "modal" || inst.Pod != "exp-1-sandbox-0" {
			t.Errorf("got %+v, want the claim's instance and provider, and the pod's own name", inst)
		}
		if inst.Labels["app"] != "sandbox" || inst.Labels["example.com/org-id"] != "o1" {
			t.Errorf("labels = %v, want the tenancy the consumer filters on", inst.Labels)
		}
	})

	// The one that matters: nothing the Pod's owner writes may name the instance.
	t.Run("the pod cannot name the instance", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		pod.Annotations = map[string]string{nebulav1alpha1.InstanceIDAnnotation: "sb-someone-else"}
		pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] = "aws"
		inst, ok := instanceFor(pod, claimOf(pod, "sb-own"))
		if !ok || inst.ID != "sb-own" || inst.Provider != "modal" {
			t.Errorf("got %+v, want the claim's sb-own on modal", inst)
		}
	})

	// team/x-job and team-x/job derive one claim name; only the claim's UID tells them apart.
	victim := sandboxPod("job")
	victim.Namespace = "team-x"
	attacker := sandboxPod("x-job")
	attacker.Namespace = "team"
	if util.ClaimName(victim.Namespace, victim.Name) != util.ClaimName(attacker.Namespace, attacker.Name) {
		t.Fatal("the two Pods must collide on the claim name for this test to mean anything")
	}

	t.Run("not shippable yet or not ours", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		recreated := pod.DeepCopy()
		recreated.UID = "uid-recreated"
		for name, tc := range map[string]struct {
			pod *corev1.Pod
			nc  *nebulav1alpha1.NodeClaim
		}{
			"no claim yet":                           {pod: pod},
			"id not recorded yet":                    {pod: pod, nc: claimOf(pod, "")},
			"another Pod's claim of the same name":   {pod: attacker, nc: claimOf(victim, "sb-victim")},
			"a recreated Pod, old claim still there": {pod: recreated, nc: claimOf(pod, "sb-old")},
			"not opted into nebula": {
				pod: func() *corev1.Pod { p := pod.DeepCopy(); delete(p.Labels, nebulav1alpha1.EnabledLabel); return p }(),
				nc:  claimOf(pod, "sb-1"),
			},
			"opted in with a typo": {
				pod: func() *corev1.Pod { p := pod.DeepCopy(); p.Labels[nebulav1alpha1.EnabledLabel] = "True"; return p }(),
				nc:  claimOf(pod, "sb-1"),
			},
		} {
			t.Run(name, func(t *testing.T) {
				if inst, ok := instanceFor(tc.pod, tc.nc); ok {
					t.Errorf("shipped %+v, want the Pod skipped", inst)
				}
			})
		}
	})

	// The handler must not hold a piece of the informer's object: the cache is shared, and its copies
	// are not the watch's to keep.
	t.Run("labels are copied out of the cache", func(t *testing.T) {
		pod := sandboxPod("exp-1-sandbox-0")
		inst, _ := instanceFor(pod, claimOf(pod, "sb-abc123"))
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
		if _, ok := instanceFor(pod, claimOf(pod, "sb-abc123")); !ok {
			t.Error("expected a failed Pod's tail to still be shipped")
		}
	})
}

// modalRef is what an instance on Modal is tracked under: the provider travels with the id, so a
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

func (r *recorder) has(id string) bool {
	for _, got := range r.ensured {
		if got == id {
			return true
		}
	}
	return false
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
	// Present before the watch starts, so it arrives through the initial lists rather than an event.
	existing := sandboxPod("exp-1-sandbox-0")
	pending := sandboxPod("exp-1-sandbox-1")
	client := fake.NewSimpleClientset(existing, pending)
	dyn := newDynamic(claimOf(existing, "sb-existing"), claimOf(pending, ""))
	rec := &recorder{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &Watcher{Client: client, Dynamic: dyn, Fleet: rec, Resync: time.Hour}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()

	rec.waitFor(t, "the existing pod to be ensured", func() bool { return rec.has("sb-existing") })

	// The ordinary path: the claim exists before it has an id, and gains one from the provider.
	if _, err := dyn.Resource(nodeClaims).Update(ctx, unstructuredOf(claimOf(pending, "sb-new")),
		metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the claim update that carries the new id", func() bool { return rec.has("sb-new") })

	if err := client.CoreV1().Pods(pending.Namespace).Delete(ctx, pending.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the delete to forget it", func() bool {
		return len(rec.forgot) == 1 && rec.forgot[0] == modalRef("sb-new")
	})

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run returned %v, want nil on cancellation", err)
	}
}

// Re-provisioning gives the SAME Pod's claim a new id, so the instance it displaced never gets a
// delete event. Nothing else takes it out: a delete only names the id the claim carries now.
func TestAReplacedInstanceIsForgotten(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	dyn := newDynamic(claimOf(pod, "sb-old"))
	rec := &recorder{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := &Watcher{Client: fake.NewSimpleClientset(pod), Dynamic: dyn, Fleet: rec, Resync: time.Hour}
	go func() { _ = w.Run(ctx) }()
	rec.waitFor(t, "the first instance", func() bool { return rec.has("sb-old") })

	if _, err := dyn.Resource(nodeClaims).Update(ctx, unstructuredOf(claimOf(pod, "sb-new")),
		metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the replaced instance to be forgotten", func() bool {
		return len(rec.forgot) == 1 && rec.forgot[0] == modalRef("sb-old")
	})
	rec.waitFor(t, "the replacement to ship", func() bool { return rec.has("sb-new") })

	// And only the replacement is left to stop: forgetting sb-old twice would be harmless, but it would
	// mean the watch still believes the Pod owns it.
	if err := w.Client.CoreV1().Pods(pod.Namespace).Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	rec.waitFor(t, "the delete", func() bool {
		return len(rec.forgot) == 2 && rec.forgot[1] == modalRef("sb-new")
	})
}

// A Pod seen before its claim is skipped, so the claim arriving must start it: nothing else would
// until the next resync, ten minutes later. Driven handler by handler, so the order is certain.
func TestAClaimArrivingLateStartsItsPod(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	pods := cache.NewStore(cache.MetaNamespaceKeyFunc)
	_ = pods.Add(pod)
	claims := claimStore()
	rec := &recorder{}
	w := &Watcher{Fleet: rec, pods: pods, claims: claims}

	w.ensure(pod)
	if len(rec.ensured) != 0 {
		t.Fatalf("shipped %v before the claim existed", rec.ensured)
	}

	nc := unstructuredOf(claimOf(pod, "sb-1"))
	_ = claims.Add(nc)
	w.claimChanged(nc)
	if !rec.has("sb-1") {
		t.Fatalf("ensured %v, want the claim's arrival to start sb-1", rec.ensured)
	}
}

// An unchanged id must not be read as a replacement: the informers re-deliver the same objects on
// every unrelated update and on every resync, and forgetting there would stop a healthy instance and
// then restart it from the beginning of its history.
func TestAnUnchangedIdIsNotAReplacement(t *testing.T) {
	w := &Watcher{Fleet: &recorder{}}
	first := modalRef("sb-1")

	if old, ok := w.replace("ns/pod", "uid-1", first); ok {
		t.Errorf("first sighting displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", "uid-1", first); ok {
		t.Errorf("re-delivery displaced %v, want nothing", old)
	}
	if old, ok := w.replace("ns/pod", "uid-1", modalRef("sb-2")); !ok || old != first {
		t.Errorf("replacement displaced %v (ok=%t), want %v", old, ok, first)
	}
	// Asserted because the comparison is on the whole Ref: an unchanged id is not by itself what makes
	// this a re-delivery.
	if old, ok := w.replace("ns/pod", "uid-1", supervise.Ref{Provider: "aws", ID: "sb-2"}); !ok || old.Provider != "modal" {
		t.Errorf("a second provider on the same id displaced %v (ok=%t), want the modal one", old, ok)
	}
}

// Instance Pod names are unique per org namespace, not per cluster: two orgs running the same
// experiment name would otherwise evict each other's instances.
func TestTwoOrgsCanRunTheSamePodName(t *testing.T) {
	a := sandboxPod("exp-1-sandbox-0")
	b := sandboxPod("exp-1-sandbox-0")
	b.Namespace = "org-00000000-0000-4000-8000-000000000002"
	b.UID = "uid-b"
	rec := &recorder{}
	w := &Watcher{Fleet: rec, claims: claimStore(claimOf(a, "sb-a"), claimOf(b, "sb-b"))}

	w.ensure(a)
	w.ensure(b)
	if len(rec.forgot) != 0 || len(rec.ensured) != 2 {
		t.Errorf("ensured %v, forgot %v, want both shipped and nothing forgotten", rec.ensured, rec.forgot)
	}
}

// Deleting a Pod that never passed the claim check must not stop anyone's streams, though it
// derives the real owner's claim name and its claim names the owner's instance.
func TestDeletingARejectedPodForgetsNothing(t *testing.T) {
	victim := sandboxPod("job")
	victim.Namespace = "team-x"
	attacker := sandboxPod("x-job")
	attacker.Namespace = "team"
	rec := &recorder{}
	w := &Watcher{Fleet: rec, claims: claimStore(claimOf(victim, "sb-victim"))}

	w.ensure(victim)
	w.ensure(attacker)
	w.forget(attacker)
	if len(rec.ensured) != 1 || len(rec.forgot) != 0 {
		t.Fatalf("ensured %v, forgot %v, want only the victim shipped and nothing forgotten", rec.ensured, rec.forgot)
	}
}

// A claim event can hand ensure a Pod whose delete was already handled. Starting it then would
// leave streams no delete event remains to stop.
func TestAPodAlreadyGoneIsNotStarted(t *testing.T) {
	pod := sandboxPod("exp-1-sandbox-0")
	rec := &recorder{}
	w := &Watcher{Fleet: rec, claims: claimStore(claimOf(pod, "sb-1")), pods: cache.NewStore(cache.MetaNamespaceKeyFunc)}

	w.ensure(pod)
	if len(rec.ensured) != 0 {
		t.Fatalf("started %v for a Pod no longer in the cache", rec.ensured)
	}
}

// A recreated Pod can be started before the old incarnation's delete arrives. That delete must
// not stop the new Pod's streams, which would then restart from the beginning and ship twice.
func TestAnOldIncarnationsDeleteSparesItsReplacement(t *testing.T) {
	old := sandboxPod("exp-1-sandbox-0")
	recreated := old.DeepCopy()
	recreated.UID = "uid-recreated"
	rec := &recorder{}
	w := &Watcher{Fleet: rec, claims: claimStore(claimOf(old, "sb-old"))}
	w.ensure(old)

	w.claims = claimStore(claimOf(recreated, "sb-new"))
	w.ensure(recreated)
	w.forget(old)

	if len(rec.forgot) != 1 || rec.forgot[0] != modalRef("sb-old") {
		t.Fatalf("forgot %v, want only the old incarnation's sb-old", rec.forgot)
	}
	w.forget(recreated)
	if len(rec.forgot) != 2 || rec.forgot[1] != modalRef("sb-new") {
		t.Fatalf("forgot %v, want the replacement's own delete to stop sb-new", rec.forgot)
	}
}
