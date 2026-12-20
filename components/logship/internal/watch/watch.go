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

// Package watch turns the cluster's Nebula Pods into the instance set supervise runs, so the process
// finds its own work instead of being told one sandbox on the command line.
//
// It watches Pods rather than the NodeClaims the drain finalizer will read, because one Pod carries
// both halves of what a record needs: the provider's instance id on an annotation, and the tenant
// labels the consumer filters on. Reading them off two objects would mean joining them.
package watch

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	"github.com/InftyAI/Nebula/pkg/util"
)

// nodeClaims is the resource the instance is read from: the NodeClaim serving a Pod, which the
// virtual kubelet records the instance on and the Pod's owner cannot write.
var nodeClaims = nebulav1alpha1.GroupVersion.WithResource("nodeclaims")

// DefaultResync is how often the informer re-delivers the Pods it already has as updates. It is NOT a
// relist: nothing is fetched, so it cannot notice a Pod that disappeared. A dropped event is repaired
// only when the watch itself drops and the reflector re-lists, which is what synthesizes a missed
// delete.
//
// It is load-bearing for the other direction: an instance the fleet refused for want of capacity is
// retried by no other path, since Ensure on an already-tracked instance is a no-op.
const DefaultResync = 10 * time.Minute

// instanceFor decides whether a Pod is one to ship, and builds its Instance from the Pod's NodeClaim:
// the provider and the instance id both come from there, never from the Pod, so its owner cannot
// name another tenant's instance and receive its logs. A claim whose podRef UID is not this Pod's
// belongs to an earlier Pod of the same name. The id is the provider's own, so it travels with the
// provider: handed to another backend it would fail every attempt.
//
// Which providers can actually be read is not decided here. A Pod on one this build has no backend
// for is still an Instance, so the caller can say so; dropping it here would make it look identical
// to a Pod Nebula never placed.
//
// Phase is deliberately not consulted. An instance's stream ends on its own and supervise does not
// retry a stream that ended, so shipping a terminal Pod costs nothing; stopping at the terminal phase
// would instead cut the tail of the log off, which is the part that says why the run ended.
func instanceFor(pod *corev1.Pod, claim *nebulav1alpha1.NodeClaim) (supervise.Instance, bool) {
	if pod.Labels[nebulav1alpha1.EnabledLabel] != nebulav1alpha1.EnabledValue {
		return supervise.Instance{}, false
	}
	if claim == nil || claim.Spec.PodRef.UID != string(pod.UID) ||
		claim.Spec.Provider == "" || claim.Status.InstanceID == "" {
		return supervise.Instance{}, false
	}
	return supervise.Instance{
		Provider: claim.Spec.Provider,
		ID:       claim.Status.InstanceID,
		Pod:      pod.Name,
		// Cloned: the informer's object is shared cache state that no handler may retain a piece of,
		// and this map outlives the event that delivered it.
		Labels: maps.Clone(pod.Labels),
	}, true
}

// fleet is the subset of *supervise.Supervisor the watch drives, extracted so tests can assert on the
// calls without building real pipelines.
type fleet interface {
	Ensure(inst supervise.Instance)
	Forget(ref supervise.Ref)
}

// Watcher drives a fleet from the Pods of one cluster and their NodeClaims. Client, Claims and
// Fleet are required.
type Watcher struct {
	Client kubernetes.Interface
	// Claims reads NodeClaims, which have no generated clientset.
	Claims dynamic.Interface
	Fleet  fleet

	// Resync is the informer's relist interval; zero means DefaultResync.
	Resync time.Duration

	// Log matches supervise's, so cmd passes the same function to both. Nil is silent.
	Log func(msg string, keysAndValues ...any)

	// mu serializes every event of both informers. A claim event reads the Pod and starts its streams
	// under it, and the informer drops a Pod from its store before the delete is handled, so a claim
	// event can never start streams for a Pod whose delete has already run.
	mu sync.Mutex

	pods, claims cache.Store

	// shipped is the instance each Pod was last started for, keyed namespace/name because instance Pod
	// names repeat across the one-namespace-per-org layout. A delete forgets it: a re-provisioned claim
	// displaces the old instance without any event naming it (see ensure).
	shipped map[string]supervise.Ref
}

// Run watches until ctx is cancelled, and returns early only if the Pod cache never syncs.
//
// The selector is server-side, so the API server never sends this process a Pod that is not Nebula's.
// That matters at scale, and it also means removing the enabled label arrives here as a delete —
// which is the only way an already-shipping instance stops short of the Pod going away.
func (w *Watcher) Run(ctx context.Context) error {
	resync := w.Resync
	if resync <= 0 {
		resync = DefaultResync
	}
	factory := informers.NewSharedInformerFactoryWithOptions(w.Client, resync,
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = nebulav1alpha1.EnabledLabel + "=" + nebulav1alpha1.EnabledValue
		}))
	informer := factory.Core().V1().Pods().Informer()
	claimFactory := dynamicinformer.NewDynamicSharedInformerFactory(w.Claims, resync)
	claimInformer := claimFactory.ForResource(nodeClaims).Informer()
	w.pods, w.claims = informer.GetStore(), claimInformer.GetStore()

	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.syncPod(obj) },
		UpdateFunc: func(_, obj any) { w.syncPod(obj) },
		DeleteFunc: w.forget,
	}); err != nil {
		return fmt.Errorf("add pod handler: %w", err)
	}
	// The claim's update is usually the event that starts shipping: the id is recorded on it once
	// Provision returns, after the Pod exists.
	if _, err := claimInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { w.syncClaim(obj) },
		UpdateFunc: func(_, obj any) { w.syncClaim(obj) },
		DeleteFunc: w.forgetClaim,
	}); err != nil {
		return fmt.Errorf("add nodeclaim handler: %w", err)
	}

	factory.Start(ctx.Done())
	defer factory.Shutdown()
	claimFactory.Start(ctx.Done())
	defer claimFactory.Shutdown()
	// Waited on so that an API server that never answers is an error here rather than a process that
	// sits shipping nothing. The initial list arrives through AddFunc like any other event, so there
	// is nothing to read out of the store afterwards.
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced, claimInformer.HasSynced) {
		// It also returns false on a cancelled ctx, which is a shutdown during startup rather than a
		// failure -- and a routine one, since it polls every 100ms and a signal can beat the tick.
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("pod or nodeclaim cache did not sync")
	}

	<-ctx.Done()
	return nil
}

func (w *Watcher) syncPod(obj any) {
	if pod, ok := obj.(*corev1.Pod); ok {
		w.sync(pod.Namespace, pod.Name)
	}
}

func (w *Watcher) syncClaim(obj any) {
	if claim, ok := toClaim(obj); ok {
		w.sync(claim.Spec.PodRef.Namespace, claim.Spec.PodRef.Name)
	}
}

// sync ships the named Pod's instance once the Pod and its claim are both in the caches.
func (w *Watcher) sync(namespace, name string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	obj, ok, _ := w.pods.GetByKey(namespace + "/" + name)
	if !ok {
		return
	}
	claimObj, _, _ := w.claims.GetByKey(util.ClaimName(namespace, name))
	claim, _ := toClaim(claimObj)
	w.ensure(obj.(*corev1.Pod), claim)
}

// ensure starts the instance pod's claim names, stopping the one it displaced. Called with mu held.
func (w *Watcher) ensure(pod *corev1.Pod, claim *nebulav1alpha1.NodeClaim) {
	inst, ok := instanceFor(pod, claim)
	if !ok {
		return
	}
	if old, ok := w.replace(podKey(pod), inst.Ref()); ok {
		// This cuts the replaced instance's streams off mid-flight, losing whatever tail had not
		// shipped — the same loss the drain finalizer will close. Stopping it anyway: the Pod no longer
		// names that instance, so leaving it running ships two instances' output under one pod name,
		// and nothing else would ever take it out of the tracked set.
		w.log("this Pod's instance was replaced", "pod", pod.Name, "was", old.ID, "now", inst.ID)
		w.Fleet.Forget(old)
	}
	w.Fleet.Ensure(inst)
}

// forget stops the instance a Pod was started for when the Pod goes.
func (w *Watcher) forget(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if started := w.drop(podKey(pod)); started.ID != "" {
		w.Fleet.Forget(started)
	}
}

// forgetClaim stops the instance a deleted claim named. Its finalizer terminates that instance, and a
// Pod that outlives the claim (a bare one is kept) would otherwise keep it tracked; a recreated claim's
// add starts shipping again.
func (w *Watcher) forgetClaim(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	claim, ok := toClaim(obj)
	if !ok {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if started := w.drop(claim.Spec.PodRef.Namespace + "/" + claim.Spec.PodRef.Name); started.ID != "" {
		w.Fleet.Forget(started)
	}
}

// toClaim reads a NodeClaim out of the dynamic informer's unstructured object.
func toClaim(obj any) (*nebulav1alpha1.NodeClaim, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	var claim nebulav1alpha1.NodeClaim
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &claim); err != nil {
		return nil, false
	}
	return &claim, true
}

// replace records the instance now on this Pod and returns the one it displaced, if there was one.
// Called with mu held.
func (w *Watcher) replace(key string, ref supervise.Ref) (supervise.Ref, bool) {
	if w.shipped == nil {
		w.shipped = map[string]supervise.Ref{}
	}
	old := w.shipped[key]
	w.shipped[key] = ref
	// The whole Ref, not the id: a Pod that changed providers displaced the old one just as surely, and
	// comparing the pair covers that without a case for it.
	return old, old.ID != "" && old != ref
}

// drop stops tracking the Pod, returning the instance it was started for. Called with mu held.
func (w *Watcher) drop(key string) supervise.Ref {
	started := w.shipped[key]
	delete(w.shipped, key)
	return started
}

func podKey(pod *corev1.Pod) string { return pod.Namespace + "/" + pod.Name }

func (w *Watcher) log(msg string, kv ...any) {
	if w.Log != nil {
		w.Log(msg, kv...)
	}
}
