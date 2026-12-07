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
// A record needs two objects. The Pod carries the tenant labels the consumer filters on; the
// NodeClaim serving it carries the provider and the instance id, which the virtual kubelet records
// from the provider. Nothing the Pod's owner can write names the instance: an annotation would let
// a tenant name another tenant's instance and receive its logs under their own labels.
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
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	"github.com/InftyAI/Nebula/pkg/util"
)

// nodeClaims is the resource the instance id is read from.
var nodeClaims = nebulav1alpha1.GroupVersion.WithResource("nodeclaims")

// DefaultResync is how often the informer re-delivers the Pods it already has as updates. It is NOT a
// relist: nothing is fetched, so it cannot notice a Pod that disappeared. A dropped event is repaired
// only when the watch itself drops and the reflector re-lists, which is what synthesizes a missed
// delete.
//
// It is load-bearing for the other direction: an instance the fleet refused for want of capacity is
// retried by no other path, since Ensure on an already-tracked instance is a no-op.
const DefaultResync = 10 * time.Minute

// instanceFor decides whether a Pod is one to ship, and builds its Instance from the NodeClaim
// serving it. nc is the claim of the Pod's name, nil if there is none yet. The name alone proves
// nothing: it joins namespace and name with "-", so team/x-job and team-x/job derive the same one.
// The UID in podRef, written by the placement controller, is what pins the Pod.
//
// Which providers can actually be read is not decided here. A Pod on one this build has no backend
// for is still an Instance, so the caller can say so; dropping it here would make it look identical
// to a Pod Nebula never placed.
//
// Phase is deliberately not consulted. An instance's stream ends on its own and supervise does not
// retry a stream that ended, so shipping a terminal Pod costs nothing; stopping at the terminal phase
// would instead cut the tail of the log off, which is the part that says why the run ended.
func instanceFor(pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) (supervise.Instance, bool) {
	if pod.Labels[nebulav1alpha1.EnabledLabel] != nebulav1alpha1.EnabledValue || !serves(nc, pod) {
		return supervise.Instance{}, false
	}
	if nc.Spec.Provider == "" || nc.Status.InstanceID == "" {
		return supervise.Instance{}, false
	}
	return supervise.Instance{
		Provider: nc.Spec.Provider,
		ID:       nc.Status.InstanceID,
		Pod:      pod.Name,
		// Cloned: the informer's object is shared cache state that no handler may retain a piece of,
		// and this map outlives the event that delivered it.
		Labels: maps.Clone(pod.Labels),
	}, true
}

func serves(nc *nebulav1alpha1.NodeClaim, pod *corev1.Pod) bool {
	if nc == nil {
		return false
	}
	ref := nc.Spec.PodRef
	return ref.UID == string(pod.UID) && ref.Namespace == pod.Namespace && ref.Name == pod.Name
}

// fleet is the subset of *supervise.Supervisor the watch drives, extracted so tests can assert on the
// calls without building real pipelines.
type fleet interface {
	Ensure(inst supervise.Instance)
	Forget(ref supervise.Ref)
}

// Watcher drives a fleet from the Pods of one cluster. Client, Dynamic and Fleet are required.
type Watcher struct {
	Client  kubernetes.Interface
	Dynamic dynamic.Interface
	Fleet   fleet

	// Resync is the informer's relist interval; zero means DefaultResync.
	Resync time.Duration

	// Log matches supervise's, so cmd passes the same function to both. Nil is silent.
	Log func(msg string, keysAndValues ...any)

	// events serializes ensure and forget across the two informers; mu guards shipped alone.
	events sync.Mutex
	mu     sync.Mutex

	// shipped is the instance each Pod was last started for, keyed namespace/name because instance Pod
	// names repeat across the one-namespace-per-org layout.
	//
	// It exists to notice a REPLACED instance: re-provisioning gives the claim a new id, so the one it
	// displaced gets no delete event of its own, and nothing else would ever forget it — a delete
	// only ever names the instance the claim carries now.
	//
	// The Pod's UID rides along so a recreated Pod's entry survives the old one's delete, which can
	// arrive after the new Pod was already started.
	shipped map[string]shippedEntry

	// pods and claims are the informer caches, set by Run before either informer starts.
	pods, claims cache.Store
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
	claimFactory := dynamicinformer.NewDynamicSharedInformerFactory(w.Dynamic, resync)
	claimInformer := claimFactory.ForResource(nodeClaims).Informer()
	w.pods, w.claims = informer.GetStore(), claimInformer.GetStore()

	// The instance id lands on the claim, not the Pod, so a claim update is what starts most Pods.
	if _, err := claimInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.claimChanged,
		UpdateFunc: func(_, obj any) { w.claimChanged(obj) },
	}); err != nil {
		return fmt.Errorf("add nodeclaim handler: %w", err)
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { w.ensure(obj) },
		// Ensure on update too: resync re-delivers Pods as updates, which is what retries an
		// instance the fleet refused.
		UpdateFunc: func(_, obj any) { w.ensure(obj) },
		DeleteFunc: w.forget,
	}); err != nil {
		return fmt.Errorf("add pod handler: %w", err)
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

func (w *Watcher) ensure(obj any) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	// Serialized with forget, and from the cache rather than the event: the two informers deliver
	// independently, so a claim event can carry a Pod whose delete was already handled, and streams
	// started for it would have no delete left to stop them.
	w.events.Lock()
	defer w.events.Unlock()
	if w.pods != nil {
		cur, exists, err := w.pods.GetByKey(podKey(pod))
		if err != nil || !exists {
			return
		}
		if pod, ok = cur.(*corev1.Pod); !ok {
			return
		}
	}
	inst, ok := instanceFor(pod, w.claimOf(pod))
	if !ok {
		return
	}
	if old, ok := w.replace(podKey(pod), pod.UID, inst.Ref()); ok {
		// This cuts the replaced instance's streams off mid-flight, losing whatever tail had not
		// shipped — the same loss the drain finalizer will close. Stopping it anyway: the Pod no longer
		// claims that instance, so leaving it running ships two instances' output under one pod name,
		// and nothing else would ever take it out of the tracked set.
		w.log("this Pod's instance was replaced", "pod", pod.Name, "was", old.ID, "now", inst.ID)
		w.Fleet.Forget(old)
	}
	w.Fleet.Ensure(inst)
}

// claimOf returns the cached NodeClaim of pod's name, nil if there is none.
func (w *Watcher) claimOf(pod *corev1.Pod) *nebulav1alpha1.NodeClaim {
	obj, exists, err := w.claims.GetByKey(util.ClaimName(pod.Namespace, pod.Name))
	if err != nil || !exists {
		return nil
	}
	nc, _ := toClaim(obj)
	return nc
}

func (w *Watcher) claimChanged(obj any) {
	nc, ok := toClaim(obj)
	if !ok {
		return
	}
	pod, exists, err := w.pods.GetByKey(nc.Spec.PodRef.Namespace + "/" + nc.Spec.PodRef.Name)
	if err != nil || !exists {
		return
	}
	w.ensure(pod)
}

func toClaim(obj any) (*nebulav1alpha1.NodeClaim, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return nil, false
	}
	var nc nebulav1alpha1.NodeClaim
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &nc); err != nil {
		return nil, false
	}
	return &nc, true
}

// forget stops an instance when its Pod goes.
//
// Both the instance its claim names now and the one this Pod was started for, because they differ
// exactly when the claim update that changed the id is the event that got dropped. Forgetting
// something nothing was started for is a no-op, so the union is free and the alternative leaks.
func (w *Watcher) forget(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	w.events.Lock()
	defer w.events.Unlock()
	started := w.drop(podKey(pod), pod.UID)
	if nc := w.claimOf(pod); serves(nc, pod) && nc.Status.InstanceID != "" {
		if on := (supervise.Ref{Provider: nc.Spec.Provider, ID: nc.Status.InstanceID}); on != started {
			w.Fleet.Forget(on)
		}
	}
	if started.ID != "" {
		w.Fleet.Forget(started)
	}
}

type shippedEntry struct {
	ref supervise.Ref
	uid types.UID
}

// replace records the instance now on this Pod and returns the one it displaced, if there was one.
// An entry of another UID is a previous incarnation's, whose instance is displaced just the same.
func (w *Watcher) replace(key string, uid types.UID, ref supervise.Ref) (supervise.Ref, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.shipped == nil {
		w.shipped = map[string]shippedEntry{}
	}
	old := w.shipped[key].ref
	w.shipped[key] = shippedEntry{ref: ref, uid: uid}
	// The whole Ref, not the id: a Pod that changed providers displaced the old one just as surely, and
	// comparing the pair covers that without a case for it.
	return old, old.ID != "" && old != ref
}

// drop stops tracking the Pod, returning the instance it was started for. Only that incarnation's:
// an entry of another UID belongs to the Pod that replaced it.
func (w *Watcher) drop(key string, uid types.UID) supervise.Ref {
	w.mu.Lock()
	defer w.mu.Unlock()
	s, ok := w.shipped[key]
	if !ok || s.uid != uid {
		return supervise.Ref{}
	}
	delete(w.shipped, key)
	return s.ref
}

func podKey(pod *corev1.Pod) string { return pod.Namespace + "/" + pod.Name }

func (w *Watcher) log(msg string, kv ...any) {
	if w.Log != nil {
		w.Log(msg, kv...)
	}
}
