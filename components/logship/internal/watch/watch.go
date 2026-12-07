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
// It watches Pods, because one Pod carries both halves of what a record needs: the provider's
// instance id on an annotation, and the tenant labels the consumer filters on. The annotation is
// the Pod owner's to edit, though, so a Pod also needs the NodeClaim serving it (see servingClaim),
// and the provider must confirm that claim owns the id before a line ships (see
// provider.Provider.Owns). Without both, a tenant could name another tenant's instance and receive
// its logs under their own labels.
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

// nodeClaims is the resource servingClaim reads.
var nodeClaims = nebulav1alpha1.GroupVersion.WithResource("nodeclaims")

// The keys a Pod's identity is read from are Nebula's own (nebulav1alpha1): EnabledLabel and
// InstanceIDAnnotation, and ProviderLabel, which is a spec.nodeSelector key rather than a label, as
// it is what routes the Pod to a provider's virtual node. Taken from Nebula's API, so they cannot
// drift from what its placement controller and virtual kubelet write. They are NOT the domain of
// the tenant labels, which belong to the consumer and ride along in instanceFor's clone unread.

// DefaultResync is how often the informer re-delivers the Pods it already has as updates. It is NOT a
// relist: nothing is fetched, so it cannot notice a Pod that disappeared. A dropped event is repaired
// only when the watch itself drops and the reflector re-lists, which is what synthesizes a missed
// delete.
//
// It is load-bearing for the other direction: an instance the fleet refused for want of capacity is
// retried by no other path, since Ensure on an already-tracked instance is a no-op.
const DefaultResync = 10 * time.Minute

// instanceFor decides whether a Pod is one to ship, and builds its Instance.
//
// Reading the provider off the nodeSelector is not a formality: nebulav1alpha1.InstanceIDAnnotation holds *the
// provider's* id, so it is a sandbox id on one Pod and an EC2 instance id on the next, and an id
// handed to the wrong backend fails every attempt and spends the whole restart budget doing it. The
// nodeSelector is also the only place to read it — nothing on the Pod's labels names the provider.
//
// Which providers can actually be read is not decided here. A Pod on one this build has no backend
// for is still an Instance, so the caller can say so; dropping it here would make it look identical
// to a Pod Nebula never placed.
//
// Phase is deliberately not consulted. An instance's stream ends on its own and supervise does not
// retry a stream that ended, so shipping a terminal Pod costs nothing; stopping at the terminal phase
// would instead cut the tail of the log off, which is the part that says why the run ended.
func instanceFor(pod *corev1.Pod) (supervise.Instance, bool) {
	if pod.Labels[nebulav1alpha1.EnabledLabel] != nebulav1alpha1.EnabledValue {
		return supervise.Instance{}, false
	}
	provider := pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel]
	if provider == "" {
		return supervise.Instance{}, false
	}
	id := pod.Annotations[nebulav1alpha1.InstanceIDAnnotation]
	if id == "" {
		return supervise.Instance{}, false
	}
	return supervise.Instance{
		Provider: provider,
		ID:       id,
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

// Watcher drives a fleet from the Pods of one cluster. Client, Dynamic and Fleet are required.
type Watcher struct {
	Client  kubernetes.Interface
	Dynamic dynamic.Interface
	Fleet   fleet

	// Resync is the informer's relist interval; zero means DefaultResync.
	Resync time.Duration

	// Log matches supervise's, so cmd passes the same function to both. Nil is silent.
	Log func(msg string, keysAndValues ...any)

	mu sync.Mutex

	// shipped is the instance each Pod was last started for, keyed namespace/name because instance Pod
	// names repeat across the one-namespace-per-org layout.
	//
	// It exists to notice a REPLACED instance: re-provisioning rewrites the annotation in place, so the
	// one it displaced gets no delete event of its own, and nothing else would ever forget it — a delete
	// only ever names the instance the Pod carries now.
	shipped map[string]supervise.Ref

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

	// A Pod seen before its claim was skipped, so the claim's arrival is what starts it.
	if _, err := claimInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    w.claimChanged,
		UpdateFunc: func(_, obj any) { w.claimChanged(obj) },
	}); err != nil {
		return fmt.Errorf("add nodeclaim handler: %w", err)
	}
	if _, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) { w.ensure(obj) },
		// Ensure on update too, and not as a refresh: the id is absent at CREATE and written when
		// Provision returns one, so for most instances the update IS the event that starts shipping.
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
	inst, ok := instanceFor(pod)
	if !ok {
		return
	}
	if inst.Claim, ok = w.servingClaim(pod); !ok {
		return
	}
	if old, ok := w.replace(podKey(pod), inst.Ref()); ok {
		// This cuts the replaced instance's streams off mid-flight, losing whatever tail had not
		// shipped — the same loss the drain finalizer will close. Stopping it anyway: the Pod no longer
		// claims that instance, so leaving it running ships two instances' output under one pod name,
		// and nothing else would ever take it out of the tracked set.
		w.log("this Pod's instance was replaced", "pod", pod.Name, "was", old.ID, "now", inst.ID)
		w.Fleet.Forget(old)
	}
	w.Fleet.Ensure(inst)
}

// servingClaim returns the name of the NodeClaim serving pod, false if none does yet. The name
// alone proves nothing: it joins namespace and name with "-", so team/x-job and team-x/job derive
// the same one. The UID in podRef, written by the placement controller, is what pins the Pod.
func (w *Watcher) servingClaim(pod *corev1.Pod) (string, bool) {
	name := util.ClaimName(pod.Namespace, pod.Name)
	obj, exists, err := w.claims.GetByKey(name)
	if err != nil || !exists {
		return "", false
	}
	nc, ok := toClaim(obj)
	if !ok {
		return "", false
	}
	if ref := nc.Spec.PodRef; ref.UID != string(pod.UID) || ref.Namespace != pod.Namespace || ref.Name != pod.Name {
		w.log("NOT shipping: the NodeClaim of this name serves another Pod",
			"pod", podKey(pod), "claim", name, "servesPod", ref.Namespace+"/"+ref.Name)
		return "", false
	}
	return name, true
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
// Both the instance on the object and the one this Pod was started for, because they differ exactly
// when the update that rewrote the annotation is the event that got dropped. Forgetting something
// nothing was started for is a no-op, so the union is free and the alternative leaks.
func (w *Watcher) forget(obj any) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return
	}
	started := w.drop(podKey(pod))
	// Both halves, as instanceFor requires: an id without the provider that minted it is not a Ref this
	// fleet could ever have tracked.
	on := supervise.Ref{
		Provider: pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel],
		ID:       pod.Annotations[nebulav1alpha1.InstanceIDAnnotation],
		Claim:    util.ClaimName(pod.Namespace, pod.Name),
	}
	if on.Provider != "" && on.ID != "" && on != started {
		w.Fleet.Forget(on)
	}
	if started.ID != "" {
		w.Fleet.Forget(started)
	}
}

// replace records the instance now on this Pod and returns the one it displaced, if there was one.
func (w *Watcher) replace(key string, ref supervise.Ref) (supervise.Ref, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.shipped == nil {
		w.shipped = map[string]supervise.Ref{}
	}
	old := w.shipped[key]
	w.shipped[key] = ref
	// The whole Ref, not the id: a Pod that changed providers displaced the old one just as surely, and
	// comparing the pair covers that without a case for it.
	return old, old.ID != "" && old != ref
}

// drop stops tracking the Pod, returning the instance it was started for.
func (w *Watcher) drop(key string) supervise.Ref {
	w.mu.Lock()
	defer w.mu.Unlock()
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
