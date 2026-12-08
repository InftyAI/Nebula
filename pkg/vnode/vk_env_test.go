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
	"context"
	"sync"
	"testing"
	"time"

	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	vknode "github.com/virtual-kubelet/virtual-kubelet/node"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
)

// recordingProvider keeps the Pods virtual-kubelet hands CreatePod, and knows no other.
type recordingProvider struct {
	mu      sync.Mutex
	created []*corev1.Pod
}

func (p *recordingProvider) CreatePod(_ context.Context, pod *corev1.Pod) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.created = append(p.created, pod.DeepCopy())
	return nil
}

func (p *recordingProvider) UpdatePod(context.Context, *corev1.Pod) error { return nil }
func (p *recordingProvider) DeletePod(context.Context, *corev1.Pod) error { return nil }

func (p *recordingProvider) GetPod(_ context.Context, ns, name string) (*corev1.Pod, error) {
	return nil, errdefs.NotFoundf("pod %s/%s", ns, name)
}

func (p *recordingProvider) GetPodStatus(_ context.Context, ns, name string) (*corev1.PodStatus, error) {
	return nil, errdefs.NotFoundf("pod %s/%s", ns, name)
}

func (p *recordingProvider) GetPods(context.Context) ([]*corev1.Pod, error) { return nil, nil }

func (p *recordingProvider) first() *corev1.Pod {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.created) == 0 {
		return nil
	}
	return p.created[0]
}

// envPod is a Pod whose env needs every kind of resolution: a Secret, a ConfigMap, its own
// metadata, and spec.nodeName, which is empty until the bind.
func envPod(ns, name string) *corev1.Pod {
	pod := testPod(ns, name)
	pod.Spec.Containers[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: "conf"}}}}
	pod.Spec.Containers[0].Env = []corev1.EnvVar{
		{Name: "TOKEN", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: "creds"}, Key: "token"}}},
		// apiVersion as the API server defaults it, which podenv requires.
		{Name: "POD", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1", FieldPath: "metadata.name"}}},
		{Name: "NODE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{
			APIVersion: "v1", FieldPath: "spec.nodeName"}}},
		{Name: "PLAIN", Value: "p"},
	}
	return pod
}

func envObjects(ns string) (*corev1.Secret, *corev1.ConfigMap) {
	return &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "creds"},
			Data:       map[string][]byte{"token": []byte("s3cr3t")},
		}, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "conf"},
			Data:       map[string]string{"MODE": "fast"},
		}
}

func assertEnv(t *testing.T, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("env = %v, want exactly %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("env[%s] = %q, want %q", k, got[k], v)
		}
	}
}

// After bind this node only adopts, so virtual-kubelet must hand CreatePod the Pod as stored,
// not fail it over a reference: here a Secret that does not exist, which its own resolution
// refuses. Runs a Pod through its pod controller, wired as Runner.Start wires it.
func TestVirtualKubeletPassesAnUnresolvedPodThrough(t *testing.T) {
	pod := envPod("default", "work")
	pod.Spec.NodeName = "nebula-test"
	kube := fake.NewClientset(pod)
	podFactory := informers.NewSharedInformerFactory(kube, 0)
	scmFactory := informers.NewSharedInformerFactory(kube, 0)
	svcFactory := noServiceLinksFactory(kube)
	prov := &recordingProvider{}
	pc, err := vknode.NewPodController(vknode.PodControllerConfig{
		PodClient:                 kube.CoreV1(),
		EventRecorder:             record.NewFakeRecorder(100),
		Provider:                  prov,
		PodInformer:               podFactory.Core().V1().Pods(),
		SecretInformer:            scmFactory.Core().V1().Secrets(),
		ConfigMapInformer:         scmFactory.Core().V1().ConfigMaps(),
		ServiceInformer:           svcFactory.Core().V1().Services(),
		SkipDownwardAPIResolution: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	podFactory.Start(ctx.Done())
	scmFactory.Start(ctx.Done())
	svcFactory.Start(ctx.Done())
	go pc.Run(ctx, 1) //nolint:errcheck

	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 10*time.Second, true,
		func(context.Context) (bool, error) { return prov.first() != nil, nil }); err != nil {
		// Its reason is in virtual-kubelet's log: set its log.L to see it.
		t.Fatalf("virtual-kubelet never called CreatePod: %v", err)
	}
	got := prov.first().Spec.Containers[0]
	if len(got.EnvFrom) != 1 || len(got.Env) != 4 || got.Env[0].ValueFrom == nil {
		t.Fatalf("CreatePod got env %v / envFrom %v, want the Pod's references untouched", got.Env, got.EnvFrom)
	}
}

// The Runner's handler resolves env from its own informers, which Start starts: before they
// sync, a lister reads everything as absent, so Provision refuses rather than drop a reference.
func TestRunner_ProvisionResolvesEnvFromItsInformers(t *testing.T) {
	secret, conf := envObjects("default")
	kube := fake.NewClientset(secret, conf)
	fp := &fakeProvider{provisionID: "inst-1", provisionReserved: true}
	r := NewRunner(fp, kube, nil, nil, openCluster())
	h := r.Handler()
	pod := envPod("default", "work")

	if _, err := provisionClaim(h, pod); err == nil || fp.provisionCnt != 0 {
		t.Fatalf("Provision before the caches synced = %v after %d provisions, want an error and none", err, fp.provisionCnt)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.scmFactory.Start(ctx.Done())
	r.svcFactory.Start(ctx.Done())
	r.scmFactory.WaitForCacheSync(ctx.Done())
	r.svcFactory.WaitForCacheSync(ctx.Done())

	if _, err := provisionClaim(h, pod); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	assertEnv(t, fp.lastReq.Env.Config, map[string]string{
		"MODE": "fast", "TOKEN": "s3cr3t", "POD": "work", "NODE": NodeName("fake"), "PLAIN": "p",
	})
}

// listerResourcesOf builds listerResources on plain indexers holding objs.
func listerResourcesOf(t *testing.T, objs ...any) listerResources {
	t.Helper()
	idx := func() cache.Indexer {
		return cache.NewIndexer(cache.MetaNamespaceKeyFunc,
			cache.Indexers{cache.NamespaceIndex: cache.MetaNamespaceIndexFunc})
	}
	secrets, configMaps, services := idx(), idx(), idx()
	for _, o := range objs {
		var err error
		switch o.(type) {
		case *corev1.Secret:
			err = secrets.Add(o)
		case *corev1.ConfigMap:
			err = configMaps.Add(o)
		case *corev1.Service:
			err = services.Add(o)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return listerResources{
		secrets:    corev1listers.NewSecretLister(secrets),
		configMaps: corev1listers.NewConfigMapLister(configMaps),
		services:   corev1listers.NewServiceLister(services),
	}
}

// spec.nodeName is set on the copy, since the bind will name this node; the Pod passed in is
// left alone, as it is the API object's copy.
func TestResolveEnv_ResolvesOnACopy(t *testing.T) {
	secret, conf := envObjects("default")
	h := NewHandler(&fakeProvider{}, nil, nil, openCluster())
	h.env = listerResourcesOf(t, secret, conf)
	h.recorder = record.NewFakeRecorder(10)
	pod := envPod("default", "work")

	got, err := h.resolveEnv(context.Background(), pod)
	if err != nil {
		t.Fatalf("resolveEnv: %v", err)
	}
	if got.Spec.NodeName != NodeName("fake") {
		t.Errorf("copy's nodeName = %q, want %q", got.Spec.NodeName, NodeName("fake"))
	}
	env, err := literalEnv(got)
	if err != nil {
		t.Fatalf("resolveEnv left a reference: %v", err)
	}
	assertEnv(t, env, map[string]string{
		"MODE": "fast", "TOKEN": "s3cr3t", "POD": "work", "NODE": NodeName("fake"), "PLAIN": "p",
	})
	if pod.Spec.NodeName != "" || pod.Spec.Containers[0].Env[0].ValueFrom == nil {
		t.Fatal("resolveEnv modified the Pod it was given")
	}
}

func TestResolveEnv_Refusals(t *testing.T) {
	_, conf := envObjects("default")
	h := NewHandler(&fakeProvider{}, nil, nil, openCluster())
	h.recorder = record.NewFakeRecorder(10)

	// A required Secret that is absent fails, as it fails a kubelet.
	h.env = listerResourcesOf(t, conf)
	if got, err := h.resolveEnv(context.Background(), envPod("default", "work")); err == nil {
		t.Errorf("missing Secret: resolveEnv = %v, want an error", got)
	}
}

func TestResolveEnv_NilResolverPassesThrough(t *testing.T) {
	h := NewHandler(&fakeProvider{}, nil, nil, openCluster())
	pod := envPod("default", "work")

	got, err := h.resolveEnv(context.Background(), pod)
	if err != nil || got == pod || got.Spec.Containers[0].Env[0].ValueFrom == nil {
		t.Fatalf("resolveEnv = %p, %v; want an unresolved copy of %p", got, err, pod)
	}
}
