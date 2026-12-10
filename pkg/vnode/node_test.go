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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// Provision resolves env from the Runner's informers, so that is where service links must not
// come from. Nothing here can be tested against a fake clientset: the emptiness of the service informer is
// the API server honouring a field selector, and the fake tracker ignores field selectors — a
// fake-backed test would report the opposite of production.
func TestServiceLinksNeverReachTheProvider(t *testing.T) {
	client := envtestClient(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The shape that raised this: one Service per sandbox workload, in the workload's namespace.
	// Its ClusterIP is what the pod controller would otherwise hand to the provider.
	svc, err := client.CoreV1().Services("default").Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-speed-dox75t6-sandbox"},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "http", Port: 8080}}},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create the sandbox Service: %v", err)
	}
	t.Logf("Service %s has ClusterIP %s", svc.Name, svc.Spec.ClusterIP)

	// A Service cannot be named this, which is what makes the informer empty rather than lucky.
	_, err = client.CoreV1().Services("default").Create(ctx, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: noSuchServiceName},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Port: 80}}},
	}, metav1.CreateOptions{})
	if err == nil {
		t.Fatalf("the API server accepted a Service named %q, so the selector can match one", noSuchServiceName)
	}
	t.Logf("naming a Service %q: %v", noSuchServiceName, err)

	// Two wirings, ours and the one that used to be here. The second is the control: without it
	// this test would also pass on a resolver that populated no environment at all.
	for _, tc := range []struct {
		name      string
		handler   func(kubernetes.Interface) (*Handler, []informers.SharedInformerFactory)
		wantLinks bool
	}{
		{"ours", runnerHandler, false},
		{"a cluster-wide service informer", clusterWideServicesHandler, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, factories := tc.handler(client)
			env := envResolvedForProvision(t, ctx, h, factories...)

			// The Pod's own variable, and the proof that env population ran at all.
			if env["MY_OWN"] != "mine" {
				t.Fatalf("the provider would see env %v, want the Pod's own MY_OWN", env)
			}
			var links []string
			for name := range env {
				if strings.HasPrefix(name, "KUBERNETES_") ||
					strings.Contains(name, "_SERVICE_") ||
					strings.Contains(name, "_PORT_") ||
					strings.HasSuffix(name, "_PORT") {
					links = append(links, name)
				}
			}
			if tc.wantLinks && len(links) == 0 {
				t.Fatalf("no service links in %v: the control case must show what ours suppresses", env)
			}
			if !tc.wantLinks && len(links) > 0 {
				t.Errorf("the provider would be handed service links %v", links)
			}
			// The master service is the half enableServiceLinks=false cannot reach, so it gets
			// its own assertion rather than riding on the suffix match above.
			if _, ok := env["KUBERNETES_SERVICE_HOST"]; ok != tc.wantLinks {
				t.Errorf("KUBERNETES_SERVICE_HOST present=%t, want %t", ok, tc.wantLinks)
			}
		})
	}
}

// runnerHandler is production's wiring, from NewRunner.
func runnerHandler(client kubernetes.Interface) (*Handler, []informers.SharedInformerFactory) {
	r := NewRunner(&fakeProvider{}, client, nil, nil, nil)
	return r.Handler(), []informers.SharedInformerFactory{r.scmFactory, r.svcFactory}
}

// clusterWideServicesHandler is NewRunner's wiring with an unfiltered Services source.
func clusterWideServicesHandler(client kubernetes.Interface) (*Handler, []informers.SharedInformerFactory) {
	factory := informers.NewSharedInformerFactory(client, informerResync)
	core := factory.Core().V1()
	secrets, configMaps, services := core.Secrets(), core.ConfigMaps(), core.Services()
	h := NewHandler(&fakeProvider{}, client, nil, nil)
	h.env = listerResources{secrets: secrets.Lister(), configMaps: configMaps.Lister(), services: services.Lister()}
	h.recorder = record.NewFakeRecorder(100)
	return h, []informers.SharedInformerFactory{factory}
}

// envResolvedForProvision starts h's informers and returns the environment Provision would hand
// the provider for a Pod in the sandbox Service's namespace.
func envResolvedForProvision(
	t *testing.T, ctx context.Context, h *Handler, factories ...informers.SharedInformerFactory,
) map[string]string {
	t.Helper()
	for _, f := range factories {
		f.Start(ctx.Done())
		f.WaitForCacheSync(ctx.Done())
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "workload", Namespace: "default"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:  "workload",
			Image: "busybox",
			Env:   []corev1.EnvVar{{Name: "MY_OWN", Value: "mine"}},
		}}},
	}
	resolved, err := h.resolveEnv(ctx, pod)
	if err != nil {
		t.Fatalf("resolveEnv: %v", err)
	}
	env, err := literalEnv(resolved)
	if err != nil {
		t.Fatalf("literalEnv: %v", err)
	}
	return env
}

// envtestClient starts a control plane for the test, skipping when its binaries are absent so a
// plain `go test ./...` still runs this package's fake-client tests. Same lookup as the other
// envtest suites here: KUBEBUILDER_ASSETS (set by the Makefile) first, then bin/k8s.
func envtestClient(t *testing.T) kubernetes.Interface {
	t.Helper()

	env := &envtest.Environment{}
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		dir := firstEnvtestBinaryDir()
		if dir == "" {
			t.Skip("envtest binaries not found; run 'make setup-envtest'")
		}
		env.BinaryAssetsDirectory = dir
	}

	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start the test control plane: %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop the test control plane: %v", err)
		}
	})

	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatalf("build a client for the test control plane: %v", err)
	}
	return client
}

func firstEnvtestBinaryDir() string {
	base := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(base)
	if err != nil {
		return ""
	}
	for _, e := range entries {
		if e.IsDir() {
			return filepath.Join(base, e.Name())
		}
	}
	return ""
}

// TestVirtualCapacity_DiskFollowsMaxDiskGiBPerPod: a provider with a disk limit advertises it per
// Pod, summed over every Pod the node takes, so 1k Pods at the limit still fit. A node capped at
// the limit itself would refuse the second Pod, as the scheduler checks the node's total.
func TestVirtualCapacity_DiskFollowsMaxDiskGiBPerPod(t *testing.T) {
	if got := virtualCapacity(0)[corev1.ResourceEphemeralStorage]; got.Cmp(resource.MustParse("16Pi")) != 0 {
		t.Errorf("no limit: ephemeral-storage = %s, want 16Pi", got.String())
	}
	allocatable := virtualCapacity(512)
	disk := allocatable[corev1.ResourceEphemeralStorage]
	full := resource.MustParse("512Gi")
	full.Mul(virtualPods)
	if disk.Cmp(full) != 0 {
		t.Errorf("512 GiB limit: ephemeral-storage = %s, want %d x 512Gi", disk.String(), virtualPods)
	}
	if pods := allocatable[corev1.ResourcePods]; pods.Value() != virtualPods {
		t.Errorf("pods = %d, want %d", pods.Value(), virtualPods)
	}
}

// TestVirtualCapacity_FitsTheScaleTarget replays the scheduler's resource-fit check: every
// resource a workload may request must be allocatable, at 1k workloads of the per-workload
// maximum, or those Pods are rejected before any provider sees them.
func TestVirtualCapacity_FitsTheScaleTarget(t *testing.T) {
	const workloads = 1000
	perWorkload := corev1.ResourceList{
		corev1.ResourceCPU:              resource.MustParse("64"),
		corev1.ResourceMemory:           resource.MustParse("256Gi"),
		corev1.ResourceEphemeralStorage: resource.MustParse("16Ti"),
		nvidiaGPUResource:               resource.MustParse("8"),
	}
	allocatable := virtualCapacity(0)
	for name, q := range perWorkload {
		avail, ok := allocatable[name]
		if !ok {
			t.Errorf("%s is not advertised, so any Pod requesting it cannot schedule", name)
			continue
		}
		total := q.DeepCopy()
		total.Mul(workloads)
		if avail.Cmp(total) < 0 {
			t.Errorf("%s allocatable %s < %d workloads x %s", name, avail.String(), workloads, q.String())
		}
	}
	if pods := allocatable[corev1.ResourcePods]; pods.Value() < workloads {
		t.Errorf("pods allocatable %d < %d", pods.Value(), workloads)
	}
}

// The Provisioner's workers wait on EnvCaches, so it must not report synced before the
// informers the handler resolves env from have.
func TestRunner_EnvCachesWaitsForTheEnvInformers(t *testing.T) {
	r := NewRunner(&fakeProvider{}, fake.NewSimpleClientset(), nil, nil, nil)
	src := r.EnvCaches()

	unstarted, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := src.WaitForSync(unstarted); err == nil {
		t.Fatal("synced before the informers started")
	}

	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	r.scmFactory.Start(ctx.Done())
	r.svcFactory.Start(ctx.Done())
	if err := src.WaitForSync(ctx); err != nil {
		t.Fatalf("WaitForSync after start: %v", err)
	}
}
