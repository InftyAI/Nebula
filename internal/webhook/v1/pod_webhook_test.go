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

package v1

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

func gated(pod *corev1.Pod) bool {
	return hasNebulaGate(pod)
}

func podWith(labels map[string]string, nodeName string, gates ...string) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "default", Labels: labels},
		Spec:       corev1.PodSpec{NodeName: nodeName},
	}
	for _, g := range gates {
		p.Spec.SchedulingGates = append(p.Spec.SchedulingGates, corev1.PodSchedulingGate{Name: g})
	}
	return p
}

func TestDefault_InjectsGateForOptedInPod(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if !gated(pod) {
		t.Fatal("expected provider-selection gate to be injected")
	}
	if len(pod.Spec.SchedulingGates) != 1 {
		t.Fatalf("expected exactly 1 gate, got %d", len(pod.Spec.SchedulingGates))
	}
}

func TestDefault_PreservesExistingGates(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "", "example.com/other-gate")

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if len(pod.Spec.SchedulingGates) != 2 {
		t.Fatalf("expected the existing gate to be kept alongside ours, got %d", len(pod.Spec.SchedulingGates))
	}
	if !gated(pod) {
		t.Fatal("expected provider-selection gate present")
	}
}

func TestDefault_SkipsWhenNotOptedIn(t *testing.T) {
	d := &PodCustomDefaulter{}
	cases := map[string]map[string]string{
		"no labels":      nil,
		"label absent":   {"other": "x"},
		"label not true": {nebulav1alpha1.EnabledLabel: "false"},
	}
	for name, labels := range cases {
		t.Run(name, func(t *testing.T) {
			pod := podWith(labels, "")
			if err := d.Default(context.Background(), pod); err != nil {
				t.Fatalf("Default: %v", err)
			}
			if gated(pod) {
				t.Fatal("expected no gate for a non-opted-in Pod")
			}
		})
	}
}

func TestDefault_SkipsAlreadyScheduledPod(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "node-1")

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if gated(pod) {
		t.Fatal("must not add a scheduling gate to an already-scheduled Pod")
	}
}

func TestDefault_IdempotentWhenGateAlreadyPresent(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "", nebulav1alpha1.ProviderSelectionGate)

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if len(pod.Spec.SchedulingGates) != 1 {
		t.Fatalf("expected gate not to be duplicated, got %d", len(pod.Spec.SchedulingGates))
	}
}

func tolerated(pod *corev1.Pod) bool {
	return hasProviderToleration(pod)
}

func providerTolerations(pod *corev1.Pod) []corev1.Toleration {
	var out []corev1.Toleration
	for _, t := range pod.Spec.Tolerations {
		if t.Key == nebulav1alpha1.ProviderLabel {
			out = append(out, t)
		}
	}
	return out
}

func TestDefault_InjectsProviderToleration(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	tols := providerTolerations(pod)
	if len(tols) != 1 {
		t.Fatalf("expected exactly 1 provider toleration, got %d", len(tols))
	}
	tol := tols[0]
	if tol.Key != nebulav1alpha1.ProviderLabel ||
		tol.Operator != corev1.TolerationOpExists ||
		tol.Effect != corev1.TaintEffectNoSchedule {
		t.Fatalf("unexpected toleration: %+v", tol)
	}
}

func TestDefault_DoesNotDuplicateProviderToleration(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")
	pod.Spec.Tolerations = []corev1.Toleration{{
		Key:      nebulav1alpha1.ProviderLabel,
		Operator: corev1.TolerationOpExists,
		Effect:   corev1.TaintEffectNoSchedule,
	}}

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if n := len(providerTolerations(pod)); n != 1 {
		t.Fatalf("expected the existing provider toleration to be kept without duplication, got %d", n)
	}
}

// A lapsed virtual node lease must not evict the placeholder, which would tear down its
// instance: the 300s defaults lose their bound, and a missing one is added unbounded.
func TestDefault_ToleratesNodeConditionsForGood(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")
	seconds := int64(300)
	pod.Spec.Tolerations = []corev1.Toleration{
		// As DefaultTolerationSeconds adds it.
		{Key: corev1.TaintNodeNotReady, Operator: corev1.TolerationOpExists,
			Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &seconds},
		// Matches no taint, which has no value: left as written.
		{Key: corev1.TaintNodeUnreachable, Operator: corev1.TolerationOpEqual, Value: "x",
			Effect: corev1.TaintEffectNoExecute, TolerationSeconds: &seconds},
	}
	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	unbounded := map[string]int{}
	for _, tol := range pod.Spec.Tolerations {
		if tol.Value == "x" && tol.TolerationSeconds == nil {
			t.Errorf("rewrote a toleration that matches no taint: %+v", tol)
		}
		if tol.Value == "" && tol.TolerationSeconds == nil && tol.Effect == corev1.TaintEffectNoExecute {
			unbounded[tol.Key]++
		}
	}
	for _, key := range []string{corev1.TaintNodeNotReady, corev1.TaintNodeUnreachable} {
		if unbounded[key] != 1 {
			t.Errorf("%s: %d unbounded tolerations, want 1 (tolerations %+v)", key, unbounded[key], pod.Spec.Tolerations)
		}
	}
}

func TestDefault_NoTolerationForNonOptedInPod(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "false"}, "")

	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if tolerated(pod) {
		t.Fatal("expected no provider toleration for a non-opted-in Pod")
	}
}

func TestValidateCreate_OneContainerOnePort(t *testing.T) {
	optedIn := map[string]string{nebulav1alpha1.EnabledLabel: "true"}
	container := func(name string, ports ...int32) corev1.Container {
		c := corev1.Container{Name: name}
		for _, p := range ports {
			c.Ports = append(c.Ports, corev1.ContainerPort{ContainerPort: p})
		}
		return c
	}
	cases := []struct {
		name       string
		labels     map[string]string
		containers []corev1.Container
		inits      []corev1.Container
		wantErr    string
	}{
		{"one container, one port", optedIn, []corev1.Container{container("main", 8080)}, nil, ""},
		{"one container, no port", optedIn, []corev1.Container{container("main")}, nil, ""},
		{"two ports", optedIn, []corev1.Container{container("main", 8080, 9090)}, nil, "at most one port"},
		{"two containers", optedIn, []corev1.Container{container("main", 8080), container("sidecar")}, nil, "exactly one container"},
		{"no container", optedIn, nil, nil, "exactly one container"},
		{"init container", optedIn, []corev1.Container{container("main")}, []corev1.Container{container("setup")}, "init containers"},
		// Pods outside Nebula are never Nebula's to judge, whatever the selector says.
		{"not opted in", nil, []corev1.Container{container("a", 1, 2), container("b")}, []corev1.Container{container("i")}, ""},
	}
	v := &PodCustomValidator{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pod := podWith(tc.labels, "")
			pod.Spec.Containers = tc.containers
			pod.Spec.InitContainers = tc.inits
			_, err := v.ValidateCreate(context.Background(), pod)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("ValidateCreate err = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("ValidateCreate err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// The accelerator type and the GPU count come together; a type alone is rejected up front,
// rather than placed as a GPU request the container itself does not make.
func TestValidateCreate_AcceleratorNeedsGPUCount(t *testing.T) {
	pod := podWith(map[string]string{
		nebulav1alpha1.EnabledLabel:         "true",
		nebulav1alpha1.AcceleratorTypeLabel: "h100",
	}, "")
	pod.Spec.Containers = []corev1.Container{{Name: "main"}}
	if _, err := (&PodCustomValidator{}).ValidateCreate(context.Background(), pod); err == nil ||
		!strings.Contains(err.Error(), "nvidia.com/gpu") {
		t.Fatalf("ValidateCreate err = %v, want a missing nvidia.com/gpu rejection", err)
	}

	pod.Spec.Containers[0].Resources.Limits = corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("1")}
	if _, err := (&PodCustomValidator{}).ValidateCreate(context.Background(), pod); err != nil {
		t.Fatalf("ValidateCreate err = %v for a type with its count, want nil", err)
	}
}

// The placeholder binds to a virtual node, so the real-node part of its nodeSelector is set
// aside for the real pod, and only Nebula writes where it goes.
func TestDefault_SetsNodeSelectorAside(t *testing.T) {
	d := &PodCustomDefaulter{}
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")
	pod.Spec.NodeSelector = map[string]string{"example.com/workload-class": "dedicated", "type": "virtual-kubelet"}
	if err := d.Default(context.Background(), pod); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if got := pod.Spec.NodeSelector; len(got) != 1 || got["type"] != "virtual-kubelet" {
		t.Errorf("spec.nodeSelector = %v, want only the virtual-node key", got)
	}
	if got := pod.Annotations[nebulav1alpha1.NodeSelectorAnnotation]; got != `{"example.com/workload-class":"dedicated"}` {
		t.Errorf("annotation = %q", got)
	}

	supplied := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")
	supplied.Annotations = map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}
	if err := d.Default(context.Background(), supplied); err == nil ||
		!strings.Contains(err.Error(), nebulav1alpha1.NodeSelectorAnnotation) {
		t.Fatalf("Default err = %v, want a supplied annotation refused", err)
	}

	bad := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "")
	bad.Spec.NodeSelector = map[string]string{"bad key": "v"}
	if err := d.Default(context.Background(), bad); err == nil {
		t.Fatal("Default err = nil, want an invalid key refused")
	}

	// Never placed, so its selector is the host scheduler's as written.
	preBound := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "node-1")
	preBound.Spec.NodeSelector = map[string]string{"example.com/workload-class": "dedicated"}
	if err := d.Default(context.Background(), preBound); err != nil || len(preBound.Annotations) != 0 {
		t.Fatalf("Default err = %v, annotations %v: want a pre-bound Pod untouched", err, preBound.Annotations)
	}
}

// A host-network Pod would not run as written on any provider, so it is refused; one outside
// Nebula, or pre-bound, is not Nebula's to judge.
func TestValidateCreate_RejectsHostNetwork(t *testing.T) {
	v := &PodCustomValidator{}
	for _, tc := range []struct {
		name     string
		labels   map[string]string
		nodeName string
		wantErr  bool
	}{
		{"opted in", map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "", true},
		{"not opted in", nil, "", false},
		{"pre-bound", map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "node-1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := podWith(tc.labels, tc.nodeName)
			pod.Spec.Containers = []corev1.Container{{Name: "main"}}
			pod.Spec.HostNetwork = true
			_, err := v.ValidateCreate(context.Background(), pod)
			if gotErr := err != nil && strings.Contains(err.Error(), "host-network"); gotErr != tc.wantErr {
				t.Fatalf("ValidateCreate err = %v, want a host-network rejection: %v", err, tc.wantErr)
			}
		})
	}
}

// A pre-bound Pod skips placement (see needsPlacement), so no provider ever runs it and its
// shape is not Nebula's to judge, even when it carries the opt-in label.
func TestValidateCreate_SkipsPreBoundPod(t *testing.T) {
	pod := podWith(map[string]string{nebulav1alpha1.EnabledLabel: "true"}, "node-1")
	pod.Spec.Containers = []corev1.Container{
		{Name: "main", Ports: []corev1.ContainerPort{{ContainerPort: 8080}, {ContainerPort: 9090}}},
		{Name: "sidecar"},
	}
	pod.Spec.InitContainers = []corev1.Container{{Name: "setup"}}
	if _, err := (&PodCustomValidator{}).ValidateCreate(context.Background(), pod); err != nil {
		t.Fatalf("ValidateCreate err = %v, want nil for a pre-bound Pod", err)
	}
}

func TestValidateUpdate_FreezesPlacementAnnotationsOncePlaced(t *testing.T) {
	optedIn := map[string]string{nebulav1alpha1.EnabledLabel: "true"}
	gated := func(annotations map[string]string) *corev1.Pod {
		pod := podWith(optedIn, "", nebulav1alpha1.ProviderSelectionGate)
		pod.Annotations = annotations
		return pod
	}
	placed := func(annotations map[string]string) *corev1.Pod {
		pod := gated(annotations)
		pod.Spec.SchedulingGates = nil
		pod.Spec.NodeSelector = map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes"}
		return pod
	}
	// A provider selector the user supplied at creation: still gated, so not placed.
	selectedByUser := func(annotations map[string]string) *corev1.Pod {
		pod := gated(annotations)
		pod.Spec.NodeSelector = map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes"}
		return pod
	}
	// Bound at creation, so never placed nor judged (see validatePod).
	preBound := func(annotations map[string]string) *corev1.Pod {
		pod := podWith(optedIn, "node-1")
		pod.Annotations = annotations
		return pod
	}
	providers := func(v string) map[string]string { return map[string]string{nebulav1alpha1.ProvidersAnnotation: v} }
	regions := func(v string) map[string]string { return map[string]string{nebulav1alpha1.RegionsAnnotation: v} }
	cases := []struct {
		name     string
		old, new *corev1.Pod
		wantErr  string // substring; empty means admitted
	}{
		// Editing while gated is how an invalid request gets fixed.
		{"providers edited while gated", gated(providers("aws")), gated(providers("kubernetes")), ""},
		{"providers corrected while gated with a user's selector",
			selectedByUser(providers("aws")), selectedByUser(providers("kubernetes")), ""},
		{"providers set while gated", gated(nil), gated(providers("kubernetes")), ""},
		{"providers changed once placed", placed(providers("kubernetes")), placed(providers("modal")), "can't change"},
		{"providers removed once placed", placed(providers("kubernetes")), placed(nil), "can't change"},
		{"providers added once placed", placed(nil), placed(providers("modal")), "can't change"},
		{"regions changed once placed", placed(regions("eu")), placed(regions("us")), "can't change"},
		{"node selector changed once placed",
			placed(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}),
			placed(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"2"}`}), "can't change"},
		{"node selector changed while gated",
			gated(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}),
			gated(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"2"}`}), "written by Nebula"},
		{"node selector added while gated", gated(nil),
			gated(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}), "written by Nebula"},
		{"node selector left alone while gated",
			gated(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}),
			gated(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`, "other": "x"}), ""},
		{"node selector edited on a pre-bound Pod, which isn't Nebula's",
			preBound(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: `{"a":"1"}`}),
			preBound(map[string]string{nebulav1alpha1.NodeSelectorAnnotation: "x"}), ""},
		{"other annotations change once placed", placed(providers("kubernetes")),
			placed(map[string]string{nebulav1alpha1.ProvidersAnnotation: "kubernetes", "other": "x"}), ""},
	}
	v := &PodCustomValidator{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.ValidateUpdate(context.Background(), tc.old, tc.new)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("ValidateUpdate err = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("ValidateUpdate err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// Only CREATE sets the nodeSelector aside, so a gated Pod takes no new real-node keys; placement's
// provider key, which selects the virtual node, still goes on as it releases the gate.
func TestValidateUpdate_RefusesNodeSelectorEditsWhileGated(t *testing.T) {
	optedIn := map[string]string{nebulav1alpha1.EnabledLabel: "true"}
	pod := func(selector map[string]string, gates ...string) *corev1.Pod {
		p := podWith(optedIn, "", gates...)
		p.Spec.NodeSelector = selector
		return p
	}
	gate := nebulav1alpha1.ProviderSelectionGate
	provider := map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes"}
	cases := []struct {
		name     string
		old, new *corev1.Pod
		wantErr  bool
	}{
		{"real-node key added", pod(nil, gate), pod(map[string]string{"example.com/class": "a"}, gate), true},
		{"real-node key changed", pod(map[string]string{"k": "a"}, gate), pod(map[string]string{"k": "b"}, gate), true},
		{"Nebula key added", pod(nil, gate), pod(map[string]string{nebulav1alpha1.AcceleratorTypeLabel: "H100"}, gate), true},
		{"placement's provider key", pod(nil, gate), pod(provider), false},
		{"unchanged key", pod(map[string]string{"k": "a"}, gate), pod(map[string]string{"k": "a"}, gate), false},
		{"key added once released, which the API refuses anyway", pod(provider),
			pod(map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes", "k": "a"}), false},
	}
	v := &PodCustomValidator{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.ValidateUpdate(context.Background(), tc.old, tc.new)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateUpdate err = %v, want error %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateUpdate_JudgesLabelTransitions(t *testing.T) {
	optedIn := map[string]string{nebulav1alpha1.EnabledLabel: "true"}
	sidecarPod := func(labels map[string]string) *corev1.Pod {
		pod := podWith(labels, "", nebulav1alpha1.ProviderSelectionGate)
		pod.Spec.Containers = []corev1.Container{{Name: "main"}, {Name: "sidecar"}}
		return pod
	}
	// validPod is valid in shape but was created without the label, so no defaulter ran on it.
	validPod := func(labels map[string]string, nodeName string, gates ...string) *corev1.Pod {
		pod := podWith(labels, nodeName, gates...)
		pod.Spec.Containers = []corev1.Container{{Name: "main"}}
		return pod
	}
	released := func(pod *corev1.Pod) *corev1.Pod {
		pod.Spec.SchedulingGates = nil
		return pod
	}
	// placed is what placement leaves: the gate gone and the provider chosen.
	placed := func(pod *corev1.Pod) *corev1.Pod {
		pod = released(pod)
		pod.Spec.NodeSelector = map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes"}
		return pod
	}
	// selected is a Pod created with the provider selector already set: the gate is still on.
	selected := func(pod *corev1.Pod) *corev1.Pod {
		pod.Spec.NodeSelector = map[string]string{nebulav1alpha1.ProviderLabel: "kubernetes"}
		return pod
	}
	cases := []struct {
		name     string
		old, new *corev1.Pod
		wantErr  string // substring; empty means admitted
	}{
		// Created unlabelled, so the defaulter never ran: whatever it hand-copied, the Pod
		// may lack the gate or the toleration placement needs.
		{"relabelled with a bad shape", sidecarPod(nil), sidecarPod(optedIn), "opt in at creation"},
		{"relabelled without the gate", validPod(nil, ""), validPod(optedIn, ""), "opt in at creation"},
		{"relabelled with the gate but no toleration",
			validPod(nil, "", nebulav1alpha1.ProviderSelectionGate),
			validPod(optedIn, "", nebulav1alpha1.ProviderSelectionGate), "opt in at creation"},
		{"relabelled while bound", validPod(nil, "node-1"), validPod(optedIn, "node-1"), "opt in at creation"},
		// An opted-in Pod admitted before this check existed: rejecting its later writes
		// would leave it gated forever.
		{"already opted in", sidecarPod(optedIn), sidecarPod(optedIn), ""},
		{"still not opted in", sidecarPod(nil), sidecarPod(map[string]string{"other": "x"}), ""},
		// Placement ignores an unlabelled Pod, so nothing would ever release the gate it keeps.
		{"opting out while gated", sidecarPod(optedIn), sidecarPod(nil), "gated forever"},
		{"opting out and releasing the gate", sidecarPod(optedIn), released(sidecarPod(nil)), ""},
		// Teardown of a placed Pod's instance keys on the label, so it may not go.
		{"opting out after placement", placed(sidecarPod(optedIn)), placed(sidecarPod(nil)), "stays on a Pod Nebula has placed"},
		// A selector the user supplied at creation, with the gate still on: never placed, so it may opt out.
		{"opting out while gated with a user's selector", selected(sidecarPod(optedIn)), released(selected(sidecarPod(nil))), ""},
		// Bound elsewhere, so never placed: nothing to tear down, and it may opt out.
		{"opting out a pre-bound Pod", validPod(optedIn, "node-1"), validPod(nil, "node-1"), ""},
	}
	v := &PodCustomValidator{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.ValidateUpdate(context.Background(), tc.old, tc.new)
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("ValidateUpdate err = %v, want nil", err)
			case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
				t.Fatalf("ValidateUpdate err = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}

// Only a required node affinity is refused: it can never match a provider's virtual node. Pod
// (anti-)affinity is left to the scheduler, preferred terms only score, and a Pod Nebula will not
// place is not judged.
func TestValidateCreate_RejectsRequiredNodeAffinity(t *testing.T) {
	zone := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{
		{Key: corev1.LabelTopologyZone, Operator: corev1.NodeSelectorOpIn, Values: []string{"us-east-1a"}},
	}}
	peers := corev1.PodAffinityTerm{
		LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "trainer"}},
		TopologyKey:   corev1.LabelHostname,
	}
	acrossZones := peers
	acrossZones.TopologyKey = corev1.LabelTopologyZone
	acrossProviders := peers
	acrossProviders.TopologyKey = nebulav1alpha1.ProviderLabel
	optedIn := map[string]string{nebulav1alpha1.EnabledLabel: "true"}
	v := &PodCustomValidator{}
	for _, tc := range []struct {
		name     string
		labels   map[string]string
		nodeName string
		affinity *corev1.Affinity
		want     string // a fragment of the rejection, or "" for admitted
	}{{
		name: "required nodeAffinity", labels: optedIn,
		affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{zone}},
		}},
		want: "required nodeAffinity",
	}, {
		name: "required podAntiAffinity on the hostname", labels: optedIn,
		affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{acrossZones, peers},
		}},
	}, {
		name: "required podAntiAffinity on a zone", labels: optedIn,
		affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{acrossZones},
		}},
	}, {
		name: "required podAntiAffinity on the provider label", labels: optedIn,
		affinity: &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{acrossProviders},
		}},
	}, {
		name: "required podAffinity on the hostname", labels: optedIn,
		affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{peers},
		}},
	}, {
		name: "required podAffinity on a zone", labels: optedIn,
		affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{peers, acrossZones},
		}},
	}, {
		name: "preferred terms pass", labels: optedIn,
		affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{
				{Weight: 1, Preference: zone},
			}},
			PodAntiAffinity: &corev1.PodAntiAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
				{Weight: 1, PodAffinityTerm: peers},
			}},
		},
	}, {
		name: "not opted in", affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{zone}},
		}},
	}, {
		name: "pre-bound", labels: optedIn, nodeName: "node-1",
		affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{zone}},
		}},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			pod := podWith(tc.labels, tc.nodeName)
			pod.Spec.Containers = []corev1.Container{{Name: "main"}}
			pod.Spec.Affinity = tc.affinity
			_, err := v.ValidateCreate(context.Background(), pod)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("ValidateCreate = %v, want admitted", err)
			case tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("ValidateCreate = %v, want a rejection naming %q", err, tc.want)
			}
		})
	}
}
