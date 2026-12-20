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

package util

import (
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

// What selects a real node moves to the annotation and back out intact; what selects a
// virtual node stays for the placeholder to bind by.
func TestSetAsideNodeSelector(t *testing.T) {
	for name, tc := range map[string]struct {
		selector, keep, moved map[string]string
		wantErr               string
	}{
		"none": {},
		"real-node keys move": {
			selector: map[string]string{"example.com/workload-class": "dedicated", "empty": ""},
			moved:    map[string]string{"example.com/workload-class": "dedicated", "empty": ""},
		},
		"virtual-node keys stay": {
			selector: map[string]string{
				nebulav1alpha1.ProviderLabel: "kubernetes", "type": "virtual-kubelet",
				"node-role.kubernetes.io/nebula": "", nebulav1alpha1.ManagedByLabel: nebulav1alpha1.ManagedByValue,
			},
			keep: map[string]string{
				nebulav1alpha1.ProviderLabel: "kubernetes", "type": "virtual-kubelet",
				"node-role.kubernetes.io/nebula": "", nebulav1alpha1.ManagedByLabel: nebulav1alpha1.ManagedByValue,
			},
		},
		"someone else's values of the same keys move": {
			selector: map[string]string{
				"type": "gpu", nebulav1alpha1.ManagedByLabel: "karpenter", "node-role.kubernetes.io/nebula": "worker",
			},
			moved: map[string]string{
				"type": "gpu", nebulav1alpha1.ManagedByLabel: "karpenter", "node-role.kubernetes.io/nebula": "worker",
			},
		},
		"mixed": {
			selector: map[string]string{"type": "virtual-kubelet", "kubernetes.io/arch": "amd64"},
			keep:     map[string]string{"type": "virtual-kubelet"},
			moved:    map[string]string{"kubernetes.io/arch": "amd64"},
		},
		"other Nebula keys are refused": {
			selector: map[string]string{nebulav1alpha1.AcceleratorTypeLabel: "H100"}, wantErr: nebulav1alpha1.ProviderLabel,
		},
		"bad key":   {selector: map[string]string{"bad key": "v"}, wantErr: "key"},
		"bad value": {selector: map[string]string{"k": "no spaces"}, wantErr: "k="},
	} {
		t.Run(name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{NodeSelector: maps.Clone(tc.selector)}}
			err := SetAsideNodeSelector(pod)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("SetAsideNodeSelector: %v", err)
			}
			if !maps.Equal(pod.Spec.NodeSelector, tc.keep) {
				t.Errorf("spec.nodeSelector = %v, want %v", pod.Spec.NodeSelector, tc.keep)
			}
			got, err := NodeSelector(pod)
			if err != nil {
				t.Fatalf("NodeSelector: %v", err)
			}
			if !maps.Equal(got, tc.moved) {
				t.Errorf("recorded %v, want %v", got, tc.moved)
			}
			if _, ok := pod.Annotations[nebulav1alpha1.NodeSelectorAnnotation]; ok != (len(tc.moved) > 0) {
				t.Errorf("annotations %v: want one only when something moved", pod.Annotations)
			}
		})
	}
}

func TestNodeSelectorMalformed(t *testing.T) {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{nebulav1alpha1.NodeSelectorAnnotation: "a=1"},
	}}
	if _, err := NodeSelector(pod); err == nil || !strings.Contains(err.Error(), nebulav1alpha1.NodeSelectorAnnotation) {
		t.Fatalf("NodeSelector err = %v, want a malformed-annotation error", err)
	}
}
