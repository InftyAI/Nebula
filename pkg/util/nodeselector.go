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
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

// The labels only Nebula's virtual nodes carry (see vnode's node labels): its role, and
// virtual-kubelet's type marker. Other values of the generic type key are someone else's.
const (
	virtualNodeRole      = "node-role.kubernetes.io/nebula"
	virtualNodeTypeLabel = "type"
	virtualNodeTypeValue = "virtual-kubelet"
)

// NamesVirtualNode reports whether a nodeSelector pair selects Nebula's virtual nodes rather
// than a real node: the placeholder binds by it, and a real pod with it would never schedule.
func NamesVirtualNode(key, value string) bool {
	return key == nebulav1alpha1.ProviderLabel || (key == virtualNodeRole && value == "") ||
		(key == nebulav1alpha1.ManagedByLabel && value == nebulav1alpha1.ManagedByValue) ||
		(key == virtualNodeTypeLabel && value == virtualNodeTypeValue)
}

// SetAsideNodeSelector moves pod's nodeSelector into NodeSelectorAnnotation, but for the pairs
// that select a virtual node. The placeholder is scheduled against a virtual node, which carries
// no real node's labels, so it would stay Pending; the real pod is scheduled by them instead.
// The API server no longer validates what leaves the spec, so this does.
func SetAsideNodeSelector(pod *corev1.Pod) error {
	moved := maps.Clone(pod.Spec.NodeSelector)
	maps.DeleteFunc(moved, NamesVirtualNode)
	if len(moved) == 0 {
		return nil
	}
	for k, v := range moved {
		// No node carries these, the virtual one included, so the Pod would never schedule.
		if strings.HasPrefix(k, nebulav1alpha1.GroupVersion.Group+"/") {
			return fmt.Errorf("spec.nodeSelector: key %q: of Nebula's labels only %s selects a node; "+
				"choose providers and regions with the %s and %s annotations", k,
				nebulav1alpha1.ProviderLabel, nebulav1alpha1.ProvidersAnnotation, nebulav1alpha1.RegionsAnnotation)
		}
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return fmt.Errorf("spec.nodeSelector: key %q: %s", k, strings.Join(errs, "; "))
		}
		if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
			return fmt.Errorf("spec.nodeSelector: %s=%q: %s", k, v, strings.Join(errs, "; "))
		}
	}
	raw, err := json.Marshal(moved)
	if err != nil {
		return err
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[nebulav1alpha1.NodeSelectorAnnotation] = string(raw)
	maps.DeleteFunc(pod.Spec.NodeSelector, func(k, _ string) bool { _, ok := moved[k]; return ok })
	if len(pod.Spec.NodeSelector) == 0 {
		pod.Spec.NodeSelector = nil
	}
	return nil
}

// NodeSelector reads the nodeSelector SetAsideNodeSelector recorded on pod, nil without one.
func NodeSelector(pod *corev1.Pod) (map[string]string, error) {
	raw, ok := pod.Annotations[nebulav1alpha1.NodeSelectorAnnotation]
	if !ok {
		return nil, nil
	}
	var out map[string]string
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, fmt.Errorf("annotation %s: %w", nebulav1alpha1.NodeSelectorAnnotation, err)
	}
	return out, nil
}
