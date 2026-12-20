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
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/util"
)

var podlog = logf.Log.WithName("pod-webhook")

// SetupPodWebhookWithManager registers the webhook for Pod in the manager.
func SetupPodWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &corev1.Pod{}).
		WithDefaulter(&PodCustomDefaulter{}).
		WithValidator(&PodCustomValidator{}).
		Complete()
}

// NOTE: the path is /mutate--v1-pod (double dash), not /mutate-core-v1-pod.
// controller-runtime derives the served path from the GVK, and Pod's API group
// is the empty string "", so the group segment is empty. The generated manifest
// must match that served path or the API server gets a 404 ("could not find the
// requested resource") when calling the webhook.
// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=mpod-v1.nebula.inftyai.com,admissionReviewVersions=v1

// PodCustomDefaulter injects Nebula's provider-selection scheduling gate onto
// opted-in Pods at CREATE. The gate holds the Pod as SchedulingGated until the
// placement controller has chosen a provider (adding a provider nodeSelector)
// and removes the gate, releasing the Pod to the native scheduler. This is the
// entry point of the whole placement flow: no gate means the Pod is scheduled
// immediately by vanilla Kubernetes with no Nebula involvement.
//
// The webhook is scoped narrowly by an objectSelector on EnabledLabel in the
// generated manifest, so in practice only opted-in Pods reach it; the label
// check here is defence-in-depth for the case the selector is misconfigured.
type PodCustomDefaulter struct{}

var _ admission.Defaulter[*corev1.Pod] = &PodCustomDefaulter{}

// Default implements admission.Defaulter. For an opted-in Pod at CREATE it
// (a) adds the provider-selection scheduling gate, (b) adds a toleration for
// the per-provider virtual-node taint, and (c) sets the nodeSelector aside for
// the real pod (see util.SetAsideNodeSelector), but only when it is safe and meaningful:
//   - the Pod carries the opt-in label (EnabledLabel=="true");
//   - the Pod is not already scheduled (spec.nodeName empty) — the API server
//     rejects adding a scheduling gate to an already-bound Pod, and a Pod that
//     is already scheduled has bypassed placement anyway;
//   - each mutation is idempotent (safe under retries and the
//     create;update-vs-create verb narrowing).
func (d *PodCustomDefaulter) Default(_ context.Context, pod *corev1.Pod) error {

	if pod.Labels[nebulav1alpha1.EnabledLabel] != nebulav1alpha1.EnabledValue {
		return nil // not opted in; leave the Pod untouched
	}
	if pod.Spec.NodeName != "" {
		return nil // already scheduled; a gate can no longer be added
	}

	// Recorded from spec.nodeSelector alone, so the real pod gets what the Pod asked for.
	if _, ok := pod.Annotations[nebulav1alpha1.NodeSelectorAnnotation]; ok {
		return fmt.Errorf("annotation %s is written by Nebula: set spec.nodeSelector instead",
			nebulav1alpha1.NodeSelectorAnnotation)
	}
	if err := util.SetAsideNodeSelector(pod); err != nil {
		return err
	}

	// Tolerate the virtual node's taint. Every provider's virtual node carries
	// nebula.inftyai.com/provider=<name>:NoSchedule so that only Nebula-placed
	// Pods land there; without a matching toleration the scheduler would never
	// bind this Pod once the placement controller sets the provider nodeSelector.
	// The provider is not chosen yet at admission, so the toleration is key-only
	// (Operator=Exists), matching the taint for any provider value.
	if !hasProviderToleration(pod) {
		pod.Spec.Tolerations = append(pod.Spec.Tolerations, corev1.Toleration{
			Key:      nebulav1alpha1.ProviderLabel,
			Operator: corev1.TolerationOpExists,
			Effect:   corev1.TaintEffectNoSchedule,
		})
	}
	tolerateNodeConditions(pod)

	if hasNebulaGate(pod) {
		return nil // already gated; nothing more to do
	}

	pod.Spec.SchedulingGates = append(pod.Spec.SchedulingGates, corev1.PodSchedulingGate{
		Name: nebulav1alpha1.ProviderSelectionGate,
	})
	podlog.Info("injected provider-selection scheduling gate and virtual-node toleration",
		"namespace", pod.Namespace, "name", pod.Name)
	return nil
}

// tolerateNodeConditions makes pod tolerate, for good, the NoExecute taints the node lifecycle
// controller puts on a node whose lease lapses. A virtual node's lapses when virtual-kubelet
// restarts, not when a machine dies, and evicting the placeholder would tear down its instance.
// The defaults (DefaultTolerationSeconds, 300s) are rewritten rather than outdone: eviction
// waits for the shortest tolerationSeconds of the matching tolerations. buildPod drops these.
func tolerateNodeConditions(pod *corev1.Pod) {
	for _, key := range []string{corev1.TaintNodeNotReady, corev1.TaintNodeUnreachable} {
		found := false
		for i := range pod.Spec.Tolerations {
			t := &pod.Spec.Tolerations[i]
			// The taint carries no value, so Equal matches it only with an empty one.
			matches := t.Operator == corev1.TolerationOpExists || t.Value == ""
			if t.Key == key && matches && (t.Effect == "" || t.Effect == corev1.TaintEffectNoExecute) {
				t.TolerationSeconds = nil
				found = true
			}
		}
		if !found {
			pod.Spec.Tolerations = append(pod.Spec.Tolerations, corev1.Toleration{
				Key: key, Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoExecute,
			})
		}
	}
}

// +kubebuilder:webhook:path=/validate--v1-pod,mutating=false,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create;update,versions=v1,name=vpod-v1.nebula.inftyai.com,admissionReviewVersions=v1

// PodCustomValidator rejects an opted-in Pod the providers cannot run as written: they
// launch one container and no init containers, expose at most one port (Modal's connect URL
// routes to one; see modal.firstPort), and mount nothing from the cluster, so no volumes and
// no service account. Admitting more would drop the rest silently. A host-network Pod is
// refused for the same reason (see validatePod).
type PodCustomValidator struct{}

var _ admission.Validator[*corev1.Pod] = &PodCustomValidator{}

// ValidateCreate implements admission.Validator.
func (v *PodCustomValidator) ValidateCreate(_ context.Context, pod *corev1.Pod) (admission.Warnings, error) {
	return nil, validatePod(pod)
}

// ValidateUpdate implements admission.Validator. The shape is immutable but the opt-in
// label is not, so only label transitions are judged: opting in is refused outright, and
// opting out must not strand Nebula's gate, nor a placed Pod's instance. A Pod
// staying opted in is left alone: one admitted before this check existed would otherwise have
// every later write rejected, placement's gate release among them, and stay gated forever.
func (v *PodCustomValidator) ValidateUpdate(_ context.Context, oldPod, newPod *corev1.Pod) (admission.Warnings, error) {
	if optedIn(oldPod) && placedByNebula(oldPod) {
		// Placement read them once, into the Pod's NodeClaim; a later edit would be silently ignored.
		for _, key := range []string{
			nebulav1alpha1.ProvidersAnnotation, nebulav1alpha1.RegionsAnnotation, nebulav1alpha1.NodeSelectorAnnotation,
		} {
			if oldPod.Annotations[key] != newPod.Annotations[key] {
				return nil, fmt.Errorf("annotation %s can't change once Nebula has placed the Pod: "+
					"recreate the Pod to place it again", key)
			}
		}
	}
	if optedIn(oldPod) && hasNebulaGate(oldPod) &&
		oldPod.Annotations[nebulav1alpha1.NodeSelectorAnnotation] != newPod.Annotations[nebulav1alpha1.NodeSelectorAnnotation] {
		return nil, fmt.Errorf("annotation %s is written by Nebula at creation: recreate the Pod "+
			"with the spec.nodeSelector it needs", nebulav1alpha1.NodeSelectorAnnotation)
	}
	// The API allows adding selector keys while gated, but only CREATE sets them aside: a new key
	// would hold the placeholder Pending forever, and one already set aside loses to the annotation.
	if optedIn(oldPod) && hasNebulaGate(oldPod) {
		for k, v := range newPod.Spec.NodeSelector {
			if old, ok := oldPod.Spec.NodeSelector[k]; (!ok || old != v) && !util.NamesVirtualNode(k, v) {
				return nil, fmt.Errorf("spec.nodeSelector %s=%s: Nebula reads the nodeSelector at creation: "+
					"recreate the Pod with the nodeSelector it needs", k, v)
			}
		}
	}
	if optedIn(oldPod) {
		// Teardown keys on this label: the reap that deletes a timed-out placed Pod, and so
		// terminates its instance, skips a Pod without it (see reapTerminalPod).
		if !optedIn(newPod) && placedByNebula(oldPod) {
			return nil, fmt.Errorf("label %s stays on a Pod Nebula has placed, as tearing down its "+
				"instance depends on it: delete the Pod instead", nebulav1alpha1.EnabledLabel)
		}
		// Placement ignores a Pod without the label, so it would never release the gate.
		if !optedIn(newPod) && hasNebulaGate(newPod) {
			return nil, fmt.Errorf("removing label %s would leave the Pod gated forever: also remove "+
				"scheduling gate %q in the same update, or keep the label",
				nebulav1alpha1.EnabledLabel, nebulav1alpha1.ProviderSelectionGate)
		}
		return nil, nil
	}
	// Opting in is CREATE-only: the defaulter's gate and toleration cannot be added later,
	// and checking for hand-copied ones would drift whenever the defaulter adds another.
	if optedIn(newPod) {
		return nil, fmt.Errorf("opt in at creation: label %s takes effect only on a new Pod",
			nebulav1alpha1.EnabledLabel)
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator. Not registered for deletes.
func (v *PodCustomValidator) ValidateDelete(_ context.Context, _ *corev1.Pod) (admission.Warnings, error) {
	return nil, nil
}

func optedIn(pod *corev1.Pod) bool {
	return pod.Labels[nebulav1alpha1.EnabledLabel] == nebulav1alpha1.EnabledValue
}

// validatePod enforces PodCustomValidator's rules on an opted-in Pod placement would see.
func validatePod(pod *corev1.Pod) error {
	if !optedIn(pod) {
		return nil
	}
	if pod.Spec.NodeName != "" {
		return nil // pre-bound: never placed, so never run by a provider (see needsPlacement)
	}
	if n := len(pod.Spec.Containers); n != 1 {
		return fmt.Errorf("nebula runs exactly one container per Pod, got %d", n)
	}
	// Native sidecars are init containers too, so this rejects them as well.
	if n := len(pod.Spec.InitContainers); n > 0 {
		return fmt.Errorf("nebula does not run init containers, got %d", n)
	}
	if c := pod.Spec.Containers[0]; len(c.Ports) > 1 {
		return fmt.Errorf("nebula exposes at most one port per Pod, container %q declares %d", c.Name, len(c.Ports))
	}
	// No provider runs it as written: Modal, RunPod and AWS drop the field, and the kubernetes
	// provider's copy would put the real pod on its target node's own network.
	if pod.Spec.HostNetwork {
		return errors.New("nebula does not run host-network Pods: set spec.hostNetwork to false")
	}
	if err := validateAffinity(pod.Spec.Affinity); err != nil {
		return err
	}
	// The accelerator type and the GPU count must come together; see util.AcceleratorRequest.
	if _, _, err := util.AcceleratorRequest(pod); err != nil {
		return err
	}
	return nil
}

// validateAffinity refuses a required node affinity. The host scheduler checks it against the
// provider's virtual node, which stands for instances in many regions and so carries no
// region, zone or instance labels: the term never matches and the Pod stays Pending, where
// the regions annotation is what chooses where it runs. Pod (anti-)affinity is left to the
// scheduler, which marks a Pod it cannot place as unschedulable like anywhere else.
func validateAffinity(a *corev1.Affinity) error {
	if a == nil || a.NodeAffinity == nil || a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	return fmt.Errorf("nebula does not honor required nodeAffinity: placement chooses the provider and "+
		"region, so constrain the region with the %s annotation and remove "+
		"spec.affinity.nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution, or make it preferred",
		nebulav1alpha1.RegionsAnnotation)
}

// placedByNebula reports whether placement chose a provider for pod: it records the choice in the
// nodeSelector as it removes the gate, so a selector on a still-gated Pod, which a user may supply
// at creation, doesn't count.
func placedByNebula(pod *corev1.Pod) bool {
	return pod.Spec.NodeSelector[nebulav1alpha1.ProviderLabel] != "" && !hasNebulaGate(pod)
}

// hasNebulaGate reports whether the Pod carries Nebula's provider-selection scheduling gate.
func hasNebulaGate(pod *corev1.Pod) bool {
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == nebulav1alpha1.ProviderSelectionGate {
			return true
		}
	}
	return false
}

// hasProviderToleration reports whether the Pod already tolerates the
// provider-node taint for ANY provider value. Only a key-only Exists toleration
// qualifies: the provider — and thus the taint value — is not chosen at
// admission, so an Operator=Equal toleration matches just one specific value and
// would leave the Pod unable to bind if placement later routes it to a different
// provider's node. Treating such an Equal toleration as sufficient would suppress
// the required Exists toleration, so we require Exists here.
func hasProviderToleration(pod *corev1.Pod) bool {
	for _, t := range pod.Spec.Tolerations {
		if t.Key != nebulav1alpha1.ProviderLabel {
			continue
		}
		if t.Operator != corev1.TolerationOpExists {
			continue
		}
		if t.Effect != "" && t.Effect != corev1.TaintEffectNoSchedule {
			continue
		}
		return true
	}
	return false
}
