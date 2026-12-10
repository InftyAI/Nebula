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
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/labels"
	corev1listers "k8s.io/client-go/listers/core/v1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/podenv"
	"github.com/InftyAI/Nebula/pkg/provider"
)

// Provision's outcomes, beside nil (the claim is Allocated) and any other error (nothing was
// decided; retry).
var (
	// ErrRefused: the provider said no for a scope it could block, so the next candidate may
	// say yes. The block is already recorded.
	ErrRefused = errors.New("provision refused")
	// ErrProvisionFailed: the provider said no and the error names nothing to block, so no
	// other candidate is known to do better. The same claim is asked again later. A retry
	// after a create that answered with an error adopts the instance with no credential.
	ErrProvisionFailed = errors.New("provision failed")
	// ErrNotAllocated: the instance exists and its id is recorded, but the provider has not
	// committed capacity to it yet. The poll loop settles the claim from here (see
	// observeUnallocated); Provision is not asked again.
	ErrNotAllocated = errors.New("instance created, capacity not committed yet")
	// ErrInstanceLost: a re-ask found a different instance than the claim records, so this
	// attempt cannot finish. The claim should be deleted for a fresh one; nothing is blocked.
	ErrInstanceLost = errors.New("recorded instance lost before allocation")
)

// Provision creates nc's instance for pod, which is still gated, and records its id, a
// create-time address and Allocated on nc in one write.
//
// The Pod carries the workload SHAPE (image, resources, env) and nothing else. Every input
// that constrains rather than describes it comes from cluster state the workload's owner cannot
// write: the NodePool for policy, the NodeClaim for placement's decision.
func (h *Handler) Provision(ctx context.Context, pod *corev1.Pod, nc *nebulav1alpha1.NodeClaim) error {
	claim := nc.Name
	log := logf.FromContext(ctx).WithName("vnode-provision").WithValues(
		"provider", h.prov.Name(), "pod", key(pod.Namespace, pod.Name), "claim", claim)

	pool, err := h.poolFor(ctx, pod)
	if err != nil {
		return err
	}
	resolved, err := h.resolveEnv(ctx, pod)
	if err != nil {
		return err
	}
	env, err := literalEnv(resolved)
	if err != nil {
		return err
	}
	auth, err := resolveRegistryAuth(ctx, h.client, pod)
	if err != nil {
		return err
	}
	req := provider.ProvisionRequest{
		ClaimName:    claim,
		CapacityType: nc.Spec.CapacityType,
		Region:       nc.Spec.Region,
		Egress:       pool.Spec.Egress,
		Env:          provider.Env{Config: env},
		RegistryAuth: auth,
	}

	// Scoped to the one call: the writes after it stay on ctx, so a Provision answering just
	// under the deadline cannot fail them, and the credential write cannot be retried.
	timeout := h.prov.Capabilities().ProvisionTimeout
	if timeout <= 0 {
		timeout = defaultProvisionTimeout
	}
	provisionCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// The env COUNT, never its content: a value here may have come from a Secret.
	log.Info("provisioning external instance", "capacityType", req.CapacityType, "region", req.Region,
		"envVars", len(req.Env.Config)+len(req.Env.Secrets), "timeout", timeout.String())

	// A claim that already records an instance is being re-asked whether its capacity is
	// committed, which is not an attempt.
	creating := nc.Status.InstanceID == ""
	callStart := time.Now()
	res, err := h.prov.Provision(provisionCtx, resolved, req)
	if creating || err != nil {
		metrics.ObserveProvision(h.metricLabels(pod, req.Region, req.CapacityType), time.Since(callStart), err)
	}
	if err != nil {
		if h.recordBlock(ctx, pod, req.Region, blocklistTTLOf(pool), err) {
			log.Info("provision refused; another candidate may serve it", "error", err.Error())
			return fmt.Errorf("%w: %w", ErrRefused, err)
		}
		log.Error(err, "provision failed")
		return fmt.Errorf("%w: %w", ErrProvisionFailed, err)
	}
	log.Info("external instance provisioned", "instanceID", res.InstanceID, "reserved", res.Reserved)

	if rec := nc.Status.InstanceID; rec != "" && rec != res.InstanceID {
		return h.dropDuplicate(ctx, nc, res.InstanceID, req.Region)
	}

	// Before the claim write: the provider mints the token once and cannot re-read it, so a
	// failed claim write must not be what loses it.
	h.persistCredential(ctx, pod, res.ConnectURL, res.ConnectToken)

	base := nc.DeepCopy()
	changed := recordInstance(nc, res.InstanceID, res.Reserved)
	if recordEndpoint(nc, res.InstanceID, res.ConnectURL) {
		changed = true
	}
	if !res.Reserved && awaitCapacity(nc) {
		changed = true
	}
	if changed {
		if err := h.cluster.PatchClaimStatus(ctx, nc, base); err != nil {
			if apierrors.IsNotFound(err) {
				// The claim finished its teardown while the create was answering (the
				// caller read it from a cache), so nothing else will reclaim this instance.
				h.terminateOrphan(ctx, res.InstanceID, req.Region)
			}
			return fmt.Errorf("record instance %q on NodeClaim %q: %w", res.InstanceID, claim, err)
		}
	}
	if !res.Reserved {
		return ErrNotAllocated
	}
	return nil
}

// dropDuplicate ends an attempt whose re-ask was answered with an instance other than the
// one the claim records: the provider's lookup missed the recorded one and made another.
// Rare, so the attempt simply starts over. The new instance is terminated here because nothing
// records it; deleting the claim reclaims the recorded one.
func (h *Handler) dropDuplicate(ctx context.Context, nc *nebulav1alpha1.NodeClaim, dup, region string) error {
	if err := h.prov.Terminate(ctx, dup, region); err != nil {
		return fmt.Errorf("terminate %q, a second instance for NodeClaim %q: %w", dup, nc.Name, err)
	}
	return fmt.Errorf("%w: NodeClaim %q records %q, the provider answered %q",
		ErrInstanceLost, nc.Name, nc.Status.InstanceID, dup)
}

// terminateOrphan reclaims an instance whose claim is already gone. Best effort: a failure is
// logged, and the instance is then invisible to every teardown path.
func (h *Handler) terminateOrphan(ctx context.Context, id, region string) {
	log := logf.FromContext(ctx).WithName("vnode-provision").WithValues(
		"provider", h.prov.Name(), "instanceID", id)
	if err := h.prov.Terminate(ctx, id, region); err != nil {
		log.Error(err, "could not terminate an instance whose NodeClaim is gone; it is leaked")
		return
	}
	log.Info("terminated an instance whose NodeClaim was deleted while it was created")
}

// resolveEnv returns a copy of pod with its environment resolved as the kubelet would, from
// this node's caches. spec.nodeName is set first: it is empty until the bind, and the bind
// will name this node.
//
// A nil env resolver passes the Pod through unresolved; only tests leave it nil.
func (h *Handler) resolveEnv(ctx context.Context, pod *corev1.Pod) (*corev1.Pod, error) {
	out := pod.DeepCopy()
	if h.env == nil {
		return out, nil
	}
	out.Spec.NodeName = NodeName(h.prov.Name())
	if err := podenv.PopulateEnvironmentVariables(ctx, out, h.env, h.recorder); err != nil {
		return nil, fmt.Errorf("resolve the Pod's environment: %w", err)
	}
	return out, nil
}

// listerResources reads a Pod's env references through the virtual node's informer caches.
type listerResources struct {
	secrets    corev1listers.SecretLister
	configMaps corev1listers.ConfigMapLister
	services   corev1listers.ServiceLister
}

func (l listerResources) GetConfigMap(_ context.Context, name, namespace string) (*corev1.ConfigMap, error) {
	return l.configMaps.ConfigMaps(namespace).Get(name)
}

func (l listerResources) GetSecret(_ context.Context, name, namespace string) (*corev1.Secret, error) {
	return l.secrets.Secrets(namespace).Get(name)
}

func (l listerResources) ListServices(context.Context) ([]*corev1.Service, error) {
	return l.services.List(labels.Everything())
}
