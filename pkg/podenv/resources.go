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

// Package podenv resolves a Pod's environment the way virtual-kubelet does before CreatePod:
// Secret and ConfigMap references, envFrom, the downward API and service links, all turned into
// literal values. The Provisioner runs before the Pod is bound, so virtual-kubelet has not done it
// yet.
//
// env.go, envvars.go, helper.go and expansion/ are copied from virtual-kubelet v1.13.0
// (internal/podutils, internal/expansion), which Go does not let another module import. See
// README.md for what changed; keep the copies otherwise as they are, so a diff against upstream
// stays readable.
package podenv

import (
	"context"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Resources reads the objects a Pod's environment refers to; virtual-kubelet's ResourceManager
// in the original. A missing object must be an apierrors NotFound: that is what tells a missing
// optional reference, which is skipped, from a failed read.
type Resources interface {
	GetConfigMap(ctx context.Context, name, namespace string) (*corev1.ConfigMap, error)
	GetSecret(ctx context.Context, name, namespace string) (*corev1.Secret, error)
	// ListServices lists every namespace's Services: the default namespace's kubernetes
	// Service is always injected, beside the Pod's own namespace's.
	ListServices(ctx context.Context) ([]*corev1.Service, error)
}

// ClientResources reads through a controller-runtime reader. Which reader is the caller's call:
// the manager's cache watches every Secret in the cluster once it is asked for one.
func ClientResources(r client.Reader) Resources { return clientResources{r} }

type clientResources struct{ r client.Reader }

func (c clientResources) GetConfigMap(ctx context.Context, name, namespace string) (*corev1.ConfigMap, error) {
	var cm corev1.ConfigMap
	if err := c.r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &cm); err != nil {
		return nil, err
	}
	return &cm, nil
}

func (c clientResources) GetSecret(ctx context.Context, name, namespace string) (*corev1.Secret, error) {
	var s corev1.Secret
	if err := c.r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c clientResources) ListServices(ctx context.Context) ([]*corev1.Service, error) {
	var list corev1.ServiceList
	if err := c.r.List(ctx, &list); err != nil {
		return nil, err
	}
	out := make([]*corev1.Service, len(list.Items))
	for i := range list.Items {
		out[i] = &list.Items[i]
	}
	return out, nil
}
