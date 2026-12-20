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

package controller

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
)

// CountNodeClaims counts the claims r holds by candidate and phase, for nebula_nodeclaims. Given
// the manager's cache, a scrape costs one in-memory list: read without copying, since counting
// never writes to what the cache returns.
func CountNodeClaims(r client.Reader) func(context.Context) ([]metrics.NodeClaimCount, error) {
	return func(ctx context.Context) ([]metrics.NodeClaimCount, error) {
		var claims nebulav1alpha1.NodeClaimList
		if err := r.List(ctx, &claims, client.UnsafeDisableDeepCopy); err != nil {
			return nil, err
		}
		type key struct {
			labels metrics.Labels
			phase  nebulav1alpha1.NodeClaimPhase
		}
		n := map[key]int{}
		for i := range claims.Items {
			nc := &claims.Items[i]
			n[key{claimLabels(nc), nc.Status.CurrentPhase()}]++
		}
		out := make([]metrics.NodeClaimCount, 0, len(n))
		for k, v := range n {
			out = append(out, metrics.NodeClaimCount{Labels: k.labels, Phase: string(k.phase), N: v})
		}
		return out, nil
	}
}
