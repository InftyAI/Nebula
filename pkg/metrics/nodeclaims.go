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

package metrics

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// NodeClaimCount is one sample of nebula_nodeclaims: how many claims of one candidate are in one
// phase.
type NodeClaimCount struct {
	Labels Labels
	Phase  string
	N      int
}

const nodeClaimsHelp = "NodeClaims by provider, region, capacity type, accelerator type, accelerator count " +
	"and phase. Allocated claims hold an instance; Provisioning may not have one yet, Terminating may have " +
	"released it, and Terminated has none."

var nodeClaimsDesc = prometheus.NewDesc("nebula_nodeclaims", nodeClaimsHelp, withExtra("phase"), nil)

const nodeClaimAcceleratorsHelp = "Accelerators the NodeClaims of each candidate and phase ask for: claims times " +
	"accelerator count, so a sum over it is a GPU count. CPU-only claims export none."

// nodeClaimAcceleratorsDesc carries the GPU count as the value: PromQL cannot sum a label, and
// accelerator_count is one on nebula_nodeclaims.
var nodeClaimAcceleratorsDesc = prometheus.NewDesc("nebula_nodeclaim_accelerators", nodeClaimAcceleratorsHelp,
	withExtra("phase"), nil)

// nodeClaimCollector counts claims at scrape time rather than keeping a gauge in step with every
// create and delete: nothing can drift, and a deleted claim cannot leave a stale series behind.
type nodeClaimCollector struct {
	count func(context.Context) ([]NodeClaimCount, error)
}

func (c nodeClaimCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- nodeClaimsDesc
	ch <- nodeClaimAcceleratorsDesc
}

// Collect emits nothing when counting fails (the cache is not synced yet, say): an absent series
// reads as unknown, where an error would fail the whole /metrics scrape.
func (c nodeClaimCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	counts, err := c.count(ctx)
	if err != nil {
		return
	}
	// Merged by the rendered label values, not by Labels: rendering folds "" into "none", so two
	// counts can land on one series, and a duplicate series fails the whole scrape.
	type series struct {
		labels       []string
		n            int
		accelerators int
	}
	merged := map[string]*series{}
	for _, s := range counts {
		labels := s.Labels.values(orNone(s.Phase))
		key := strings.Join(labels, "\xff")
		if merged[key] == nil {
			merged[key] = &series{labels: labels}
		}
		merged[key].n += s.N
		merged[key].accelerators += s.N * max(int(s.Labels.AcceleratorCount), 0)
	}
	for _, s := range merged {
		ch <- prometheus.MustNewConstMetric(nodeClaimsDesc, prometheus.GaugeValue, float64(s.n), s.labels...)
		if s.accelerators > 0 {
			ch <- prometheus.MustNewConstMetric(nodeClaimAcceleratorsDesc, prometheus.GaugeValue,
				float64(s.accelerators), s.labels...)
		}
	}
}

// RegisterNodeClaims exports nebula_nodeclaims and nebula_nodeclaim_accelerators from count, called
// once per scrape. Every replica exports the same counts from its own cache, so aggregate across
// scrape targets with max, not sum.
func RegisterNodeClaims(count func(context.Context) ([]NodeClaimCount, error)) error {
	return ctrlmetrics.Registry.Register(nodeClaimCollector{count: count})
}
