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

// Package opencost reads per-Pod cost from OpenCost's allocation API, for instances whose provider
// Nebula does not price (kubernetes: see view.costTracked). One OpenCost per target cluster, all
// reached as Services on the host; the dashboard only reads.
package opencost

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
)

// Cost is what OpenCost reports for one Pod: only its current rate. What it has cost so far is
// that rate times how long it ran, worked out by the caller (see view.priceExternally), since
// OpenCost's figure is an estimate either way and a lifetime query is its slowest.
type Cost struct {
	// USDPerHour is the Pod's cost over the last hour divided by the time it ran in that hour: its
	// current rate, not an average over a stretch it was not running.
	USDPerHour float64
}

// Store polls every configured OpenCost and answers lookups from the last good result. A failed
// poll keeps the previous one, so a slow OpenCost degrades to stale numbers, never to errors.
type Store struct {
	backfilled atomic.Int32 // clusters whose backfill has finished, see Backfilled

	clusters map[string]*url.URL
	http     *http.Client
	log      *slog.Logger

	mu    sync.RWMutex
	costs map[string]Cost // key: cluster/namespace/pod

	histMu sync.RWMutex
	hist   []*tier // finest first; see history.go

	dimsMu sync.Mutex
	dims   map[string]remembered // key: cluster/namespace/pod, see Remember
}

type remembered struct {
	Dims
	at time.Time
}

// Dims is what a Pod ran on, spelled as the manager's cost counter spells it ("l4", "OnDemand";
// "none" for CPU-only), so its series join the counter's in one chart. Unknown is a Pod whose
// claim the dashboard never saw on a cluster whose OpenCost records no node labels.
type Dims struct{ Accelerator, CapacityType string }

const unknown = "unknown"

// remembered entries outlive their claim by this much, the longest chart range.
const rememberFor = 7 * 24 * time.Hour

// managedBy is the label every real Nebula Pod carries, as OpenCost spells it (dots and slashes
// folded to underscores). It keeps tenant Pods that share the namespace out of the history.
const managedBy = "app_kubernetes_io_managed_by"

// Parse reads the --opencost flag: comma-separated cluster=url pairs, the cluster names as the
// kubernetes provider's cluster table spells them.
func Parse(flag string) (map[string]*url.URL, error) {
	out := map[string]*url.URL{}
	for _, pair := range strings.Split(flag, ",") {
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}
		name, raw, ok := strings.Cut(pair, "=")
		u, err := url.Parse(raw)
		if !ok || name == "" || err != nil || u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("--opencost %q: want cluster=scheme://host[:port]", pair)
		}
		out[name] = u
	}
	return out, nil
}

func New(clusters map[string]*url.URL, log *slog.Logger) *Store {
	return &Store{clusters: clusters, http: &http.Client{Timeout: 60 * time.Second}, log: log,
		costs: map[string]Cost{}, hist: newTiers(), dims: map[string]remembered{}}
}

// Lookup returns a Pod's cost, or false when no OpenCost has reported it (yet).
func (s *Store) Lookup(cluster, namespace, pod string) (Cost, bool) {
	if s == nil {
		return Cost{}, false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.costs[cluster+"/"+namespace+"/"+pod]
	return c, ok
}

// Remember records what a claim's Pod runs on, so History can split its cost after the claim is
// gone. Held in memory only: after a restart, older Pods fall back to their node's labels.
func (s *Store) Remember(cluster, namespace, pod string, d Dims) {
	if s == nil {
		return
	}
	s.dimsMu.Lock()
	defer s.dimsMu.Unlock()
	now := time.Now()
	s.dims[cluster+"/"+namespace+"/"+pod] = remembered{d, now}
	for k, r := range s.dims {
		if now.Sub(r.at) > rememberFor {
			delete(s.dims, k)
		}
	}
}

// promLabel is a Kubernetes label key as OpenCost reports it.
var promLabel = strings.NewReplacer(".", "_", "/", "_", "-", "_").Replace

// dimsOf prefers the labels the kubernetes provider sets on the real Pod, then the claim (Pods
// from a manager that set none), then the Karpenter labels the host's OpenCost copies from the node.
func (s *Store) dimsOf(cluster string, a allocation) Dims {
	l := a.Properties.Labels
	if c := l[promLabel(names.CapacityTypeLabel)]; c != "" {
		return Dims{Accelerator: cmp.Or(l[promLabel(names.AcceleratorTypeLabel)], "none"), CapacityType: c}
	}
	s.dimsMu.Lock()
	r, ok := s.dims[cluster+"/"+a.Properties.Namespace+"/"+a.Properties.Pod]
	s.dimsMu.Unlock()
	if ok {
		return r.Dims
	}
	d := Dims{Accelerator: unknown, CapacityType: unknown}
	if _, karpenter := l["karpenter_sh_capacity_type"]; karpenter {
		d.Accelerator = "none"
		if g := l["karpenter_k8s_aws_instance_gpu_name"]; g != "" {
			d.Accelerator = g
		}
	}
	switch l["karpenter_sh_capacity_type"] {
	case "on-demand":
		d.CapacityType = "OnDemand"
	case "spot":
		d.CapacityType = "Spot"
	}
	return d
}

// Refresh reads every OpenCost once. Called before the server starts, so a new dashboard Pod
// never serves kubernetes instances unpriced while its first poll runs.
func (s *Store) Refresh(ctx context.Context) { s.refresh(ctx) }

// Run backfills history in the background, then refreshes rates and history every interval
// until ctx ends, starting one interval from now (see Refresh).
func (s *Store) Run(ctx context.Context, every time.Duration) {
	go s.backfill(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
		s.refresh(ctx)
		s.refreshHistory(ctx)
	}
}

func (s *Store) refresh(ctx context.Context) {
	// One goroutine per cluster: a poll waits for the slowest OpenCost, not for all of them in turn.
	type result struct {
		cluster string
		rates   map[string]allocation
		err     error
	}
	results := make(chan result, len(s.clusters))
	for cluster, base := range s.clusters {
		go func() {
			r, err := s.fetch(ctx, base, "1h")
			results <- result{cluster, r, err}
		}()
	}
	next := map[string]Cost{}
	for range s.clusters {
		r := <-results
		if r.err != nil {
			s.log.Warn("reading OpenCost; keeping its last result", "cluster", r.cluster, "err", r.err)
			s.mu.RLock()
			for k, v := range s.costs {
				if strings.HasPrefix(k, r.cluster+"/") {
					next[k] = v
				}
			}
			s.mu.RUnlock()
			continue
		}
		for key, a := range r.rates {
			next[r.cluster+"/"+key] = Cost{USDPerHour: a.rate()}
		}
	}
	s.mu.Lock()
	s.costs = next
	s.mu.Unlock()
}

type allocation struct {
	Properties struct {
		Namespace string            `json:"namespace"`
		Pod       string            `json:"pod"`
		Node      string            `json:"node"`
		Labels    map[string]string `json:"labels"`
	} `json:"properties"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
	TotalCost float64   `json:"totalCost"`
}

func (a allocation) rate() float64 {
	h := a.End.Sub(a.Start).Hours()
	if h <= 0 || a.TotalCost <= 0 {
		return 0
	}
	return a.TotalCost / h
}

// nebula reports whether an allocation is a real Nebula instance: managed by Nebula, and not the
// placeholder on a virtual node, which OpenCost prices too and would count every instance twice.
func (a allocation) nebula() bool {
	return a.Properties.Labels[managedBy] == "nebula" && !strings.HasPrefix(a.Properties.Node, "nebula-")
}

// fetch returns window's allocations keyed namespace/pod, one entry per Pod across the window.
func (s *Store) fetch(ctx context.Context, base *url.URL, window string) (map[string]allocation, error) {
	// One step, not accumulate=true: OpenCost fails accumulating an empty set, which the filter in
	// query returns whenever no Nebula Pod ran. Should the window split into sets, the latest wins.
	sets, err := s.query(ctx, base, url.Values{"window": {window}, "aggregate": {"pod"}, "accumulate": {"false"}, "step": {window}})
	if err != nil {
		return nil, err
	}
	out := map[string]allocation{}
	for _, set := range sets {
		for _, a := range set {
			if a.Properties.Pod == "" {
				continue // __idle__ and __unallocated__ rows are not Pods
			}
			out[a.Properties.Namespace+"/"+a.Properties.Pod] = a
		}
	}
	return out, nil
}

func (s *Store) query(ctx context.Context, base *url.URL, q url.Values) ([]map[string]allocation, error) {
	u := base.JoinPath("allocation", "compute")
	// Filtered in OpenCost, not here: the host cluster runs thousands of other Pods, and asking for
	// Nebula's alone cut a 24h history from 33s and 23 MB to 8s and 2 MB.
	q.Set("filter", `label[`+managedBy+`]:"nebula"`)
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := s.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Code    int                     `json:"code"`
		Message string                  `json:"message"`
		Data    []map[string]allocation `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("%s: decode: %w", resp.Status, err)
	}
	if resp.StatusCode != http.StatusOK || body.Code != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", resp.Status, body.Message)
	}
	return body.Data, nil
}
